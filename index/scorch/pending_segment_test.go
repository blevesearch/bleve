//  Copyright (c) 2026 Couchbase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 		http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package scorch

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blevesearch/bleve/v2/document"
	index "github.com/blevesearch/bleve_index_api"
)

// longsegRun indexes batches through the real pipeline and returns the final
// DocCount. maxBytes selects the segment size bound, so a caller can make a
// run close segments on size rather than only on age or conflict.
func longsegRun(t *testing.T, maxBytes, batches, perBatch int,
	mutate func(b *index.Batch, n int)) (uint64, *Scorch) {
	t.Helper()

	prev := LongSegmentMaxBytes
	LongSegmentMaxBytes = maxBytes
	t.Cleanup(func() { LongSegmentMaxBytes = prev })

	dir, err := os.MkdirTemp("", "longseg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })

	idx, err := NewScorch(Name, map[string]interface{}{
		"path": dir, "unsafe_batch": true, "longLivedSegments": true,
	}, index.NewAnalysisQueue(4))
	if err != nil {
		t.Fatal(err)
	}
	if err = idx.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { idx.Close() })

	n := 0
	for b := 0; b < batches; b++ {
		batch := index.NewBatch()
		for i := 0; i < perBatch; i++ {
			n++
			mutate(batch, n)
		}
		if err := idx.Batch(batch); err != nil {
			t.Fatalf("batch %d: %v", b, err)
		}
	}

	sc := idx.(*Scorch)
	// close whatever is still open, then wait: dispatch only queues the
	// segment, so nothing is introduced until the flusher has drained.
	if err := sc.flushPendingSegmentIfAny(); err != nil {
		t.Fatalf("final flush: %v", err)
	}
	sc.waitPendingFlushes()

	r, err := idx.Reader()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	cnt, err := r.DocCount()
	if err != nil {
		t.Fatal(err)
	}
	return cnt, sc
}

// addDoc writes one small text document and records its wire size, which is
// what LongSegmentMaxBytes bounds. cbft supplies this in production; a test
// driving scorch directly has to do it itself or segments never close on size.
func addDoc(b *index.Batch, n int) {
	id := fmt.Sprintf("%d", n)
	val := fmt.Sprintf("%v", float64(n)*1.5)
	d := document.NewDocument(id)
	d.AddField(document.NewTextField("value", nil, []byte(val)))
	d.AddField(document.NewCompositeField("_all", true, []string{}, []string{"_id"}))
	b.Update(d)
	b.AddReceivedBytes(uint64(len(id) + len(val)))
}

// Every document fed in must come back out. The segment bound is set low so
// that many segments close on size and pass through the bounded flush queue,
// which is what exercises the FIFO ordering the obsoletes walk depends on.
func TestLongLivedSegmentsDocCount(t *testing.T) {
	const batches, perBatch = 300, 199
	want := uint64(batches * perBatch)

	got, sc := longsegRun(t, 16*1024, batches, perBatch, addDoc)

	t.Logf("DocCount=%d flushOnFull=%d flushOnConflict=%d flushOnAge=%d",
		got, sc.stats.TotPendingSegmentFlushOnFull,
		sc.stats.TotPendingSegmentFlushOnConflict,
		sc.stats.TotPendingSegmentFlushOnAge)

	if got != want {
		t.Fatalf("DocCount=%d want %d (lost %d)", got, want, int64(want)-int64(got))
	}
	if sc.stats.TotPendingSegmentFlushOnFull == 0 {
		t.Fatalf("no segment closed on size; the byte bound never engaged")
	}
}

// An id updated in a later batch while still in the OPEN segment cannot be
// resolved by the obsoletes walk, which only sees segments at root. The open
// segment must be closed first, and segment N must be introduced before N+1's
// walk runs or the superseded copy survives and DocCount comes back high.
func TestLongLivedSegmentsUpdateWithinOpenSegment(t *testing.T) {
	const batches, perBatch = 40, 50

	got, sc := longsegRun(t, 16*1024*1024, batches, perBatch,
		func(b *index.Batch, n int) {
			id := fmt.Sprintf("dup%d", n%perBatch)
			val := fmt.Sprintf("%v", float64(n))
			d := document.NewDocument(id)
			d.AddField(document.NewTextField("value", nil, []byte(val)))
			d.AddField(document.NewCompositeField("_all", true, []string{}, []string{"_id"}))
			b.Update(d)
			b.AddReceivedBytes(uint64(len(id) + len(val)))
		})

	t.Logf("DocCount=%d flushOnConflict=%d", got,
		sc.stats.TotPendingSegmentFlushOnConflict)

	if got != uint64(perBatch) {
		t.Fatalf("DocCount=%d want %d -- updates across batches were not resolved",
			got, perBatch)
	}
	if sc.stats.TotPendingSegmentFlushOnConflict == 0 {
		t.Fatalf("repeated ids did not force a flush on conflict")
	}
}

// Documents must be retrievable, not merely counted, and must survive the
// trip to disk that a merge forces.
func TestLongLivedSegmentsRetrieveAndMerge(t *testing.T) {
	dir, err := os.MkdirTemp("", "longsegmerge")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	idx, err := NewScorch(Name, map[string]interface{}{
		"path": dir, "unsafe_batch": true, "longLivedSegments": true,
	}, index.NewAnalysisQueue(1))
	if err != nil {
		t.Fatal(err)
	}
	if err = idx.Open(); err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	ids := []string{"a", "b", "c"}
	for i, id := range ids {
		b := index.NewBatch()
		d := document.NewDocument(id)
		d.AddField(document.NewTextField("name", []uint64{}, []byte("test"+id)))
		b.Update(d)
		if err := idx.Batch(b); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
	}

	check := func(stage string) {
		t.Helper()
		r, err := idx.Reader()
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		n, err := r.DocCount()
		if err != nil {
			t.Fatal(err)
		}
		if n != uint64(len(ids)) {
			t.Fatalf("%s: DocCount=%d want %d", stage, n, len(ids))
		}
		for _, id := range ids {
			d, err := r.Document(id)
			if err != nil {
				t.Fatalf("%s: Document(%q): %v", stage, id, err)
			}
			if d == nil {
				t.Fatalf("%s: Document(%q) is nil", stage, id)
			}
		}
	}

	// Documents are not visible until the open segment closes and is
	// introduced. pendingSegmentLoop does that on its own within
	// LongSegmentMaxAge, which is what makes a trickle of mutations searchable
	// -- and whose absence once lost a build's trailing segment.
	deadline := time.Now().Add(5 * time.Second)
	for {
		r, err := idx.Reader()
		if err != nil {
			t.Fatal(err)
		}
		n, err := r.DocCount()
		_ = r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if n == uint64(len(ids)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("documents never became visible: DocCount=%d want %d",
				n, len(ids))
		}
		time.Sleep(LongSegmentMaxAge)
	}

	check("after age-based close")
	if err := idx.(*Scorch).ForceMerge(context.Background(), nil); err != nil {
		t.Fatalf("ForceMerge: %v", err)
	}
	check("after force merge")
}

// THE ORDERING HAZARD, reproduced.
//
// An id can land in two successive segments with NO conflict raised, so the
// conflict detector cannot be what makes this correct:
//
//	batch 0: ids 0..49   -> open segment S1 = {0..49}
//	batch 1: ids 50..99  -> S1 = {0..99}, fills, closes on FULL
//	batch 2: ids 0..49   -> fresh S2; conflicts() checks S2's empty idSet, so
//	                        nothing fires, yet id 0 is now in S1 AND S2
//
// Correct only if S1 is introduced before S2's obsoletes walk runs -- i.e. only
// because the flusher is a single FIFO goroutine. A pool would double-count and
// DocCount would come back above 100. A unique-id benchmark never sees this.
func TestLongLivedSegmentsCrossSegmentIDNoConflict(t *testing.T) {
	const perBatch, batches, distinct = 50, 20, 100

	got, sc := longsegRun(t, 4*1024, batches, perBatch, func(b *index.Batch, n int) {
		id := fmt.Sprintf("x%d", (n-1)%distinct)
		val := fmt.Sprintf("%v", float64(n))
		d := document.NewDocument(id)
		d.AddField(document.NewTextField("value", nil, []byte(val)))
		d.AddField(document.NewCompositeField("_all", true, []string{}, []string{"_id"}))
		b.Update(d)
		b.AddReceivedBytes(uint64(len(id) + len(val)))
	})

	t.Logf("DocCount=%d onFull=%d onConflict=%d", got,
		sc.stats.TotPendingSegmentFlushOnFull,
		sc.stats.TotPendingSegmentFlushOnConflict)

	if got != distinct {
		t.Fatalf("DocCount=%d want %d -- a segment was walked before its "+
			"predecessor reached root", got, distinct)
	}
}

// UnpersistedMemoryUsed drives the herder's per-pindex gate. It counts
// segments at root not yet on disk and, under GateOnUnmergedOnly, discounts
// what an in-flight in-memory merge has already claimed.
func TestUnpersistedMemoryUsedDiscountsClaimed(t *testing.T) {
	prevG := GateOnUnmergedOnly
	t.Cleanup(func() { GateOnUnmergedOnly = prevG })

	dir, err := os.MkdirTemp("", "unpersisted")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })

	idx, err := NewScorch(Name, map[string]interface{}{
		"path": dir, "unsafe_batch": true, "longLivedSegments": true,
	}, index.NewAnalysisQueue(2))
	if err != nil {
		t.Fatal(err)
	}
	if err = idx.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { idx.Close() })
	sc := idx.(*Scorch)

	for b := 0; b < 5; b++ {
		batch := index.NewBatch()
		for i := 0; i < 200; i++ {
			addDoc(batch, b*200+i)
		}
		if err := idx.Batch(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := sc.flushPendingSegmentIfAny(); err != nil {
		t.Fatal(err)
	}
	sc.waitPendingFlushes()

	GateOnUnmergedOnly = false
	total := sc.UnpersistedMemoryUsed()
	if total == 0 {
		t.Fatal("expected unpersisted bytes at root after 5 batches")
	}

	// a merge claiming most of it must be discounted
	GateOnUnmergedOnly = true
	atomic.AddUint64(&sc.stats.CurMergingUnpersistedBytes, total-1)
	if got := sc.UnpersistedMemoryUsed(); got >= total {
		t.Fatalf("claimed bytes not discounted: got %d, total %d", got, total)
	}

	// over-claiming must clamp at zero, never underflow
	atomic.AddUint64(&sc.stats.CurMergingUnpersistedBytes, total*4)
	if got := sc.UnpersistedMemoryUsed(); got != 0 {
		t.Fatalf("expected clamp to 0 when claim exceeds total, got %d", got)
	}

	// and the switch must actually switch it off
	GateOnUnmergedOnly = false
	if got := sc.UnpersistedMemoryUsed(); got != total {
		t.Fatalf("GateOnUnmergedOnly=false should ignore the claim: got %d want %d",
			got, total)
	}
}
