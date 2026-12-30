//  Copyright (c) 2020 Couchbase, Inc.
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
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/blevesearch/bleve/v2/document"
	"github.com/blevesearch/bleve/v2/index/scorch/mergeplan"
	index "github.com/blevesearch/bleve_index_api"
	segment "github.com/blevesearch/scorch_segment_api/v2"
)

func TestObsoleteSegmentMergeIntroduction(t *testing.T) {
	testConfig := CreateConfig("TestObsoleteSegmentMergeIntroduction")
	err := InitTest(testConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		err := DestroyTest(testConfig)
		if err != nil {
			t.Fatal(err)
		}
	}()

	var introComplete, mergeIntroStart, mergeIntroComplete sync.WaitGroup
	introComplete.Add(1)
	mergeIntroStart.Add(1)
	mergeIntroComplete.Add(1)
	var segIntroCompleted int
	RegistryEventCallbacks["test"] = func(e Event) bool {
		switch e.Kind {
		case EventKindBatchIntroduction:
			segIntroCompleted++
			if segIntroCompleted == 3 {
				// all 3 segments introduced
				introComplete.Done()
			}
		case EventKindMergeTaskIntroductionStart:
			// signal the start of merge task introduction so that
			// we can introduce a new batch which obsoletes the
			// merged segment's contents.
			mergeIntroStart.Done()
			// hold the merge task introduction until the merged segment contents
			// are obsoleted with the next batch/segment introduction.
			introComplete.Wait()
		case EventKindMergeTaskIntroduction:
			// signal the completion of the merge task introduction.
			mergeIntroComplete.Done()

		}

		return true
	}

	ourConfig := make(map[string]interface{}, len(testConfig))
	for k, v := range testConfig {
		ourConfig[k] = v
	}
	ourConfig["eventCallbackName"] = "test"

	analysisQueue := index.NewAnalysisQueue(1)
	idx, err := NewScorch(Name, ourConfig, analysisQueue)
	if err != nil {
		t.Fatal(err)
	}

	err = idx.Open()
	if err != nil {
		t.Fatalf("error opening index: %v", err)
	}
	defer func() {
		err := idx.Close()
		if err != nil {
			t.Fatal(err)
		}
	}()

	// first introduce two documents over two batches.
	batch := index.NewBatch()
	doc := document.NewDocument("1")
	doc.AddField(document.NewTextField("name", []uint64{}, []byte("test3")))
	batch.Update(doc)
	err = idx.Batch(batch)
	if err != nil {
		t.Error(err)
	}

	batch.Reset()
	doc = document.NewDocument("2")
	doc.AddField(document.NewTextField("name", []uint64{}, []byte("test2updated")))
	batch.Update(doc)
	err = idx.Batch(batch)
	if err != nil {
		t.Error(err)
	}

	// wait until the merger trying to introduce the new merged segment.
	mergeIntroStart.Wait()

	// execute another batch which obsoletes the contents of the new merged
	// segment awaiting introduction.
	batch.Reset()
	batch.Delete("1")
	batch.Delete("2")
	doc = document.NewDocument("3")
	doc.AddField(document.NewTextField("name", []uint64{}, []byte("test3updated")))
	batch.Update(doc)
	err = idx.Batch(batch)
	if err != nil {
		t.Error(err)
	}

	// wait until the merge task introduction complete.
	mergeIntroComplete.Wait()

	idxr, err := idx.Reader()
	if err != nil {
		t.Error(err)
	}

	numSegments := len(idxr.(*IndexSnapshot).segment)
	if numSegments != 1 {
		t.Errorf("expected one segment at the root, got: %d", numSegments)
	}

	skipIntroCount := atomic.LoadUint64(&idxr.(*IndexSnapshot).parent.stats.TotFileMergeIntroductionsObsoleted)
	if skipIntroCount != 1 {
		t.Errorf("expected one obsolete merge segment skipping the introduction, got: %d", skipIntroCount)
	}

	docCount, err := idxr.DocCount()
	if err != nil {
		t.Fatal(err)
	}
	if docCount != 1 {
		t.Errorf("Expected document count to be %d got %d", 1, docCount)
	}

	err = idxr.Close()
	if err != nil {
		t.Fatal(err)
	}
}

// failingMergePlugin is a segment plugin whose merges fail for as long as
// it has failures left to hand out.
type failingMergePlugin struct {
	SegmentPlugin

	m        sync.Mutex
	failures int
	attempts []time.Time
}

func (p *failingMergePlugin) MergeUsing(segments []segment.Segment,
	drops []*roaring.Bitmap, path string, closeCh chan struct{},
	s segment.StatsReporter, config map[string]interface{}) (
	[][]uint64, uint64, error) {
	p.m.Lock()
	p.attempts = append(p.attempts, time.Now())
	fail := p.failures > 0
	if fail {
		p.failures--
	}
	p.m.Unlock()

	if fail {
		return nil, 0, errors.New("merge failure")
	}
	return p.SegmentPlugin.MergeUsing(segments, drops, path, closeCh, s, config)
}

// failNext makes the next n merges fail.
func (p *failingMergePlugin) failNext(n int) {
	p.m.Lock()
	p.failures = n
	p.m.Unlock()
}

// intervals returns the time that went by between consecutive merges.
func (p *failingMergePlugin) intervals() []time.Duration {
	p.m.Lock()
	defer p.m.Unlock()

	var rv []time.Duration
	for i := 1; i < len(p.attempts); i++ {
		rv = append(rv, p.attempts[i].Sub(p.attempts[i-1]))
	}
	return rv
}

// TestMergerRetryOnFailingMerge has the merger of an index on disk run into
// merges that fail, the way they do when a segment cannot be read. The clock
// is a fake one, so the pauses between the attempts are exact.
func TestMergerRetryOnFailingMerge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := CreateConfig("TestMergerRetryOnFailingMerge")
		err := InitTest(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			err := DestroyTest(cfg)
			if err != nil {
				t.Log(err)
			}
		}()

		analysisQueue := index.NewAnalysisQueue(1)
		defer analysisQueue.Close()
		idx, err := NewScorch(Name, cfg, analysisQueue)
		if err != nil {
			t.Fatal(err)
		}
		s := idx.(*Scorch)
		plugin := &failingMergePlugin{SegmentPlugin: s.segPlugin}
		s.segPlugin = plugin
		plugin.failNext(3)

		err = idx.Open()
		if err != nil {
			t.Fatalf("error opening index: %v", err)
		}
		// a test that fails early must not leave the index running.
		closed := false
		defer func() {
			if !closed {
				_ = idx.Close()
			}
		}()

		// every batch is persisted as a segment file of its own, and the
		// merger sets out to merge them as soon as there are two.
		indexDoc := func(id string) {
			batch := index.NewBatch()
			doc := document.NewDocument(id)
			doc.AddField(document.NewTextField("name", []uint64{}, []byte("test")))
			batch.Update(doc)
			err := idx.Batch(batch)
			if err != nil {
				t.Fatal(err)
			}
		}
		indexDoc("1")
		indexDoc("2")

		// three failed merges take 1s + 2s + 4s of pauses to get past.
		time.Sleep(time.Minute)
		synctest.Wait()
		want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
		if got := plugin.intervals(); !slices.Equal(got, want) {
			t.Errorf("expected merges to be retried after %v, got: %v", want, got)
		}
		if n := atomic.LoadUint64(&s.stats.TotFileMergeLoopErr); n != 3 {
			t.Errorf("expected 3 merge loop errors, got: %d", n)
		}
		if n := atomic.LoadUint64(&s.stats.TotFileSegmentsAtRoot); n != 1 {
			t.Errorf("expected one file segment at the root, got: %d", n)
		}

		// the index has to close without sitting out a pause. Two failures
		// are lined up, so that a merger which does not pause at all shows
		// up as well, with more than the one merge.
		plugin.failNext(2)
		indexDoc("3")
		synctest.Wait()
		start := time.Now()
		closed = true
		err = idx.Close()
		if err != nil {
			t.Fatal(err)
		}
		if got := len(plugin.intervals()); got != 4 || time.Since(start) != 0 {
			t.Errorf("expected close to cut the pause short after 5 merges,"+
				" got %d merges and a wait of %v", got+1, time.Since(start))
		}
	})
}

// TestMergerRetryDelay sends the merger loop requests whose merge plans
// fail, and checks on a fake clock how long it pauses before each retry.
func TestMergerRetryDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &Scorch{
			root:                &IndexSnapshot{refs: 1},
			closeCh:             make(chan struct{}),
			forceMergeRequestCh: make(chan *mergerCtrl),
		}
		s.asyncTasks.Add(1)
		go s.mergerLoop()

		// failingPlan returns a merge plan function that fails the given
		// number of times before it comes back with nothing to merge. It
		// records the time that went by ahead of each call.
		var intervals []time.Duration
		failingPlan := func(ctx context.Context, failures int) context.Context {
			intervals = nil
			last := time.Now()
			var planFunc mergePlanFunc = func(*IndexSnapshot) (*mergeplan.MergePlan, error) {
				intervals = append(intervals, time.Since(last))
				last = time.Now()
				if len(intervals) <= failures {
					return nil, errors.New("merge plan failure")
				}
				return nil, nil
			}
			return context.WithValue(ctx, mergePlanFuncKey, planFunc)
		}
		request := func(ctx context.Context) *mergerCtrl {
			msg := &mergerCtrl{ctx: ctx, doneCh: make(chan struct{})}
			s.forceMergeRequestCh <- msg
			return msg
		}

		// the pause doubles with every failure until it reaches the maximum.
		msg := request(failingPlan(context.Background(), 8))
		<-msg.doneCh
		want := []time.Duration{0, time.Second, 2 * time.Second, 4 * time.Second,
			8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
		if !slices.Equal(intervals, want) {
			t.Errorf("expected retries after %v, got: %v", want, intervals)
		}
		if n := atomic.LoadUint64(&s.stats.TotFileMergeLoopErr); n != 8 {
			t.Errorf("expected 8 merge loop errors, got: %d", n)
		}

		// the merge that went through has reset the pause, so 3 seconds are
		// enough for three attempts. Cancelling the request then cuts the
		// pause before the fourth one short.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		msg = request(failingPlan(ctx, 3))
		time.Sleep(3 * time.Second)
		synctest.Wait()
		start := time.Now()
		cancel()
		<-msg.doneCh
		want = []time.Duration{0, time.Second, 2 * time.Second}
		if !slices.Equal(intervals, want) || time.Since(start) != 0 {
			t.Errorf("expected cancel to end the request after retries at %v,"+
				" got: %v and a wait of %v", want, intervals, time.Since(start))
		}

		// the cancel has reset the pause as well.
		msg = request(failingPlan(context.Background(), 1))
		<-msg.doneCh
		want = []time.Duration{0, time.Second}
		if !slices.Equal(intervals, want) {
			t.Errorf("expected retries after %v, got: %v", want, intervals)
		}

		// a request that is handed its error is not retried.
		mergeDone := make(chan error, 1)
		ctx = context.WithValue(context.Background(), mergeDoneKey, mergeDone)
		s.forceMergeRequestCh <- &mergerCtrl{ctx: failingPlan(ctx, 1)}
		if err := <-mergeDone; err == nil {
			t.Errorf("expected the merge error to be reported")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if len(intervals) != 1 || len(mergeDone) != 0 {
			t.Errorf("expected a single attempt and a single result,"+
				" got %d attempts and %d more results", len(intervals), len(mergeDone))
		}

		// no reference on the snapshot is held on to through a pause, and
		// closing the index cuts the pause short.
		request(failingPlan(context.Background(), 1))
		synctest.Wait()
		s.root.m.Lock()
		refs := s.root.refs
		s.root.m.Unlock()
		if refs != 1 {
			t.Errorf("expected 1 reference on the root, got: %d", refs)
		}
		start = time.Now()
		close(s.closeCh)
		s.asyncTasks.Wait()
		if len(intervals) != 1 || time.Since(start) != 0 {
			t.Errorf("expected close to end the loop after 1 attempt,"+
				" got %d attempts and a wait of %v", len(intervals), time.Since(start))
		}
	})
}
