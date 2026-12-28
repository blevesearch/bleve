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

package search

import (
	"context"
	"fmt"
	"runtime"
	"runtime/debug"
)

// What a per segment search is collected into: a PerSegmentCollector, the heap of
// the best hits (shared by all the segments, which are read in index order) and
// the totals.
//
// It is the other way round from Collector, which drives a search: calls the
// searcher for its matches and keeps the best. Here the searcher drives, and puts
// what it finds in the PerSegmentCollector. A searcher that has nothing better to
// do is drained, a match at a time (DrainPerSegmentSearcher); one that knows how
// to do better offers an optimized path (OptimizedPerSegmentSearcher).
// CollectPerSegment picks between the two.
//
// (Collectors of other orders, with facets or paging by search after, need every
// match to be seen by the collector, which does drive: they live in
// search/collector, and pull with NextMatch.)

// PerSegmentCollector is what a per segment search is collected into: the best
// hits, and totals. The searcher drives, and calls it; it does not call the
// searcher.
type PerSegmentCollector interface {
	// Limit is how many hits the collection can use in all.
	Limit() int

	// Heap is the heap that the hits of segment seg are offered to. The hits
	// of all the segments may go to the same heap, so Threshold is a bound
	// across segments. Segments have to be collected one after the other, in
	// index order, and the hits of a segment offered in ascending doc number
	// order: that is what lets a hit which ties the worst kept one be turned
	// down without comparing doc numbers.
	Heap(seg int) *PerSegmentHeap

	// Threshold is the score a hit has to beat to be kept, if the heap is full
	// and so there is one. It only ever goes up.
	Threshold() (score float32, full bool)

	// AddTotal adds n to the number of matches of segment seg. Every match
	// that was visited has to be counted, offered to the heap or not. The Ord
	// of a hit that is offered is its 0-based position among those.
	AddTotal(seg int, n uint64)

	// ObserveMaxScore reports the highest score of a block (or a segment).
	ObserveMaxScore(score float32)

	// MarkPruned records that the collection didn't visit every match, because
	// it could tell that they could not make the top hits. The total is then a
	// lower bound, not the number of matches. Max score and the top hits are
	// still exact.
	MarkPruned()
}

// CollectPerSegment lets a searcher fill the collector: by its optimized path if
// it has one that can serve the search, and otherwise by being drained. A search
// for no hits is always drained: it is a count, and every match is visited. A
// runtime error in an algorithm of the searcher is returned as the error of the
// search, see RecoverPerSegmentPanic.
//
// stopAfter is how many matches are enough for a search that has no scores, as any
// of them will do; 0 is for a search that needs them all.
func CollectPerSegment(ctx context.Context, searcher PerSegmentSearcher,
	coll PerSegmentCollector, stopAfter int, checkDoneEvery uint64) (err error) {
	defer RecoverPerSegmentPanic(&err)
	if opt, ok := searcher.(OptimizedPerSegmentSearcher); ok && coll.Limit() > 0 && opt.CanCollectOptimized() {
		return opt.CollectOptimized(ctx, coll)
	}
	return DrainPerSegmentSearcher(ctx, searcher, coll, stopAfter, checkDoneEvery)
}

// RecoverPerSegmentPanic turns a runtime error panic into the error of a collection,
// to be deferred. The algorithms index dense arrays by doc offset and trust that
// their cursors are where they say: a mistake there is a runtime panic. It fails
// the search that hit it, not the process, and says what went wrong and where.
// (Other panics are not touched.)
func RecoverPerSegmentPanic(err *error) {
	if r := recover(); r != nil {
		rerr, isRuntime := r.(runtime.Error)
		if !isRuntime {
			panic(r)
		}
		stack := debug.Stack()
		if len(stack) > 2048 {
			stack = stack[:2048]
		}
		*err = fmt.Errorf("search: the per segment search failed: %v\n%s", rerr, stack)
	}
}

// DrainPerSegmentSearcher is the generic collection: ask the searcher for its
// next match until there are none, offering each to the heap of its segment.
// Every match is visited and counted, or the first stopAfter if that is not 0: the
// total is then a lower bound.
func DrainPerSegmentSearcher(ctx context.Context, searcher PerSegmentSearcher,
	coll PerSegmentCollector, stopAfter int, checkDoneEvery uint64) error {
	var (
		seg      = -1 // the segment being read, whose matches are counted
		h        *PerSegmentHeap
		thr      float32
		full     bool
		total    uint64  // matches of the segment so far
		maxScore float32 // the highest score of its matches
		seen     uint64
	)
	// what is known of a segment is told to the collector when it's done with
	flush := func() {
		if seg >= 0 {
			coll.AddTotal(seg, total)
			coll.ObserveMaxScore(maxScore)
		}
	}
	for {
		m, ok, err := searcher.NextMatch()
		if err != nil {
			return err
		}
		if !ok {
			flush()
			return nil
		}

		if seen%checkDoneEvery == 0 {
			select {
			case <-ctx.Done():
				RecordSearchCost(ctx, AbortM, 0)
				return ctx.Err()
			default:
			}
		}
		seen++

		if m.Seg != seg {
			flush()
			seg, total, maxScore = m.Seg, 0, 0
			h = coll.Heap(seg)
			thr, full = h.Threshold()
		}
		ord := uint32(total)
		total++
		if m.Score > maxScore {
			maxScore = m.Score
		}

		// Matches come in ascending doc order, so one that ties the worst hit
		// kept ranks below it: only a better score gets in.
		if !full || m.Score > thr {
			h.Offer(PerSegmentHit{Score: m.Score, Doc: m.Doc, Ord: ord, Seg: uint32(seg)})
			thr, full = h.Threshold()
		}
		if stopAfter > 0 && seen >= uint64(stopAfter) {
			coll.MarkPruned()
			flush()
			return nil
		}
	}
}

// PerSegmentHit is a candidate hit of a segment.
type PerSegmentHit struct {
	Score float32
	Doc   uint64 // global doc number
	// Ord is the 0-based position of the hit among the matches of its segment
	Ord uint32
	Seg uint32
}

// Worse reports whether a ranks below b: a lower score, or the same score and
// a later doc number (the order in which the TopN collector breaks ties).
func (a PerSegmentHit) Worse(b PerSegmentHit) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.Doc > b.Doc
}

// PerSegmentHeap is a min-heap of the best k hits offered to it: its root is
// the worst of them.
type PerSegmentHeap struct {
	hits []PerSegmentHit
	k    int
}

// perSegmentHeapPreAlloc caps what the heap allocates up front.
const perSegmentHeapPreAlloc = 1000

func NewPerSegmentHeap(k int) *PerSegmentHeap {
	backing := k
	if backing > perSegmentHeapPreAlloc {
		backing = perSegmentHeapPreAlloc
	}
	return &PerSegmentHeap{hits: make([]PerSegmentHit, 0, backing), k: k}
}

// Len is how many hits are kept.
func (h *PerSegmentHeap) Len() int { return len(h.hits) }

// Hits are the hits kept, in no particular order.
func (h *PerSegmentHeap) Hits() []PerSegmentHit { return h.hits }

// Threshold returns the score that a hit has to beat to be kept, if the heap
// is full and so there is one. A hit which merely ties it ranks below it, as
// long as hits are offered in ascending doc number order.
func (h *PerSegmentHeap) Threshold() (score float32, full bool) {
	if h.k == 0 {
		return 0, true
	}
	if len(h.hits) < h.k {
		return 0, false
	}
	return h.hits[0].Score, true
}

// Offer adds the hit if it ranks among the best k so far.
func (h *PerSegmentHeap) Offer(hit PerSegmentHit) {
	if h.k == 0 {
		return
	}
	if len(h.hits) < h.k {
		h.hits = append(h.hits, hit)
		h.siftUp(len(h.hits) - 1)
		return
	}
	if h.hits[0].Worse(hit) {
		h.hits[0] = hit
		h.siftDown(0)
	}
}

func (h *PerSegmentHeap) siftUp(i int) {
	hs := h.hits
	for i > 0 {
		parent := (i - 1) / 2
		if !hs[i].Worse(hs[parent]) {
			break
		}
		hs[i], hs[parent] = hs[parent], hs[i]
		i = parent
	}
}

func (h *PerSegmentHeap) siftDown(i int) {
	hs := h.hits
	n := len(hs)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		worst := l
		if r := l + 1; r < n && hs[r].Worse(hs[l]) {
			worst = r
		}
		if !hs[worst].Worse(hs[i]) {
			return
		}
		hs[i], hs[worst] = hs[worst], hs[i]
		i = worst
	}
}
