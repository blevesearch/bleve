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

package collector

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/size"
	index "github.com/blevesearch/bleve_index_api"
)

var reflectStaticSizePerSegmentTopNCollector int
var reflectStaticSizePerSegmentHit int

func init() {
	var c PerSegmentTopNCollector
	reflectStaticSizePerSegmentTopNCollector = int(reflect.TypeOf(c).Size())
	var h search.PerSegmentHit
	reflectStaticSizePerSegmentHit = int(reflect.TypeOf(h).Size())
}

// PerSegmentTopNCollector collects the top N hits of a search.PerSegmentSearcher,
// ordered by descending score. It is a search.PerSegmentCollector: it does not
// drive the search. The searcher does, and puts what it finds in the collector's
// heap of the best hits so far, shared by all the segments (which are read one
// after the other, in index order, so what a hit has to beat to be kept is the
// worst of the best hits of all the segments so far). See
// search.CollectPerSegment. A searcher that skips blocks that can't make the top
// hits leaves matches out of the total, which is then a lower bound (see
// EarlyStopped).
//
// Once the searcher is done, Finish sorts the heap into the top hits, and
// makes them the results.
//
// For a scored search it gives the hits TopNCollector gives for a score sorted
// search on the same searcher -- same order, ties going to the lower doc
// number, same total unless it pruned -- with scores within float32 precision.
// A search without scores comes out as the first N matches in doc order (all
// scores are 0, and ties go to the lower doc number); it can stop once it has them
// (see search.CollectPerSegment), the total being a lower bound then. Hits can be
// explained (see SetExplain).
//
// Descending score is the only order it serves, and it doesn't count facets or
// page after a hit: both need every match, which it may skip. Those searches are
// collected by PerSegmentSortedCollector.
type PerSegmentTopNCollector struct {
	size int
	skip int
	// k is how many hits are kept: those that are returned, and those skipped
	k int

	// what the searcher has put in: the best hits, the number of matches of each
	// segment, and the highest score
	heap          *search.PerSegmentHeap
	totals        []uint64
	observedScore float32
	pruned        bool

	// room for the totals of the usual number of segments, so that counting
	// doesn't grow a slice one append at a time
	totalsBuf [16]uint64

	// what Finish makes of it
	total    uint64
	maxScore float64
	took     time.Duration
	results  search.DocumentMatchCollection

	startTime time.Time

	// explain: the hits returned come with their explanations
	explain bool
}

var _ search.PerSegmentCollector = (*PerSegmentTopNCollector)(nil)

// NewPerSegmentTopNCollector builds a collector to find the top 'size' hits,
// skipping over the first 'skip' hits.
func NewPerSegmentTopNCollector(size int, skip int) *PerSegmentTopNCollector {
	rv := &PerSegmentTopNCollector{size: size, skip: skip, k: size + skip, startTime: time.Now()}
	rv.totals = rv.totalsBuf[:0]
	return rv
}

// SetExplain makes the collection explain the hits it returns. Nothing is
// explained while the matches are found: the explanations are asked of the
// searcher (see search.PerSegmentSearcher.ExplainMatch) for the few hits that are left once
// the collection is done.
func (hc *PerSegmentTopNCollector) SetExplain(explain bool) { hc.explain = explain }

// Limit implements search.PerSegmentCollector.
func (hc *PerSegmentTopNCollector) Limit() int { return hc.k }

// Heap implements search.PerSegmentCollector. There is a single heap for all the
// segments: the threshold a hit has to beat is that of the best hits of all the
// segments so far, which is what lets a searcher that prunes start pruning from
// the first doc of a later segment.
func (hc *PerSegmentTopNCollector) Heap(seg int) *search.PerSegmentHeap {
	if hc.heap == nil {
		hc.heap = search.NewPerSegmentHeap(hc.k)
	}
	return hc.heap
}

// Threshold implements search.PerSegmentCollector.
func (hc *PerSegmentTopNCollector) Threshold() (float32, bool) {
	if hc.heap == nil {
		return 0, hc.k == 0
	}
	return hc.heap.Threshold()
}

// AddTotal implements search.PerSegmentCollector.
func (hc *PerSegmentTopNCollector) AddTotal(seg int, n uint64) {
	for len(hc.totals) <= seg {
		hc.totals = append(hc.totals, 0)
	}
	hc.totals[seg] += n
}

// ObserveMaxScore implements search.PerSegmentCollector.
func (hc *PerSegmentTopNCollector) ObserveMaxScore(score float32) {
	if score > hc.observedScore {
		hc.observedScore = score
	}
}

// MarkPruned implements search.PerSegmentCollector.
func (hc *PerSegmentTopNCollector) MarkPruned() { hc.pruned = true }

// hitSlab makes the DocumentMatches of the hits that are returned: one allocation
// for all of them, and one for their internal ids, where a DocumentMatch of its own
// for each takes two apiece. (They are not pooled, so nothing is asked of whoever
// gets the hits.) The hits of a slab are kept alive by any one of them being kept.
type hitSlab struct {
	dms []search.DocumentMatch
	ids []byte
}

func newHitSlab(n int) hitSlab {
	return hitSlab{dms: make([]search.DocumentMatch, n), ids: make([]byte, 8*n)}
}

// next is the DocumentMatch of the i-th hit, with the internal id of its doc.
func (s *hitSlab) next(i int, doc uint64) *search.DocumentMatch {
	dm := &s.dms[i]
	dm.IndexInternalID = index.NewIndexInternalID(s.ids[i*8:i*8:(i+1)*8], doc)
	return dm
}

// explainPerSegmentHit gives the hit, which is a match of the doc in segment seg,
// the explanation its searcher has of it, and checks that the explanation shows
// the score the hit was ranked by, to the bit: a searcher whose explanation
// works scores out another way has to be told, not shown.
func explainPerSegmentHit(searcher search.PerSegmentSearcher, dm *search.DocumentMatch, seg int, doc uint64) error {
	expl, match, err := searcher.ExplainMatch(seg, doc)
	if err != nil {
		return err
	}
	if !match {
		return fmt.Errorf("collector: hit %s of segment %d is not a match to explain", dm.ID, seg)
	}
	if expl.Value != dm.Score {
		return fmt.Errorf("collector: the explanation of hit %s scores %v, the hit %v",
			dm.ID, expl.Value, dm.Score)
	}
	dm.Expl = expl
	return nil
}

// Finish is what is done once the searcher has put in all it has: the heap is
// sorted into the top hits, and the hits to be returned are made, with their
// external ids and, if asked for, their explanations (which are those of the
// searcher).
func (hc *PerSegmentTopNCollector) Finish(ctx context.Context, searcher search.PerSegmentSearcher,
	reader index.IndexReader) error {
	top, hitBase := hc.merge()

	statsCallbackFn := ctx.Value(search.SearchIOStatsCallbackKey)
	if statsCallbackFn != nil {
		// no docvalues are read by this collector
		statsCallbackFn.(search.SearchIOStatsCallbackFunc)(0)
		search.RecordSearchCost(ctx, search.AddM, 0)
	}

	hc.took = time.Since(hc.startTime)

	if hc.skip < len(top) {
		top = top[hc.skip:]
	} else {
		top = nil
	}
	if len(top) > hc.size {
		top = top[:hc.size]
	}

	// only the hits to be returned become DocumentMatches
	hc.results = make(search.DocumentMatchCollection, 0, len(top))
	slab := newHitSlab(len(top))
	for i, hit := range top {
		dm := slab.next(i, hit.Doc)
		dm.Score = float64(hit.Score)
		dm.HitNumber = hitBase[hit.Seg] + uint64(hit.Ord) + 1
		dm.Sort = sortByScoreOpt
		var err error
		dm.ID, err = reader.ExternalID(dm.IndexInternalID)
		if err != nil {
			return err
		}
		if hc.explain {
			if err := explainPerSegmentHit(searcher, dm, int(hit.Seg), hit.Doc); err != nil {
				return err
			}
		}
		dm.Complete(nil)
		hc.results = append(hc.results, dm)
	}
	return nil
}

// merge turns what was collected into the best skip+size hits, best first. It
// also returns, for each segment, how many matches precede its own: the hit
// number TopNCollector gives a hit is its place in the stream of matches, which
// runs segment after segment.
func (hc *PerSegmentTopNCollector) merge() ([]search.PerSegmentHit, []uint64) {
	hitBase := make([]uint64, len(hc.totals))
	var total uint64
	for seg, n := range hc.totals {
		hitBase[seg] = total
		total += n
	}
	hc.total = total
	hc.maxScore = float64(hc.observedScore)

	var top []search.PerSegmentHit
	if hc.heap != nil {
		top = hc.heap.Hits()
	}
	sort.Slice(top, func(i, j int) bool { return top[j].Worse(top[i]) })
	return top, hitBase
}

// Size is an estimate of the memory the collector needs: the hits kept for a
// segment, and for the merge.
func (hc *PerSegmentTopNCollector) Size() int {
	k := min(hc.size+hc.skip, 1000)
	return reflectStaticSizePerSegmentTopNCollector + size.SizeOfPtr +
		2*k*reflectStaticSizePerSegmentHit
}

// Results returns the collected hits
func (hc *PerSegmentTopNCollector) Results() search.DocumentMatchCollection {
	return hc.results
}

// Total returns the total number of hits
func (hc *PerSegmentTopNCollector) Total() uint64 {
	return hc.total
}

// MaxScore returns the maximum score seen across all the hits
func (hc *PerSegmentTopNCollector) MaxScore() float64 {
	return hc.maxScore
}

// Took returns the time spent collecting hits
func (hc *PerSegmentTopNCollector) Took() time.Duration {
	return hc.took
}

// EarlyStopped reports whether the searcher pruned, and so left matches out of
// the total: it is then a lower bound.
func (hc *PerSegmentTopNCollector) EarlyStopped() bool {
	return hc.pruned
}
