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
	"errors"
	"reflect"
	"time"

	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/size"
	index "github.com/blevesearch/bleve_index_api"
)

var reflectStaticSizePerSegmentStreamCollector int

func init() {
	var c PerSegmentStreamCollector
	reflectStaticSizePerSegmentStreamCollector = int(reflect.TypeOf(c).Size())
}

// PerSegmentStreamCollector hands every match of a search.PerSegmentSearcher to the
// document match handler of the application (search.MakeDocumentMatchHandlerKey),
// in index order, and keeps none: a search with a handler has no results of its
// own, only a total and a highest score.
//
// The handler sees every match, whatever the size of the request, so there is
// nothing to prune: the matches are pulled with NextMatch, whatever the query.
//
// The hit given to the handler has its score and sort value, its internal id, and
// its id if the handler asked for it. As search.DocumentMatchHandler says, it is
// only the handler's until it returns: the next match is given in the same
// DocumentMatch.
type PerSegmentStreamCollector struct {
	handler   search.DocumentMatchHandler
	loadID    bool
	sort      []string // the sort value of every hit
	stopAfter uint64

	total    uint64
	maxScore float64
	took     time.Duration
	stopped  bool
}

var _ search.Collector = (*PerSegmentStreamCollector)(nil)

// NewPerSegmentStreamCollector builds the collector for the handler that
// makeHandler makes. sortedByScore is whether the search is sorted by score, which
// is then the sort value of its hits; they have none otherwise. It returns
// search.ErrPerSegmentUnsupported if no handler is made, as by one that only works
// with a TopNCollector.
func NewPerSegmentStreamCollector(makeHandler search.MakeDocumentMatchHandler,
	reader index.IndexReader, sortedByScore bool) (*PerSegmentStreamCollector, error) {
	hc := &PerSegmentStreamCollector{}
	if sortedByScore {
		hc.sort = sortByScoreOpt
	}
	var err error
	hc.handler, hc.loadID, err = makeHandler(&search.SearchContext{
		DocumentMatchPool: search.NewDocumentMatchPool(0, 0),
		Collector:         hc,
		IndexReader:       reader,
	})
	if err != nil {
		return nil, err
	}
	if hc.handler == nil {
		return nil, search.ErrPerSegmentUnsupported
	}
	return hc, nil
}

// SetEarlyStop makes Stream stop once the handler was given n matches; n <= 0
// disables.
func (hc *PerSegmentStreamCollector) SetEarlyStop(n int) { hc.stopAfter = uint64(max(n, 0)) }

// Stream gives the matches of the searcher to the handler, and then a nil, which
// tells it that there are no more.
func (hc *PerSegmentStreamCollector) Stream(ctx context.Context, searcher search.PerSegmentSearcher,
	reader index.IndexReader) (err error) {
	defer search.RecoverPerSegmentPanic(&err)
	startTime := time.Now()

	var hit search.DocumentMatch
	for {
		if hc.total%CheckDoneEvery == 0 {
			select {
			case <-ctx.Done():
				search.RecordSearchCost(ctx, search.AbortM, 0)
				return ctx.Err()
			default:
			}
		}
		m, ok, err := searcher.NextMatch()
		if err != nil {
			return err
		}
		if !ok {
			break
		}

		hc.total++
		id := index.NewIndexInternalID(hit.IndexInternalID, m.Doc)
		hit = search.DocumentMatch{
			IndexInternalID: id,
			Score:           float64(m.Score),
			Sort:            hc.sort,
			HitNumber:       hc.total,
		}
		hc.maxScore = max(hc.maxScore, hit.Score)
		if hc.loadID {
			if hit.ID, err = reader.ExternalID(id); err != nil {
				return err
			}
		}
		if err = hc.handler(&hit); err != nil {
			return err
		}
		if hc.stopAfter > 0 && hc.total >= hc.stopAfter {
			hc.stopped = true
			break
		}
	}

	if cb := ctx.Value(search.SearchIOStatsCallbackKey); cb != nil {
		// no docvalues are read by this collector
		cb.(search.SearchIOStatsCallbackFunc)(0)
		search.RecordSearchCost(ctx, search.AddM, 0)
	}

	if err = hc.handler(nil); err != nil {
		return err
	}
	hc.took = time.Since(startTime)
	return nil
}

// Size is an estimate of the memory the collector needs.
func (hc *PerSegmentStreamCollector) Size() int {
	return reflectStaticSizePerSegmentStreamCollector + size.SizeOfPtr
}

// Total returns the number of matches given to the handler.
func (hc *PerSegmentStreamCollector) Total() uint64 { return hc.total }

// MaxScore returns the highest score of those.
func (hc *PerSegmentStreamCollector) MaxScore() float64 { return hc.maxScore }

// Took returns the time spent streaming.
func (hc *PerSegmentStreamCollector) Took() time.Duration { return hc.took }

// EarlyStopped reports whether it stopped at the limit of SetEarlyStop: the total
// is then a lower bound.
func (hc *PerSegmentStreamCollector) EarlyStopped() bool { return hc.stopped }

// The rest is there for the collector to be a search.Collector, which is what a
// handler is told about the search it is for.

// Collect is not how this collector is used, see Stream: it returns an error.
func (hc *PerSegmentStreamCollector) Collect(context.Context, search.Searcher, index.IndexReader) error {
	return errors.New("collector: a per segment stream collector doesn't collect a regular searcher")
}

// Results returns no hits: the handler was given them.
func (hc *PerSegmentStreamCollector) Results() search.DocumentMatchCollection {
	return search.DocumentMatchCollection{}
}

// SetFacetsBuilder does nothing: searches with facets are not streamed this way.
func (hc *PerSegmentStreamCollector) SetFacetsBuilder(*search.FacetsBuilder) {}

// FacetResults returns nothing.
func (hc *PerSegmentStreamCollector) FacetResults() search.FacetResults { return nil }
