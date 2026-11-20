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

package bleve

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/query"
	index "github.com/blevesearch/bleve_index_api"
)

// perSegmentSearchEnabled is the switch of the per segment search path. It is
// on, and is turned off to compare the two paths.
var perSegmentSearchEnabled atomic.Bool

// perSegmentSearches counts the searches served by the per segment path.
var perSegmentSearches atomic.Uint64

// topNCollectorsBuilt counts the TopNCollectors built by searches: one for each
// search that the per segment path doesn't serve.
var topNCollectorsBuilt atomic.Uint64

func init() {
	perSegmentSearchEnabled.Store(true)
}

// perSegmentSearchEligible reports whether a search request may be served by
// the per segment search path: a per segment searcher, built by the query itself
// (see query.PerSegmentQuery), feeding the per segment collector (see
// search/collector.PerSegmentTopNCollector).
//
// That path produces the same hits as the regular one, but only for a narrow
// kind of request. It is limited to a term query, a match of terms, or a
// conjunction or disjunction of those, in any sort order, that needs nothing more
// than the score of each hit (or that there be none, with Score: "none"):
// no locations or highlights, facets, KNN, search after / before, pre search data,
// synonyms, nested documents or score fusion. (Explanations are fine: the
// collector asks for those of the hits it returns once it has them. A search that
// has no scores has none to explain, and its hits come without.)
//
// Whether the index reader is able to provide per segment postings isn't
// decided here: if it can't, the query's per segment searcher is refused
// (search.ErrPerSegmentUnsupported, see perSegmentSearcherFor), and the search is
// run by the regular searcher and the regular collector.
func perSegmentSearchEligible(ctx context.Context, req *SearchRequest,
	fts search.FieldTermSynonymMap, fusion bool) bool {
	if !perSegmentSearchEnabled.Load() {
		return false
	}
	if !query.SupportsPerSegment(req.Query) {
		return false
	}
	if req.IncludeLocations || req.Highlight != nil {
		return false
	}
	if requestHasKNN(req) || len(req.PreSearchData) > 0 {
		return false
	}
	if fts != nil || fusion {
		return false
	}
	if nestedMode, ok := ctx.Value(search.NestedSearchKey).(bool); ok && nestedMode {
		return false
	}
	// an application supplied document match handler expects DocumentMatches
	if ctx.Value(search.MakeDocumentMatchHandlerKey) != nil {
		return false
	}
	return true
}

// perSegmentSearcherFor returns the per segment searcher of the search if the
// request is one that the per segment path serves and the index can serve it that
// way; otherwise nil, and the search is run by the regular path. A searcher that
// is returned is closed by the caller.
func perSegmentSearcherFor(ctx context.Context, req *SearchRequest, reader index.IndexReader,
	m mapping.IndexMapping, options search.SearcherOptions) (search.PerSegmentSearcher, error) {
	pq, ok := req.Query.(query.PerSegmentQuery)
	if !ok {
		return nil, nil
	}
	rv, err := pq.PerSegmentSearcher(ctx, reader, m, options)
	if errors.Is(err, search.ErrPerSegmentUnsupported) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	perSegmentSearches.Add(1)
	return rv, nil
}

// perSegmentCollectorPrunes is whether a request is collected by the per segment
// collector that prunes, which is passive (the searcher puts what it finds in it),
// and not by the one that sorts, which pulls every match. Hits ordered by
// descending score only are collected by the one that prunes, unless facets are
// asked for (every match counts in them) or a page after some hit (see below).
// SearchBefore has been turned into a search after of the reverse order by then.
func perSegmentCollectorPrunes(req *SearchRequest) bool {
	return req.Sort.IsScoreDescending() && len(req.Facets) == 0 && req.SearchAfter == nil
}
