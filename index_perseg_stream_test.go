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
	"fmt"
	"reflect"
	"testing"

	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/query"
	index "github.com/blevesearch/bleve_index_api"
)

// streamTestQueries are the queries that are streamed on both paths.
func streamTestQueries() map[string]func() query.Query {
	return map[string]func() query.Query{
		"term":         func() query.Query { return termQueryOn("body", "common") },
		"no such term": func() query.Query { return termQueryOn("body", "nothing") },
		"and":          func() query.Query { return query.NewConjunctionQuery(terms("common", "even")) },
		"or":           func() query.Query { return query.NewDisjunctionQuery(terms("common", "even", "rare")) },
		"or, min 2": func() query.Query {
			q := query.NewDisjunctionQuery(terms("common", "even", "five"))
			q.SetMin(2)
			return q
		},
		"and of ors": func() query.Query {
			return query.NewConjunctionQuery([]query.Query{termQueryOn("body", "common"),
				query.NewDisjunctionQuery(terms("even", "five"))})
		},
		"boolean": func() query.Query {
			return booleanOf(terms("common"), terms("even", "rare"), terms("five"), 0)
		},
		"query string":  func() query.Query { return queryString("body:common +body:even -body:rare") },
		"and, one rare": func() query.Query { return query.NewConjunctionQuery(terms("common", "rare")) },
	}
}

// streamedHit is what a handler can tell of a hit.
type streamedHit struct {
	id     string
	doc    string
	score  float64
	sort   string
	number uint64
}

type streamRecorder struct {
	hits   []streamedHit
	nils   int
	failAt int // the hit to fail at, 1-based
	noID   bool
}

var errStreamHandler = errors.New("the handler has had enough")

func (r *streamRecorder) context() context.Context {
	mk := func(sc *search.SearchContext) (search.DocumentMatchHandler, bool, error) {
		if sc.IndexReader == nil || sc.DocumentMatchPool == nil || sc.Collector == nil {
			return nil, false, errors.New("incomplete search context")
		}
		return func(hit *search.DocumentMatch) error {
			if hit == nil {
				r.nils++
				return nil
			}
			r.hits = append(r.hits, streamedHit{id: hit.ID, doc: string(hit.IndexInternalID),
				score: hit.Score, sort: fmt.Sprint(hit.Sort), number: hit.HitNumber})
			// a handler may do as it likes with a hit: none of it is to show in the next
			hit.Fields = map[string]interface{}{"left": "over"}
			hit.ID, hit.Score = "overwritten", -1
			if len(r.hits) == r.failAt {
				return errStreamHandler
			}
			return nil
		}, !r.noID, nil
	}
	return context.WithValue(context.Background(), search.MakeDocumentMatchHandlerKey,
		search.MakeDocumentMatchHandler(mk))
}

// streamBothPaths runs the request with a handler on the regular path and on the
// per segment one, and checks that the second is what served it.
func streamBothPaths(t *testing.T, idx Index, mkReq func() *SearchRequest, what string) (old, got *SearchResult, oldRec, gotRec *streamRecorder) {
	t.Helper()
	oldRec, gotRec = &streamRecorder{}, &streamRecorder{}
	perSegmentSearchEnabled.Store(false)
	old, err := idx.SearchInContext(oldRec.context(), mkReq())
	perSegmentSearchEnabled.Store(true)
	if err != nil {
		t.Fatalf("%s: regular: %v", what, err)
	}
	before := perSegmentSearches.Load()
	got, err = idx.SearchInContext(gotRec.context(), mkReq())
	if err != nil {
		t.Fatalf("%s: per segment: %v", what, err)
	}
	if perSegmentSearches.Load() != before+1 {
		t.Fatalf("%s: not served by the per segment path", what)
	}
	return old, got, oldRec, gotRec
}

// A document match handler is given the same hits, in the same order, on both
// paths, whatever the size: it is not limited to that many, but for a search
// without scores that is sorted by score, where any of them will do.
func TestPerSegmentStreamMatchesRegularSearch(t *testing.T) {
	sorts := map[string]search.SortOrder{
		"score": {&search.SortScore{Desc: true}},
		"none":  {}, // what a search with an empty list of sorts has
	}
	for _, model := range []string{index.DefaultScoringModel, index.BM25Scoring} {
		idx, cleanup := perSegmentTestIndex(t, model, nil)
		defer cleanup()
		if _, deleted := segmentCountAndDeletions(t, idx); !deleted {
			t.Fatal("the index should have deletions")
		}
		for qname, mkQuery := range streamTestQueries() {
			for sname, sort := range sorts {
				for _, score := range []string{"", ScoreNone} {
					for _, pg := range []struct{ size, from int }{{0, 0}, {1, 0}, {10, 3}} {
						what := fmt.Sprintf("%s/%s/sort %s/score %q size=%d from=%d", model, qname, sname, score, pg.size, pg.from)
						old, got, oldRec, gotRec := streamBothPaths(t, idx, func() *SearchRequest {
							r := NewSearchRequestOptions(mkQuery(), pg.size, pg.from, false)
							r.Sort = sort.Copy()
							r.Score = score
							return r
						}, what)

						if len(old.Hits) != 0 || got.Hits == nil || len(got.Hits) != 0 {
							t.Fatalf("%s: results have hits: %d, %d", what, len(old.Hits), len(got.Hits))
						}
						if old.Total != got.Total || old.TotalRelation != got.TotalRelation || !sameScore(old.MaxScore, got.MaxScore) {
							t.Fatalf("%s: total %d %v max %v, want %d %v %v", what, got.Total, got.TotalRelation,
								got.MaxScore, old.Total, old.TotalRelation, old.MaxScore)
						}
						if oldRec.nils != 1 || gotRec.nils != 1 {
							t.Fatalf("%s: told of the end %d and %d times", what, oldRec.nils, gotRec.nils)
						}
						if len(gotRec.hits) != len(oldRec.hits) || uint64(len(gotRec.hits)) != got.Total {
							t.Fatalf("%s: %d hits of %d, want %d", what, len(gotRec.hits), got.Total, len(oldRec.hits))
						}
						for i, g := range gotRec.hits {
							o := oldRec.hits[i]
							if !sameScore(o.score, g.score) {
								t.Fatalf("%s: hit %d scores %v, want %v", what, i, g.score, o.score)
							}
							o.score, g.score = 0, 0
							if !reflect.DeepEqual(o, g) {
								t.Fatalf("%s: hit %d is %+v, want %+v", what, i, g, o)
							}
						}
						if qname == "term" && pg.size == 0 && len(gotRec.hits) == 0 {
							t.Fatalf("%s: no hits", what)
						}
					}
				}
			}
		}
	}
}

// An error of the handler ends the search and is its error, and a handler that
// doesn't ask for ids is not given any.
func TestPerSegmentStreamHandler(t *testing.T) {
	idx, cleanup := perSegmentTestIndex(t, index.DefaultScoringModel, nil)
	defer cleanup()
	req := func() *SearchRequest { return NewSearchRequestOptions(termQueryOn("body", "common"), 0, 0, false) }

	rec := &streamRecorder{failAt: 3}
	if _, err := idx.SearchInContext(rec.context(), req()); !errors.Is(err, errStreamHandler) {
		t.Fatalf("got error %v", err)
	}
	if len(rec.hits) != 3 || rec.nils != 0 {
		t.Fatalf("%d hits and %d ends after the error", len(rec.hits), rec.nils)
	}

	rec = &streamRecorder{noID: true}
	if _, err := idx.SearchInContext(rec.context(), req()); err != nil {
		t.Fatal(err)
	}
	if len(rec.hits) == 0 || rec.hits[1].id != "" {
		t.Fatalf("%d hits, with ids that weren't asked for", len(rec.hits))
	}

	rec = &streamRecorder{}
	ctx, cancel := context.WithCancel(rec.context())
	cancel()
	if _, err := idx.SearchInContext(ctx, req()); !errors.Is(err, context.Canceled) {
		t.Fatalf("got error %v for a canceled search", err)
	}
}

// What the stream of the per segment path doesn't give is left to the regular one.
func TestPerSegmentStreamStaysOutOfUnsupportedRequests(t *testing.T) {
	idx, cleanup := perSegmentTestIndex(t, index.DefaultScoringModel, nil)
	defer cleanup()
	for name, change := range map[string]func(r *SearchRequest){
		"facets":        func(r *SearchRequest) { r.AddFacet("f", NewFacetRequest("body", 3)) },
		"explain":       func(r *SearchRequest) { r.Explain = true },
		"locations":     func(r *SearchRequest) { r.IncludeLocations = true },
		"sort by id":    func(r *SearchRequest) { r.SortBy([]string{"_id"}) },
		"sort by both":  func(r *SearchRequest) { r.SortBy([]string{"-_score", "_id"}) },
		"search after":  func(r *SearchRequest) { r.SearchAfter = []string{"0.1"} },
		"search before": func(r *SearchRequest) { r.SearchBefore = []string{"0.1"} },
	} {
		req := NewSearchRequestOptions(termQueryOn("body", "common"), 10, 0, false)
		change(req)
		rec := &streamRecorder{}
		before := perSegmentSearches.Load()
		if _, err := idx.SearchInContext(rec.context(), req); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if perSegmentSearches.Load() != before {
			t.Errorf("%s: went through the per segment path", name)
		}
		if len(rec.hits) == 0 {
			t.Errorf("%s: no hits", name)
		}
	}
}
