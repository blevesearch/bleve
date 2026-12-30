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
	"encoding/json"
	"strings"
	"testing"

	"github.com/blevesearch/bleve/v2/index/scorch"
	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/query"
	index "github.com/blevesearch/bleve_index_api"
)

var mltTestDocs = map[string]string{
	"hotel_10025": "Quiet boutique hotel on the harbourfront with sea-view rooms and a heated rooftop pool.",
	"hotel_10063": "Boutique inn near the marina; harbourfront walks, rooftop terrace and heated pool.",
	"hotel_10098": "Modern hotel with a heated indoor pool near the city gardens.",
	"hotel_10142": "Budget lodge beside the airport terminal with 24-hour shuttle and parking.",
}

type mltIndexFactory func(t *testing.T, ids ...string) Index

// the tests run against both index types: upsidedown keeps the document ID
// as its internal ID, scorch (what cbft uses) numbers documents
var mltIndexFactories = map[string]mltIndexFactory{
	"upsidedown": func(t *testing.T, ids ...string) Index {
		t.Helper()
		idx, err := NewMemOnly(NewIndexMapping())
		if err != nil {
			t.Fatal(err)
		}
		return mltIndexDocs(t, idx, ids...)
	},
	"scorch": func(t *testing.T, ids ...string) Index {
		t.Helper()
		idx, err := NewUsing(t.TempDir(), NewIndexMapping(), scorch.Name, scorch.Name, nil)
		if err != nil {
			t.Fatal(err)
		}
		return mltIndexDocs(t, idx, ids...)
	},
}

func mltIndexDocs(t *testing.T, idx Index, ids ...string) Index {
	t.Helper()
	for _, id := range ids {
		if err := idx.Index(id, map[string]interface{}{"description": mltTestDocs[id]}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = idx.Close() })
	return idx
}

func forEachMLTIndexType(t *testing.T, test func(t *testing.T, newIndex mltIndexFactory)) {
	for name, factory := range mltIndexFactories {
		t.Run(name, func(t *testing.T) {
			test(t, factory)
		})
	}
}

// forIndexAndAlias runs the test, for both index types, on one index
// holding the four hotels and on an alias of two indexes holding two each.
func forIndexAndAlias(t *testing.T, test func(t *testing.T, idx Index)) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		t.Run("index", func(t *testing.T) {
			test(t, newIndex(t, "hotel_10025", "hotel_10063", "hotel_10098", "hotel_10142"))
		})
		t.Run("alias", func(t *testing.T) {
			test(t, newHotelsAlias(t, newIndex))
		})
	})
}

// newHotelsAlias returns an alias of two indexes; the source document of
// most tests, hotel_10025, and its closest match are in different members.
func newHotelsAlias(t *testing.T, newIndex mltIndexFactory) Index {
	return NewIndexAlias(newIndex(t, "hotel_10025", "hotel_10142"), newIndex(t, "hotel_10063", "hotel_10098"))
}

// likeHotel is the query most tests run: the hotels like hotel_10025, which
// are hotel_10063 (five shared terms) and hotel_10098 (three).
func likeHotel() *query.MoreLikeThisQuery {
	return query.NewMoreLikeThisQuery([]string{"description"}, []string{"hotel_10025"})
}

// rewrittenDisjunction returns the disjunction of terms a like_ids node
// was rewritten into.
func rewrittenDisjunction(t *testing.T, rewritten query.Query) *query.DisjunctionQuery {
	t.Helper()
	bq, ok := rewritten.(*query.BooleanQuery)
	if !ok {
		t.Fatalf("expected a boolean query, got %T", rewritten)
	}
	must, ok := bq.Must.(*query.ConjunctionQuery)
	if !ok || len(must.Conjuncts) != 1 {
		t.Fatalf("expected a must conjunction with one clause, got %#v", bq.Must)
	}
	disj, ok := must.Conjuncts[0].(*query.DisjunctionQuery)
	if !ok {
		t.Fatalf("expected a disjunction, got %T", must.Conjuncts[0])
	}
	return disj
}

func mltHitIDs(sr *SearchResult) []string {
	rv := make([]string, 0, len(sr.Hits))
	for _, hit := range sr.Hits {
		rv = append(rv, hit.ID)
	}
	return rv
}

func assertHitIDs(t *testing.T, sr *SearchResult, want ...string) {
	t.Helper()
	got := mltHitIDs(sr)
	if len(got) != len(want) {
		t.Fatalf("expected hits %v, got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expected hits %v, got %v", want, got)
		}
	}
}

func assertHitSet(t *testing.T, sr *SearchResult, want ...string) {
	t.Helper()
	got := mltHitIDs(sr)
	if len(got) != len(want) {
		t.Fatalf("expected hits %v in any order, got %v", want, got)
	}
	seen := make(map[string]bool, len(got))
	for _, id := range got {
		seen[id] = true
	}
	for _, id := range want {
		if !seen[id] {
			t.Fatalf("expected hits %v in any order, got %v", want, got)
		}
	}
}

func TestMoreLikeThis(t *testing.T) {
	forIndexAndAlias(t, func(t *testing.T, idx Index) {
		q := likeHotel()
		req := NewSearchRequest(q)
		req.Explain = true
		sr, err := idx.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		// 10063 shares boutique, harbourfront, rooftop, heated and pool;
		// 10098 shares hotel, heated and pool; 10142 shares nothing;
		// the source document itself is excluded
		assertHitIDs(t, sr, "hotel_10063", "hotel_10098")
		if sr.Status.Failed != 0 || sr.Status.Successful != sr.Status.Total {
			t.Errorf("unexpected status %+v", sr.Status)
		}
		for _, hit := range sr.Hits {
			if hit.Expl == nil {
				t.Errorf("expected an explanation for hit %s", hit.ID)
			}
		}
		// the rewrite is internal: the caller's request and its echo still
		// carry the more_like_this node
		if req.Query != q {
			t.Error("expected the caller's query to be left in the request")
		}
		if _, ok := sr.Request.Query.(*query.MoreLikeThisQuery); !ok {
			t.Errorf("expected the echoed request to carry the more_like_this query, got %T", sr.Request.Query)
		}
		// with explain the query that ran is returned too, with notes
		if sr.RewrittenQuery == nil {
			t.Fatal("expected the rewritten query with explain")
		}
		disj := rewrittenDisjunction(t, sr.RewrittenQuery.Query)
		if disj.Notes == nil || disj.Disjuncts[0].(*query.TermQuery).Notes == nil {
			t.Error("expected notes on the rewritten query")
		}

		// a run without explain returns neither the query nor the request
		sr, err = idx.Search(NewSearchRequest(likeHotel()))
		if err != nil {
			t.Fatal(err)
		}
		if sr.RewrittenQuery != nil || sr.Request != nil || len(sr.Hits) != 2 {
			t.Errorf("expected only the hits from a normal run, got %+v", sr)
		}
	})
}

func TestMoreLikeThisLikeText(t *testing.T) {
	forIndexAndAlias(t, func(t *testing.T, idx Index) {
		q := query.NewMoreLikeThisQuery([]string{"description"}, nil)
		q.LikeText = "boutique harbourfront rooftop pool"
		sr, err := idx.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		// nothing is excluded with like_text; 10025 and 10063 share every
		// term, 10098 only pool, 10142 none
		got := mltHitIDs(sr)
		if len(got) != 3 || got[2] != "hotel_10098" {
			t.Fatalf("expected 10025 and 10063 ahead of 10098, got %v", got)
		}
	})
}

func TestMoreLikeThisMin(t *testing.T) {
	forIndexAndAlias(t, func(t *testing.T, idx Index) {
		q := likeHotel()
		q.SetMin(4) // 10098 shares only three terms
		sr, err := idx.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, sr, "hotel_10063")

		// hotel_10025 analyzes to ten terms; 50% of them is five, which
		// 10063 shares and 10098 does not
		q = likeHotel()
		q.SetMinPercent(50)
		sr, err = idx.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, sr, "hotel_10063")
	})
}

func TestMoreLikeThisUnknownDoc(t *testing.T) {
	forIndexAndAlias(t, func(t *testing.T, idx Index) {
		sr, err := idx.Search(NewSearchRequest(
			query.NewMoreLikeThisQuery([]string{"description"}, []string{"does_not_exist"})))
		if err != nil {
			t.Fatal(err)
		}
		if sr.Total != 0 {
			t.Errorf("expected no hits for an unknown document, got %v", mltHitIDs(sr))
		}
	})
}

func TestMoreLikeThisCollectStats(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		idx := newIndex(t, "hotel_10025", "hotel_10063", "hotel_10098", "hotel_10142")
		if err := idx.Index("rep", map[string]interface{}{"description": "pool pool pool"}); err != nil {
			t.Fatal(err)
		}
		advanced, err := idx.Advanced()
		if err != nil {
			t.Fatal(err)
		}
		reader, err := advanced.Reader()
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()

		q := query.NewMoreLikeThisQuery([]string{"description"}, []string{"rep", "missing"})
		stats, err := q.CollectStats(context.Background(), reader, idx.Mapping())
		if err != nil {
			t.Fatal(err)
		}
		// only the document this reader holds is reported
		if len(stats.SourceDocs) != 1 || stats.SourceDocs[0].ID != "rep" || len(stats.SourceDocs[0].Terms) != 1 {
			t.Fatalf("unexpected stats %+v", stats)
		}
		// tf comes from the posting entry of the source document, df from
		// the term dictionary: pool occurs three times in rep and in four
		// documents, out of five in the index
		if st := stats.SourceDocs[0].Terms[0]; st.Field != "description" || st.Term != "pool" ||
			st.TF != 3 || st.DF != 4 || st.DocCount != 5 {
			t.Errorf("unexpected term stat %+v", st)
		}

		// a document this reader does not hold contributes nothing
		q = query.NewMoreLikeThisQuery([]string{"description"}, []string{"missing"})
		stats, err = q.CollectStats(context.Background(), reader, idx.Mapping())
		if err != nil {
			t.Fatal(err)
		}
		if len(stats.SourceDocs) != 0 || len(stats.Terms) != 0 {
			t.Errorf("expected empty stats for a missing document, got %+v", stats)
		}

		// like_text analyzes the text with the field's analyzer and looks
		// the document frequencies up
		q = query.NewMoreLikeThisQuery([]string{"description"}, nil)
		q.LikeText = "Pool pool unknownword"
		stats, err = q.CollectStats(context.Background(), reader, idx.Mapping())
		if err != nil {
			t.Fatal(err)
		}
		if len(stats.SourceDocs) != 0 || len(stats.Terms) != 2 {
			t.Fatalf("unexpected like_text stats %+v", stats)
		}
		for _, st := range stats.Terms {
			switch {
			case st.Term == "pool" && st.TF == 2 && st.DF == 4 && st.DocCount == 5:
			case st.Term == "unknownword" && st.TF == 1 && st.DF == 0:
			default:
				t.Errorf("unexpected like_text term stat %+v", st)
			}
		}

		// two source documents sharing a term: each gets its own tf for
		// it, read from one posting list, and the same df
		q = query.NewMoreLikeThisQuery([]string{"description"}, []string{"rep", "hotel_10098"})
		stats, err = q.CollectStats(context.Background(), reader, idx.Mapping())
		if err != nil {
			t.Fatal(err)
		}
		if len(stats.SourceDocs) != 2 {
			t.Fatalf("expected both source documents, got %+v", stats)
		}
		poolTF := make(map[string]uint64)
		for _, doc := range stats.SourceDocs {
			for _, st := range doc.Terms {
				if st.Term == "pool" {
					poolTF[doc.ID] = st.TF
					if st.DF != 4 || st.DocCount != 5 {
						t.Errorf("%s: unexpected df or document count %+v", doc.ID, st)
					}
				}
			}
		}
		if poolTF["rep"] != 3 || poolTF["hotel_10098"] != 1 {
			t.Errorf("expected the tf of pool per document, got %v", poolTF)
		}

		// a term below min_term_freq is reported without its df, which
		// the rewrite would not use
		q = query.NewMoreLikeThisQuery([]string{"description"}, nil)
		q.LikeText = "pool pool hotel"
		q.MinTermFreq = 2
		stats, err = q.CollectStats(context.Background(), reader, idx.Mapping())
		if err != nil {
			t.Fatal(err)
		}
		for _, st := range stats.Terms {
			if (st.Term == "pool") != (st.DF > 0) {
				t.Errorf("expected a df for pool only, got %+v", st)
			}
		}
	})
}

func TestMoreLikeThisFieldWithoutDocValues(t *testing.T) {
	// a field without doc values is not refused: the index recovers the
	// terms of the source document on the fly, at a cost
	withoutDocValues := NewIndexMapping()
	fm := mapping.NewTextFieldMapping()
	fm.DocValues = false
	withoutDocValues.DefaultMapping.AddFieldMappingsAt("description", fm)
	dynamicWithoutDocValues := NewIndexMapping()
	dynamicWithoutDocValues.DocValuesDynamic = false

	for name, im := range map[string]mapping.IndexMapping{
		"mapped field":  withoutDocValues,
		"dynamic field": dynamicWithoutDocValues,
	} {
		memOnly, err := NewMemOnly(im)
		if err != nil {
			t.Fatal(err)
		}
		onDisk, err := NewUsing(t.TempDir(), im, scorch.Name, scorch.Name, nil)
		if err != nil {
			t.Fatal(err)
		}
		for indexType, idx := range map[string]Index{"upsidedown": memOnly, "scorch": onDisk} {
			mltIndexDocs(t, idx, "hotel_10025", "hotel_10063", "hotel_10098", "hotel_10142")
			sr, err := idx.Search(NewSearchRequest(
				likeHotel()))
			if err != nil {
				t.Fatalf("%s, %s: %v", name, indexType, err)
			}
			assertHitIDs(t, sr, "hotel_10063", "hotel_10098")
		}
	}

	// neither is a field of another type: the query finds nothing useful
	// there, as any other query on an incompatible field
	im := NewIndexMapping()
	im.DefaultMapping.AddFieldMappingsAt("stars", mapping.NewNumericFieldMapping())
	idx, err := NewMemOnly(im)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idx.Close() })
	if err := idx.Index("h", map[string]interface{}{"stars": 3}); err != nil {
		t.Fatal(err)
	}
	if _, err = idx.Search(NewSearchRequest(
		query.NewMoreLikeThisQuery([]string{"stars"}, []string{"h"}))); err != nil {
		t.Errorf("expected no error on a numeric field, got %v", err)
	}
}

func TestMoreLikeThisMultiField(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		idx := newIndex(t)
		docs := map[string]map[string]interface{}{
			"src":   {"title": "harbour lights", "description": "quiet harbourfront rooms"},
			"both":  {"title": "harbour view", "description": "harbourfront terrace"},
			"title": {"title": "city lights", "description": "airport shuttle"},
			"none":  {"title": "budget lodge", "description": "parking"},
		}
		for id, doc := range docs {
			if err := idx.Index(id, doc); err != nil {
				t.Fatal(err)
			}
		}
		q := query.NewMoreLikeThisQuery([]string{"title", "description"}, []string{"src"})
		sr, err := idx.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		// "both" shares harbour and harbourfront across the two fields,
		// "title" only lights in the title; terms from either field count
		assertHitIDs(t, sr, "both", "title")
	})
}

func TestMoreLikeThisAliasNested(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		// the same through an alias of aliases, as a cbft coordinator
		// sees remote nodes
		i1 := newIndex(t, "hotel_10025")
		i2 := newIndex(t, "hotel_10063")
		i3 := newIndex(t, "hotel_10098", "hotel_10142")
		inner := NewIndexAlias(i2, i3)
		root := NewIndexAlias(i1, inner)

		sr, err := root.Search(NewSearchRequest(
			likeHotel()))
		if err != nil {
			t.Fatal(err)
		}
		// each member scores with its own statistics, so with
		// one-document members the order between 10063 and 10098 is not
		// meaningful; both must be found and the source document must not
		assertHitSet(t, sr, "hotel_10063", "hotel_10098")
	})
}

func TestMoreLikeThisAliasInConjunction(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		// a more_like_this node inside a larger query is substituted in
		// place
		alias := newHotelsAlias(t, newIndex)

		city := query.NewTermQuery("city")
		city.SetField("description")
		cq := query.NewConjunctionQuery([]query.Query{
			likeHotel(),
			city,
		})
		sr, err := alias.Search(NewSearchRequest(cq))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, sr, "hotel_10098")
	})
}

func TestMoreLikeThisAliasSourceInNestedAlias(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		// the source document sits two levels down: the inner alias merges
		// its members' contributions and the root merges that again
		i1 := newIndex(t, "hotel_10142")
		i2 := newIndex(t, "hotel_10025")
		i3 := newIndex(t, "hotel_10063", "hotel_10098")
		inner := NewIndexAlias(i2, i3)
		root := NewIndexAlias(i1, inner)

		q := likeHotel()
		q.SetMin(4)
		sr, err := root.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		// 10098 shares only three terms and min is 4
		assertHitIDs(t, sr, "hotel_10063")

		q = query.NewMoreLikeThisQuery([]string{"description"}, nil)
		q.LikeText = "boutique harbourfront rooftop pool"
		sr, err = root.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		assertHitSet(t, sr, "hotel_10025", "hotel_10063", "hotel_10098")
	})
}

func TestMoreLikeThisAliasDuplicateSourceDoc(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		// the same source document held by two members is counted once,
		// so its term frequencies are not doubled
		i1 := newIndex(t, "hotel_10025", "hotel_10063")
		i2 := newIndex(t, "hotel_10025", "hotel_10098")
		alias := NewIndexAlias(i1, i2)

		q := likeHotel()
		q.MinTermFreq = 2 // every term occurs once in the document
		sr, err := alias.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		if sr.Total != 0 {
			t.Errorf("expected no hits with min_term_freq 2, got %v", mltHitIDs(sr))
		}
		q.MinTermFreq = 1
		sr, err = alias.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, sr, "hotel_10063", "hotel_10098")
	})
}

func TestMoreLikeThisAliasScoreFusionKeepsBoost(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		alias := newHotelsAlias(t, newIndex)

		q := likeHotel()
		q.SetBoost(2)
		req := NewSearchRequest(q)
		req.Score = ScoreRRF
		sr, err := alias.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		assertHitSet(t, sr, "hotel_10063", "hotel_10098")
		// the rescorer lifts and restores the top-level boost on the
		// caller's query, which must not be the rewritten one
		if q.Boost() != 2 {
			t.Errorf("expected the caller's boost to survive, got %v", q.Boost())
		}
		if req.Query != q {
			t.Error("expected the caller's query to be left in the request")
		}
	})
}

func TestMoreLikeThisAliasGlobalBM25(t *testing.T) {
	newBM25Index := func(t *testing.T, ids ...string) Index {
		t.Helper()
		im := NewIndexMapping()
		im.ScoringModel = index.BM25Scoring
		idx, err := NewUsing(t.TempDir(), im, scorch.Name, scorch.Name, nil)
		if err != nil {
			t.Fatal(err)
		}
		return mltIndexDocs(t, idx, ids...)
	}
	i1 := newBM25Index(t, "hotel_10025", "hotel_10142")
	i2 := newBM25Index(t, "hotel_10063", "hotel_10098")
	alias := NewIndexAlias(i1, i2)
	if err := alias.SetIndexMapping(i1.Mapping()); err != nil {
		t.Fatal(err)
	}

	// global scoring adds the bm25 preSearch next to the mlt one; the
	// field cardinality gathered must cover the compared field or the
	// term searchers fail in the second phase
	ctx := context.WithValue(context.Background(), search.SearchTypeKey, search.GlobalScoring)
	q := likeHotel()
	sr, err := alias.SearchInContext(ctx, NewSearchRequest(q))
	if err != nil {
		t.Fatal(err)
	}
	assertHitIDs(t, sr, "hotel_10063", "hotel_10098")
}

func TestMoreLikeThisAliasInBooleanFilter(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		alias := newHotelsAlias(t, newIndex)

		// the similar documents narrowed by a filter clause
		bq := NewBooleanQuery()
		bq.AddMust(query.NewMatchAllQuery())
		bq.AddFilter(likeHotel())
		sr, err := alias.Search(NewSearchRequest(bq))
		if err != nil {
			t.Fatal(err)
		}
		assertHitSet(t, sr, "hotel_10063", "hotel_10098")
	})
}

func TestMoreLikeThisValidation(t *testing.T) {
	// an invalid node is refused when the request is validated, also
	// inside a compound query
	noFields := &query.MoreLikeThisQuery{LikeIDs: []string{"hotel_10025"}, MaxQueryTerms: 5}
	if err := NewSearchRequest(noFields).Validate(); err == nil {
		t.Error("expected a validation error for a node without fields")
	}
	if err := NewSearchRequest(query.NewConjunctionQuery([]query.Query{noFields})).Validate(); err == nil {
		t.Error("expected a validation error for a nested node without fields")
	}

	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		i1 := newIndex(t, "hotel_10025")
		i2 := newIndex(t, "hotel_10063")
		alias := NewIndexAlias(i1, i2)

		// a request that was not validated still runs: it finds nothing
		for name, idx := range map[string]Index{"alias": alias, "index": i1} {
			sr, err := idx.Search(NewSearchRequest(noFields))
			if err != nil || sr.Total != 0 {
				t.Errorf("%s: expected no hits and no error for a node without fields, got %v %v", name, sr, err)
			}
		}

		// and the thresholds left at zero by a struct literal mean no
		// threshold, or the default number of terms
		bare := &query.MoreLikeThisQuery{Fields: []string{"description"}, LikeIDs: []string{"hotel_10025"}}
		sr, err := alias.Search(NewSearchRequest(bare))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, sr, "hotel_10063")
	})
}

func TestMoreLikeThisAliasSearchBefore(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		alias := newHotelsAlias(t, newIndex)

		// the similar documents are 10063 and 10098; the page before
		// 10098 by ID holds 10063, also through the rewritten request
		// the members search
		req := NewSearchRequest(likeHotel())
		req.SortBy([]string{"_id"})
		req.SetSearchBefore([]string{"hotel_10098"})
		sr, err := alias.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, sr, "hotel_10063")

		req = NewSearchRequest(likeHotel())
		req.SortBy([]string{"_id"})
		req.SetSearchAfter([]string{"hotel_10063"})
		sr, err = alias.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, sr, "hotel_10098")
	})
}

// valueQuery is a query type that is not a pointer, as an embedder may
// define: comparing two interface values holding it would panic
type valueQuery struct {
	ids []string
}

func (q valueQuery) Searcher(ctx context.Context, i index.IndexReader, m mapping.IndexMapping,
	options search.SearcherOptions) (search.Searcher, error) {
	return query.NewMatchAllQuery().Searcher(ctx, i, m, options)
}

func TestIndexAliasValueTypeQuery(t *testing.T) {
	i1 := mltIndexFactories["upsidedown"](t, "hotel_10025")
	i2 := mltIndexFactories["upsidedown"](t, "hotel_10063")
	alias := NewIndexAlias(i1, i2)

	sr, err := alias.Search(NewSearchRequest(valueQuery{ids: []string{"x"}}))
	if err != nil {
		t.Fatal(err)
	}
	assertHitSet(t, sr, "hotel_10025", "hotel_10063")
}

func TestMoreLikeThisAliasTwoNodes(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		alias := newHotelsAlias(t, newIndex)

		// documents like 10025 or like 10098: each node is resolved from
		// its own source document and excludes only that one
		dq := query.NewDisjunctionQuery([]query.Query{
			likeHotel(),
			query.NewMoreLikeThisQuery([]string{"description"}, []string{"hotel_10098"}),
		})
		sr, err := alias.Search(NewSearchRequest(dq))
		if err != nil {
			t.Fatal(err)
		}
		// 10025 comes back through the second node (hotel, heated, pool)
		// and 10098 through the first; 10142 shares nothing with either
		assertHitSet(t, sr, "hotel_10063", "hotel_10098", "hotel_10025")
	})
}

func TestMoreLikeThisLikeTextWithoutDocValues(t *testing.T) {
	// the terms of a like_text come from analyzing it, so the field does
	// not need doc values
	im := NewIndexMapping()
	fm := mapping.NewTextFieldMapping()
	fm.DocValues = false
	im.DefaultMapping.AddFieldMappingsAt("description", fm)
	idx, err := NewMemOnly(im)
	if err != nil {
		t.Fatal(err)
	}
	mltIndexDocs(t, idx, "hotel_10025", "hotel_10063", "hotel_10142")
	q := query.NewMoreLikeThisQuery([]string{"description"}, nil)
	q.LikeText = "boutique harbourfront rooftop pool"
	sr, err := idx.Search(NewSearchRequest(q))
	if err != nil {
		t.Fatal(err)
	}
	assertHitSet(t, sr, "hotel_10025", "hotel_10063")
}

func TestPreSearchResultsJSONRoundTrip(t *testing.T) {
	// a preSearch result travels between nodes as JSON; the more_like_this
	// stats come back typed, an entry under an unknown key is dropped
	// rather than failing the decode
	stats := map[string]*search.MLTStats{"0": {
		SourceDocs: []*search.MLTSourceDoc{{ID: "a", Terms: []*search.MLTTermStat{
			{Field: "f", Term: "pool", TF: 3, DF: 4, DocCount: 10},
		}}},
	}}
	sr := &SearchResult{
		Status:           &SearchStatus{Total: 1, Successful: 1},
		PreSearchResults: PreSearchResults{search.MLTPreSearchDataKey: stats},
	}
	data, err := json.Marshal(sr)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"pre_search_results":{"`+search.MLTPreSearchDataKey+`":{"0":`) {
		t.Errorf("unexpected JSON %s", data)
	}
	var back SearchResult
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	got := mltStatsOf(&back)
	if got == nil || got["0"] == nil || len(got["0"].SourceDocs) != 1 || got["0"].SourceDocs[0].Terms[0].TF != 3 {
		t.Errorf("expected the stats decoded with their type, got %+v", back.PreSearchResults)
	}

	withUnknown := strings.Replace(string(data), `"pre_search_results":{`, `"pre_search_results":{"_future_feature_key":{"x":1},`, 1)
	var tolerant SearchResult
	if err := json.Unmarshal([]byte(withUnknown), &tolerant); err != nil {
		t.Fatalf("expected an unknown entry to be ignored, got %v", err)
	}
	if _, present := tolerant.PreSearchResults["_future_feature_key"]; present || mltStatsOf(&tolerant) == nil {
		t.Errorf("expected the unknown entry dropped and the known one kept, got %+v", tolerant.PreSearchResults)
	}

	// a result without preSearch payloads carries no key at all
	plain, err := json.Marshal(&SearchResult{Status: &SearchStatus{}, Hits: search.DocumentMatchCollection{}})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plain), "pre_search_results") {
		t.Errorf("expected no pre_search_results key on a plain result, got %s", plain)
	}
}

func TestMoreLikeThisRequestJSONRoundTrip(t *testing.T) {
	// the node nested in a boolean query, plus the second-phase marker, as
	// a request travels between nodes of a cluster
	var req SearchRequest
	err := json.Unmarshal([]byte(`{
		"query": {"must": {"conjuncts": [
			{"more_like_this": {"fields": ["description"], "like_ids": ["hotel_10025"], "min": 1}},
			{"term": "pool", "field": "description"}
		]}},
		"pre_search_data": {"_mlt_pre_search_data_key": true},
		"size": 5
	}`), &req)
	if err != nil {
		t.Fatal(err)
	}
	nodes := query.ExtractMoreLikeThisQueries(req.Query)
	if len(nodes) != 1 || nodes[0].LikeIDs[0] != "hotel_10025" || nodes[0].Min != "1" ||
		nodes[0].MaxQueryTerms != query.DefaultMoreLikeThisMaxQueryTerms {
		t.Fatalf("unexpected parsed node %+v", nodes)
	}
	if done, ok := req.PreSearchData[search.MLTPreSearchDataKey].(bool); !ok || !done {
		t.Errorf("expected the second-phase marker to be parsed, got %+v", req.PreSearchData)
	}
	data, err := json.Marshal(&req)
	if err != nil {
		t.Fatal(err)
	}
	var back SearchRequest
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if n := query.ExtractMoreLikeThisQueries(back.Query); len(n) != 1 || n[0].LikeIDs[0] != "hotel_10025" {
		t.Errorf("round trip lost the node: %s", data)
	}
	if done, ok := back.PreSearchData[search.MLTPreSearchDataKey].(bool); !ok || !done {
		t.Errorf("round trip lost the second-phase marker: %s", data)
	}

	// the alias sets the marker for every member once it has rewritten the
	// query, so that a member reached over the wire, where an empty
	// pre_search_data is dropped, still sees the second phase of a search
	i1 := mltIndexFactories["upsidedown"](t, "hotel_10025")
	i2 := mltIndexFactories["upsidedown"](t, "hotel_10063")
	members := []Index{i1, i2}
	preSearchData, err := constructPreSearchData(&req, &preSearchFlags{mlt: true}, &SearchResult{}, members)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		child, err := json.Marshal(createChildSearchRequest(&req, preSearchData[member.Name()]))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(child), `"pre_search_data":{"_mlt_pre_search_data_key":true}`) {
			t.Errorf("expected the marker in the member's request, got %s", child)
		}
	}
}

func TestMoreLikeThisLikeTextByField(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		idx := newIndex(t)
		docs := map[string]map[string]interface{}{
			"login":     {"title": "Login fails after password reset", "description": "the login page returns a 500 error"},
			"export":    {"title": "Export hangs", "description": "the export page returns a 500 error"},
			"unrelated": {"title": "Dark mode", "description": "add a dark theme to settings"},
		}
		for id, doc := range docs {
			if err := idx.Index(id, doc); err != nil {
				t.Fatal(err)
			}
		}
		// a draft ticket with its own title and body: the title text is
		// compared on the title field only, the body on the description
		q := query.NewMoreLikeThisQuery(nil, nil)
		q.LikeTextByField = map[string]string{
			"title":       "Login broken after reset",
			"description": "login page shows a 500",
		}
		q.SetMin(2)
		sr, err := idx.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		// login shares reset (title) and login, page, 500 (description);
		// export shares only page and 500 in the description
		got := mltHitIDs(sr)
		if len(got) != 2 || got[0] != "login" || got[1] != "export" {
			t.Fatalf("expected login ahead of export, got %v", got)
		}

		// the same words as one text compared on both fields rank the
		// same here, but "login" in the title text is then also looked
		// for in the description, which per-field text avoids
		q = query.NewMoreLikeThisQuery([]string{"title", "description"}, nil)
		q.LikeText = "Login broken after reset login page shows a 500"
		sr, err = idx.Search(NewSearchRequest(q))
		if err != nil {
			t.Fatal(err)
		}
		if len(mltHitIDs(sr)) == 0 {
			t.Error("expected hits for the single-text form")
		}
	})
}

func TestMoreLikeThisRewriteOnlySingleIndex(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		idx := newIndex(t, "hotel_10025", "hotel_10063", "hotel_10098", "hotel_10142")

		req := NewSearchRequest(likeHotel())
		req.RewriteOnly = true
		sr, err := idx.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		if len(sr.Hits) != 0 || sr.Total != 0 || sr.Status.Successful != 1 {
			t.Errorf("expected no hits from a rewrite_only request, got %+v", sr)
		}
		if sr.Request != nil {
			t.Error("expected the request echoed only with explain")
		}
		if sr.RewrittenQuery == nil {
			t.Fatal("expected the rewritten query")
		}
		disj := rewrittenDisjunction(t, sr.RewrittenQuery.Query)
		if len(disj.Disjuncts) != 10 || disj.Notes == nil {
			t.Errorf("expected the ten analyzed terms with notes, got %d terms, notes %s", len(disj.Disjuncts), disj.Notes)
		}
		var notes query.MLTTermNotes
		if err := json.Unmarshal(disj.Disjuncts[0].(*query.TermQuery).Notes, &notes); err != nil {
			t.Fatal(err)
		}
		if len(notes.Sources) != 1 || notes.Sources[0] != "hotel_10025" || notes.TF != 1 || notes.N != 4 || notes.DF == 0 {
			t.Errorf("unexpected term notes %+v", notes)
		}

		// the rewritten query runs as a plain query and finds the same
		// documents as the more_like_this query
		back, err := idx.Search(NewSearchRequest(sr.RewrittenQuery.Query))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, back, "hotel_10063", "hotel_10098")

		// and it survives a JSON round trip of the result
		data, err := json.Marshal(sr)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), `"rewritten_query":{"must"`) || !strings.Contains(string(data), `"notes":{"sources":["hotel_10025"]`) {
			t.Errorf("unexpected result JSON %s", data)
		}
		var decoded SearchResult
		if err := json.Unmarshal(data, &decoded); err != nil {
			t.Fatal(err)
		}
		if decoded.RewrittenQuery == nil {
			t.Fatal("expected the rewritten query to decode")
		}
		again, err := idx.Search(NewSearchRequest(decoded.RewrittenQuery.Query))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, again, "hotel_10063", "hotel_10098")

		// reading the source document's terms counts towards the cost
		if strings.Contains(t.Name(), "scorch") && sr.Cost == 0 {
			t.Error("expected the doc value reads of the source document in the cost")
		}

		// a normal run returns neither the query nor notes
		sr, err = idx.Search(NewSearchRequest(likeHotel()))
		if err != nil {
			t.Fatal(err)
		}
		if sr.RewrittenQuery != nil || len(sr.Hits) != 2 {
			t.Errorf("expected hits and no rewritten query from a normal run, got %+v", sr)
		}
	})
}

func TestMoreLikeThisRewriteOnlyAlias(t *testing.T) {
	forEachMLTIndexType(t, func(t *testing.T, newIndex mltIndexFactory) {
		alias := newHotelsAlias(t, newIndex)

		q := likeHotel()
		req := NewSearchRequest(q)
		req.RewriteOnly = true
		sr, err := alias.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		// both members answered the lookup, nothing was searched
		if len(sr.Hits) != 0 || sr.Status.Total != 2 || sr.Status.Successful != 2 {
			t.Errorf("expected an empty result over two members, got %+v", sr)
		}
		if sr.RewrittenQuery == nil {
			t.Fatal("expected the rewritten query")
		}
		if req.Query != q {
			t.Error("expected the caller's query untouched")
		}
		back, err := alias.Search(NewSearchRequest(sr.RewrittenQuery.Query))
		if err != nil {
			t.Fatal(err)
		}
		assertHitIDs(t, back, "hotel_10063", "hotel_10098")

		// a node whose document no member holds rewrites to match_none
		req = NewSearchRequest(query.NewMoreLikeThisQuery([]string{"description"}, []string{"missing"}))
		req.RewriteOnly = true
		sr, err = alias.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := sr.RewrittenQuery.Query.(*query.MatchNoneQuery); !ok {
			t.Errorf("expected match_none for a missing document, got %T", sr.RewrittenQuery.Query)
		}

		// without a more_like_this node the query comes back as sent
		tq := query.NewTermQuery("pool")
		tq.SetField("description")
		req = NewSearchRequest(tq)
		req.RewriteOnly = true
		sr, err = alias.Search(req)
		if err != nil {
			t.Fatal(err)
		}
		if sr.RewrittenQuery == nil || sr.RewrittenQuery.Query != query.Query(tq) || len(sr.Hits) != 0 {
			t.Errorf("expected the query itself back, got %+v", sr)
		}
	})
}

func TestSearchRequestRewriteOnlyAndNotesJSON(t *testing.T) {
	var req SearchRequest
	err := json.Unmarshal([]byte(`{
		"query": {"more_like_this": {"fields": ["description"], "like_ids": ["hotel_10025"]}},
		"rewrite_only": true,
		"notes": {"app": "similar-hotels widget"}
	}`), &req)
	if err != nil {
		t.Fatal(err)
	}
	if !req.RewriteOnly || string(req.Notes) != `{"app": "similar-hotels widget"}` {
		t.Errorf("expected rewrite_only and notes parsed, got %v %s", req.RewriteOnly, req.Notes)
	}
	data, err := json.Marshal(&req)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"rewrite_only":true`) || !strings.Contains(string(data), `"notes":{"app":"similar-hotels widget"}`) {
		t.Errorf("expected both to marshal, got %s", data)
	}
	// a plain request carries neither key
	plain, err := json.Marshal(NewSearchRequest(query.NewMatchAllQuery()))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(plain), "rewrite_only") || strings.Contains(string(plain), "notes") {
		t.Errorf("expected no new keys on a plain request, got %s", plain)
	}
}
