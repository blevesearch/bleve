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
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/query"
	index "github.com/blevesearch/bleve_index_api"
)

// compareExplanations checks that an explanation has the structure of the one
// the regular path builds for the same doc: the same messages, in the same tree.
// Values are compared within float32 precision: the per segment path scores in
// float32.
// explanationMessage is the message of an explanation without the term in the
// saturation of bm25, which the regular path leaves empty (its reader doesn't tell
// the term of a posting) and the per segment path fills in.
func explanationMessage(m string) string {
	if strings.HasPrefix(m, "saturation(term:") {
		if i := strings.Index(m, "), k1="); i > 0 {
			return "saturation(term:" + m[i:]
		}
	}
	return m
}

// compareExplanationsOrdered checks that an explanation is the regular path's,
// with the children of a node matched by their messages instead of by their
// places if ordered is false. A
// disjunction of more than DisjunctionHeapTakeover clauses is a heap in the
// regular path, which lists the clauses that match in an order of its own.
func compareExplanationsOrdered(t *testing.T, what, path string, got, want *search.Explanation, ordered bool) {
	t.Helper()
	if got == nil || want == nil {
		t.Fatalf("%s: %s: explanation %v, want %v", what, path, got, want)
	}
	if explanationMessage(got.Message) != explanationMessage(want.Message) {
		t.Fatalf("%s: %s: message %q, want %q", what, path, got.Message, want.Message)
	}
	if got.PartialMatch != want.PartialMatch {
		t.Fatalf("%s: %s: partial match %v, want %v", what, path, got.PartialMatch, want.PartialMatch)
	}
	if diff := math.Abs(got.Value - want.Value); diff > 1e-5*math.Max(1, math.Abs(want.Value)) {
		t.Fatalf("%s: %s: %q is %v, want %v", what, path, got.Message, got.Value, want.Value)
	}
	if len(got.Children) != len(want.Children) {
		t.Fatalf("%s: %s: %d children, want %d\n got: %v\nwant: %v", what, path,
			len(got.Children), len(want.Children), got, want)
	}
	if ordered {
		for i := range got.Children {
			compareExplanationsOrdered(t, what, fmt.Sprintf("%s/%d", path, i), got.Children[i], want.Children[i], true)
		}
		return
	}
	used := make([]bool, len(want.Children))
	for i, g := range got.Children {
		found := false
		for j, w := range want.Children {
			// the ids in the messages are the same for both, so the messages tell the clauses
			if !used[j] && explanationMessage(g.Message) == explanationMessage(w.Message) {
				used[j], found = true, true
				compareExplanationsOrdered(t, what, fmt.Sprintf("%s/%d", path, i), g, w, false)
				break
			}
		}
		if !found {
			t.Fatalf("%s: %s: child %q has no counterpart", what, path, g.Message)
		}
	}
}

// Explaining is for the hits returned: a search that doesn't ask for it builds no
// explanation, and one that does has them for the hits of the page and no others.
func TestPerSegmentExplainIsForTheHitsReturned(t *testing.T) {
	idx, cleanup := skipTestIndex(t, index.BM25Scoring, false)
	defer cleanup()
	q := func() query.Query { return termQueryOn("body", "hot") }

	res, err := idx.Search(NewSearchRequestOptions(q(), 10, 0, false))
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range res.Hits {
		if h.Expl != nil {
			t.Fatalf("hit %s has an explanation that wasn't asked for", h.ID)
		}
	}

	res, err = idx.Search(NewSearchRequestOptions(q(), 5, 3, true))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) != 5 {
		t.Fatalf("%d hits, want 5", len(res.Hits))
	}
	for _, h := range res.Hits {
		if h.Expl == nil || !strings.Contains(h.Expl.Message, "hot") {
			t.Fatalf("hit %s: explanation %v", h.ID, h.Expl)
		}
	}
}

// A search that was asked not to compute scores has none to explain: with
// Explain on it is still served by the per segment path, and its hits come without
// explanations, with the hits the regular path gives.
func TestPerSegmentExplainWithoutScoresExplainsNothing(t *testing.T) {
	idx, cleanup := perSegmentTestIndex(t, index.DefaultScoringModel, nil)
	defer cleanup()
	for _, sorted := range []bool{false, true} {
		mkReq := func() *SearchRequest {
			q := termQueryOn("body", "even")
			r := NewSearchRequestOptions(q, 10, 2, true)
			r.Score = ScoreNone
			if sorted {
				r.SortBy([]string{"_id"})
			}
			return r
		}
		what := fmt.Sprintf("explain without scores, sorted=%v", sorted)
		old, got := runBothPaths(t, idx, mkReq, what)
		if len(got.Hits) == 0 {
			t.Fatalf("%s: no hits", what)
		}
		if sorted {
			compareSortedResults(t, what, old, got)
		} else {
			// (the regular path stops after the hits it needs when scores are off, and
			// so has a lower total than this path, which counts them all)
			if len(old.Hits) != len(got.Hits) {
				t.Fatalf("%s: %d hits, want %d", what, len(got.Hits), len(old.Hits))
			}
			for i := range old.Hits {
				if old.Hits[i].ID != got.Hits[i].ID {
					t.Fatalf("%s: hit %d is %s, want %s", what, i, got.Hits[i].ID, old.Hits[i].ID)
				}
			}
		}
		for i, h := range got.Hits {
			if h.Expl != nil {
				t.Fatalf("%s: hit %d has an explanation of scores it doesn't have: %v", what, i, h.Expl)
			}
		}
	}
}
