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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/blevesearch/bleve/v2/index/scorch"
	"github.com/blevesearch/bleve/v2/search"
	index "github.com/blevesearch/bleve_index_api"
)

// BM25 scores with the true statistics of the field: the average of the field
// lengths (tokens, not distinct terms) over every document of the index, and
// the number of documents, both counting deleted ones until they are merged
// away, as the document frequencies of the terms do.
func TestBM25FieldStatsAreTheTrueOnes(t *testing.T) {
	dir := createTmpIndexPath(t)
	defer cleanupTmpIndexPath(t, dir)
	im := NewIndexMapping()
	im.ScoringModel = index.BM25Scoring
	idx, err := NewUsing(dir, im, scorch.Name, scorch.Name, map[string]interface{}{
		"scorchMergePlanOptions": map[string]interface{}{"MaxSegmentSize": 2}, // no merging
	})
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	// three segments of docs of 1 to 20 tokens (lengths below 24 are kept exactly),
	// many of them repeated words: a length is its tokens, not its distinct terms
	var tokens, docs uint64
	for bt := 0; bt < 3; bt++ {
		b := idx.NewBatch()
		for i := 0; i < 50; i++ {
			n := 1 + (i*7+bt)%20
			words := make([]string, n)
			for k := range words {
				words[k] = fmt.Sprintf("w%d", k%3)
			}
			if err := b.Index(fmt.Sprintf("d%d-%d", bt, i), map[string]interface{}{
				"text": strings.Join(words, " "),
			}); err != nil {
				t.Fatal(err)
			}
			tokens += uint64(n)
			docs++
		}
		if err := idx.Batch(b); err != nil {
			t.Fatal(err)
		}
	}
	// deleted docs still count until a merge drops them
	for _, id := range []string{"d0-3", "d1-17", "d2-40"} {
		if err := idx.Delete(id); err != nil {
			t.Fatal(err)
		}
	}

	r, err := idx.Advanced()
	if err != nil {
		t.Fatal(err)
	}
	reader, err := r.Reader()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	count, avg, err := search.BM25FieldStats(reader, "text")
	if err != nil {
		t.Fatal(err)
	}
	if count != docs || avg != float64(tokens)/float64(docs) {
		t.Fatalf("count %d avg %v, want %d and %v", count, avg, docs, float64(tokens)/float64(docs))
	}
	// the old statistic: distinct terms per segment over live documents, ceiled
	live, _ := reader.DocCount()
	card, _ := reader.(index.BM25Reader).FieldCardinality("text")
	if live != docs-3 || card != 9 {
		t.Fatalf("live docs %d, field cardinality %d: want %d and 9", live, card, docs-3)
	}

	// what an index alias would pass its indexes: the same statistics
	q := NewMatchQuery("w1")
	q.SetField("text")
	res, err := idx.(*indexImpl).preSearch(t.Context(), NewSearchRequest(q), reader)
	if err != nil {
		t.Fatal(err)
	}
	c2, a2, ok := res.BM25Stats.FieldStats("text")
	if !ok || c2 != count || a2 != avg {
		t.Fatalf("presearch stats %d %v %v, want %d %v", c2, a2, ok, count, avg)
	}
}

// The stats of an index alias are the sums of its indexes' -- the true ones only
// for a field every index has them for. Stats from a node that doesn't send
// them decode, and score with the old statistics.
func TestBM25StatsOfAnAlias(t *testing.T) {
	withLengths := func(docs, total uint64) *SearchResult {
		return &SearchResult{BM25Stats: &search.BM25Stats{
			DocCount: float64(docs - 1), FieldCardinality: map[string]int{"f": 10, "g": 4},
			ScoringDocCount: float64(docs),
			FieldLength:     map[string]search.FieldLengthStat{"f": {Total: total, Docs: docs}, "g": {Total: 1, Docs: docs}},
		}}
	}
	old := &SearchResult{BM25Stats: &search.BM25Stats{DocCount: 20, FieldCardinality: map[string]int{"f": 30, "g": 6}}}

	p := newBM25PreSearchResultProcessor()
	p.add(withLengths(100, 3000), "a")
	p.add(withLengths(50, 500), "b")
	var sr SearchResult
	p.finalize(&sr)
	if c, avg, ok := sr.BM25Stats.FieldStats("f"); !ok || c != 150 || avg != 3500.0/150 {
		t.Fatalf("two indexes with lengths: %d %v %v, want 150 %v", c, avg, ok, 3500.0/150)
	}

	p = newBM25PreSearchResultProcessor()
	p.add(withLengths(100, 3000), "a")
	p.add(old, "c")
	p.finalize(&sr)
	if c, avg, ok := sr.BM25Stats.FieldStats("f"); !ok || c != 119 || avg != 1 {
		// (10+30) distinct terms over 99+20 live docs, ceiled
		t.Fatalf("an index without lengths: %d %v %v, want the old 119 and 1", c, avg, ok)
	}

	// the stats as an older node sends them
	var dec search.BM25Stats
	if err := json.Unmarshal([]byte(`{"doc_count":40,"field_cardinality":{"f":130}}`), &dec); err != nil {
		t.Fatal(err)
	}
	if c, avg, ok := dec.FieldStats("f"); !ok || c != 40 || avg != 4 {
		t.Fatalf("old json: %d %v %v, want 40 4", c, avg, ok)
	}
	// and the new ones round trip
	b, _ := json.Marshal(withLengths(100, 3000).BM25Stats)
	dec = search.BM25Stats{}
	if err := json.Unmarshal(b, &dec); err != nil {
		t.Fatal(err)
	}
	if c, avg, ok := dec.FieldStats("f"); !ok || c != 100 || avg != 30 {
		t.Fatalf("round trip of %s: %d %v %v", b, c, avg, ok)
	}
}
