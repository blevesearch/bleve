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

package searcher

import (
	"fmt"
	"math"
	"math/rand"
	"testing"

	index "github.com/blevesearch/bleve_index_api"
)

type cursorPosting struct {
	doc   uint32
	score float32
}

// postingsOf drains the readers of a segment the plain way: block after block,
// scored by the block kernel. It is what cursors are checked against.
func postingsOf(t *testing.T, s *PerSegmentTermSearcher, seg int) []cursorPosting {
	t.Helper()
	r := s.Readers()[seg]
	if r == nil {
		return nil
	}
	var rv []cursorPosting
	var scores [128]float32
	for {
		blk, n, err := r.NextBlock()
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return rv
		}
		s.Scorer().ScoreBlock(&blk.Freqs, &blk.Norms, n, &scores)
		for i := 0; i < n; i++ {
			rv = append(rv, cursorPosting{blk.Docs[i], scores[i]})
		}
	}
}

func forEachFixtureTerm(t *testing.T, f func(t *testing.T, fx *perSegFixture, term, model string)) {
	for _, deleteEvery := range []int{0, 7} {
		fx := newPerSegFixture(t, perSegFixtureOpts{segments: 4, docsPerSeg: 900, deleteEvery: deleteEvery, seed: 5})
		for _, model := range []string{index.DefaultScoringModel, index.BM25Scoring} {
			for _, tm := range perSegFixtureTerms {
				t.Run(fmt.Sprintf("deleteEvery=%d/%s/%s", deleteEvery, model, tm.term), func(t *testing.T) {
					f(t, fx, tm.term, model)
				})
			}
		}
	}
}

func TestTermCursorWalksThePostings(t *testing.T) {
	forEachFixtureTerm(t, func(t *testing.T, fx *perSegFixture, term, model string) {
		oracle := fx.termSearcher(term, true, model)
		cursors := fx.termSearcher(term, true, model)
		defer func() { _ = oracle.Close(); _ = cursors.Close() }()

		for seg, r := range cursors.Readers() {
			if r == nil {
				continue
			}
			want := postingsOf(t, oracle, seg)
			c := newTermCursor(0, r, cursors.Scorer(), true)
			var got []cursorPosting
			for d := c.Doc(); d != noMoreDocs; d = c.Advance() {
				got = append(got, cursorPosting{d, c.Score()})
			}
			if c.Err() != nil {
				t.Fatal(c.Err())
			}
			if len(got) != len(want) {
				t.Fatalf("seg %d: %d postings, want %d", seg, len(got), len(want))
			}
			for i := range want {
				if math.Float32bits(got[i].score) != math.Float32bits(want[i].score) || got[i].doc != want[i].doc {
					t.Fatalf("seg %d posting %d: %+v, want %+v", seg, i, got[i], want[i])
				}
			}
		}
	})
}

func TestTermCursorSeek(t *testing.T) {
	forEachFixtureTerm(t, func(t *testing.T, fx *perSegFixture, term, model string) {
		oracle := fx.termSearcher(term, true, model)
		cursors := fx.termSearcher(term, true, model)
		defer func() { _ = oracle.Close(); _ = cursors.Close() }()
		rnd := rand.New(rand.NewSource(77))

		for seg, r := range cursors.Readers() {
			if r == nil {
				continue
			}
			want := postingsOf(t, oracle, seg)
			c := newTermCursor(0, r, cursors.Scorer(), true)

			// jump about, always forward, by steps of every size
			var target uint32
			for trial := 0; trial < 200 && c.Doc() != noMoreDocs; trial++ {
				switch rnd.Intn(4) {
				case 0:
					target = c.Doc() + 1
				case 1:
					target = c.Doc() + uint32(rnd.Intn(10))
				case 2:
					target = c.Doc() + uint32(rnd.Intn(400))
				default:
					target = c.Doc() + uint32(rnd.Intn(5))
				}
				var wantDoc = noMoreDocs
				var wantScore float32
				for _, p := range want {
					if p.doc >= target {
						wantDoc, wantScore = p.doc, p.score
						break
					}
				}
				if got := c.Seek(target); got != wantDoc {
					t.Fatalf("seg %d: seek %d gave %d, want %d", seg, target, got, wantDoc)
				}
				if wantDoc != noMoreDocs && math.Float32bits(c.Score()) != math.Float32bits(wantScore) {
					t.Fatalf("seg %d: seek %d score %v, want %v", seg, target, c.Score(), wantScore)
				}
			}
		}
	})
}

// boundTolerance is how far below a posting's score a block's bound may be. The pair
// a skip entry holds is the posting that scores highest at the average field length
// of its segment, and the query scores at that of the index, so another posting can
// score a little higher: by a fraction of a percent here. Beyond a few percent it
// is a bug, not the average.
const boundTolerance = 0.03
