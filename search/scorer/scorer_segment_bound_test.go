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

package scorer

import (
	"math"
	"math/rand"
	"testing"
)

// The pair of a block is its best posting at the segment's average length A.
// Whatever the query's average A', the corrected bound is at least the score
// of every posting of the block at A' -- and scoring the pair at A' alone is
// not, which the test also sees happen, or it would prove nothing.
func TestSegmentBoundBoundsTheBlockAtAnyAverage(t *testing.T) {
	rnd := rand.New(rand.NewSource(11))
	type posting struct {
		tf   uint32
		norm float32
		l    float64
	}
	uncorrectedMisses := 0
	for trial := 0; trial < 20000; trial++ {
		segAvg := 2 + rnd.Float64()*400
		// the block: postings of all lengths and frequencies
		n := 1 + rnd.Intn(128)
		ps := make([]posting, n)
		for i := range ps {
			l := float64(1 + rnd.Intn(int(4*segAvg)))
			ps[i] = posting{tf: uint32(1 + rnd.Intn(1+rnd.Intn(40))), norm: float32(1 / math.Sqrt(l))}
			ps[i].l = 1 / float64(ps[i].norm*ps[i].norm)
		}
		// the pair: the best posting at the segment's average, as zapx's blockBound
		// picks it
		best, bestScore := 0, -1.0
		for i, p := range ps {
			tf := math.Sqrt(float64(p.tf))
			if sc := tf * 1.2 / (tf + 1.2*(0.25+0.75*p.l/segAvg)); sc > bestScore {
				best, bestScore = i, sc
			}
		}
		pair := ps[best]
		for _, f := range []float64{1.0 / 8, 0.5, 0.9, 1, 1.1, 2, 8, 0.5 + rnd.Float64()*3} {
			qAvg := segAvg * f
			s := NewPerSegmentTermScorer(1+rnd.Float64()*3, 1000000, uint64(1+rnd.Intn(500000)), qAvg)
			sb := s.SegmentBoundAt(segAvg)
			qb := s.QueryBound()
			ub := s.UpperBoundIn(&sb, pair.tf, pair.norm, true)
			uq := s.UpperBoundIn(&qb, pair.tf, pair.norm, true)
			for _, p := range ps {
				sc := s.ScoreOne(p.tf, p.norm)
				if sc > ub {
					t.Fatalf("trial %d: segment avg %v, query avg %v: posting (%d, len %v) scores %v above the bound %v of the pair (%d, len %v)",
						trial, segAvg, qAvg, p.tf, p.l, sc, ub, pair.tf, pair.l)
				}
				if sc > uq {
					uncorrectedMisses++
				}
			}
		}
	}
	if uncorrectedMisses == 0 {
		t.Fatal("the pair scored at the query's average never missed: the test shows nothing")
	}
	t.Logf("postings above the uncorrected bound: %d", uncorrectedMisses)
}

// At the segment's own average the correction changes nothing.
func TestSegmentBoundAtTheSameAverageIsThePairsScore(t *testing.T) {
	s := NewPerSegmentTermScorer(2, 100000, 500, 37.5)
	sb := s.SegmentBoundAt(37.5)
	qb := s.QueryBound()
	for tf := uint32(1); tf < 50; tf += 7 {
		for _, l := range []float64{1, 10, 37.5, 200} {
			norm := float32(1 / math.Sqrt(l))
			a, b := s.UpperBoundIn(&sb, tf, norm, true), s.UpperBoundIn(&qb, tf, norm, true)
			if math.Abs(float64(a-b)) > 1e-5*float64(b) {
				t.Fatalf("tf %d len %v: corrected %v, uncorrected %v", tf, l, a, b)
			}
		}
	}
	if ub := s.UpperBoundIn(&SegmentBound{saturate: true}, 3, 1, true); ub != s.UpperBound(3, 1, false) {
		t.Fatalf("saturated bound %v, want the saturation limit %v", ub, s.UpperBound(3, 1, false))
	}
}
