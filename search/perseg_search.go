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

	index "github.com/blevesearch/bleve_index_api"
)

// The per segment search path: a PerSegmentSearcher that produces its matches one
// at a time, tagged with the segment they belong to. Nothing here knows about
// DocumentMatches, locations or any index types, only doc numbers and scores.
//
// A searcher that knows how to do better than being asked for its matches one at
// a time, for the kind of search it is (a lone term, say), can offer an optimized
// path: OptimizedPerSegmentSearcher, so that query specific tricks live with the
// searcher. What a per segment search is collected into is a PerSegmentCollector
// (see perseg_collector.go).

// PerSegmentMatch is a match of a search, found by a PerSegmentSearcher.
type PerSegmentMatch struct {
	// Seg is the index of the segment the match is from.
	Seg int
	// Doc is the number of the doc across the index (its number in the segment
	// plus the offset of the segment).
	Doc uint64
	// Score is the match's score, 0 for a search that has no scores.
	Score float32
}

// PerSegmentSearcher is the searcher of the per segment path: a search that is
// consumed a match at a time, and that knows which segment each match is from. It
// is not a Searcher, which is consumed a DocumentMatch at a time and knows of no
// segments: the two are built differently (see query.PerSegmentQuery) and read
// differently, and a collector of one can't read the other.
//
// This is the generic contract; it is all that a per segment collector needs. The
// other methods are what the searchers need of each other: the weights that make
// the query norm, and the counts and minimum that the composites look at.
type PerSegmentSearcher interface {
	// NextMatch returns the next match, and false once the searcher is
	// exhausted. The matches of a segment come together, in ascending doc
	// number order, and the segments come in index order.
	NextMatch() (match PerSegmentMatch, ok bool, err error)

	// Close releases what the searcher holds. It has to be called, once the
	// searcher has been read, and nothing may be done with it after.
	Close() error

	// Weight and SetQueryNorm are those of Searcher: the share of the query norm
	// that the searcher is responsible for, and the setting of the norm.
	Weight() float64
	SetQueryNorm(float64)

	// Count is the number of matches the searcher has, at most. Min is how many of
	// its clauses at least have to match, if it has clauses to be required.
	Count() uint64
	Min() int

	// Size is an estimate of the memory the searcher needs.
	Size() int

	// ExplainMatch explains the score of the doc (its number across the index,
	// in segment seg), and returns false if it is not a match. It may be asked
	// about any doc, once the searcher has been read.
	//
	// Explaining is not part of searching: no explanation is built while the
	// matches are found and scored. Once a search has settled on the hits to
	// return, the collector asks for the explanation of each of those, and only
	// those -- a lookup of the doc in the postings of the terms, and the scores
	// worked out again, by the same arithmetic the search scored with, from what is
	// found there. The score at the root of an explanation is the score the hit was
	// ranked by; the collector checks that it is.
	ExplainMatch(seg int, doc uint64) (explanation *Explanation, match bool, err error)
}

// ErrPerSegmentUnsupported is returned by the building of a per segment searcher
// that can't be done: the query, or the index, is not of a kind that the per
// segment path serves. A search that gets it is served by the regular path. It is
// the error that an index reader returns when it can't hand out postings by
// segment (index.ErrPerSegmentUnsupported).
var ErrPerSegmentUnsupported = index.ErrPerSegmentUnsupported

// OptimizedPerSegmentSearcher is implemented by searchers that can collect
// faster than by being drained match after match.
type OptimizedPerSegmentSearcher interface {
	PerSegmentSearcher

	// CanCollectOptimized reports whether the searcher can do the collection
	// itself. If it can't, the collector falls back to NextMatch. It isn't asked
	// to if no hits are wanted (a Limit() of 0): that is a count, and NextMatch
	// is what counts.
	CanCollectOptimized() bool

	// CollectOptimized collects every match of the searcher into the collector:
	// the best Limit() of each segment in the segment's heap, and the number
	// of matches and the highest score. It leaves the searcher exhausted.
	CollectOptimized(ctx context.Context, coll PerSegmentCollector) error
}
