//  Copyright (c) 2014 Couchbase, Inc.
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
	"math"
	"os"
	"strconv"

	index "github.com/blevesearch/bleve_index_api"
	"github.com/blevesearch/geo/s2"
)

// FieldLengthReader is implemented by index readers that know the true BM25
// statistics of a field: the number of documents scores are computed over, and
// the field's total length (number of tokens) with the number of documents it
// is summed over, whose ratio is the average field length.
//
// The documents are all those of the index, deleted ones that have not been
// merged away yet included. A term's document frequency includes them too (it
// is the length of its postings), and counting both the same way keeps the
// frequency from topping the total, which would make the idf negative. Lucene
// and tantivy do the same.
//
// ok is false if the index can't tell (some of its segments are of a format
// that keeps no field lengths): it is then scored with DocCount and
// FieldCardinality, as it always was.
type FieldLengthReader interface {
	DocCountForScoring() (uint64, error)
	FieldLength(field string) (total, docs uint64, ok bool, err error)
}

// BM25FieldStats are the statistics BM25 scores a field with: the number of
// documents for the idf, and the average length of the field.
//
// An index that keeps field lengths (see FieldLengthReader) gives the true
// average; any other gives what it always did, ceil(FieldCardinality / DocCount),
// which is the number of distinct terms per document rather than tokens, so
// that its scores don't change.
func BM25FieldStats(r index.IndexReader, field string) (count uint64, avgDocLength float64, err error) {
	if flr, ok := r.(FieldLengthReader); ok {
		total, docs, ok, err := flr.FieldLength(field)
		if err != nil {
			return 0, 0, err
		}
		if ok && total > 0 && docs > 0 {
			count, err = flr.DocCountForScoring()
			if err != nil {
				return 0, 0, err
			}
			return count, BenchAvgdlScale * float64(total) / float64(docs), nil
		}
	}
	count, err = r.DocCount()
	if err != nil {
		return 0, 0, err
	}
	var fieldCardinality int
	if bm25Reader, ok := r.(index.BM25Reader); ok {
		fieldCardinality, err = bm25Reader.FieldCardinality(field)
		if err != nil {
			return 0, 0, err
		}
	}
	return count, legacyAvgDocLength(fieldCardinality, count), nil
}

// legacyAvgDocLength is the average field length of an index that keeps no field
// lengths.
func legacyAvgDocLength(fieldCardinality int, count uint64) float64 {
	if count == 0 {
		return 0
	}
	return BenchAvgdlScale * math.Ceil(float64(fieldCardinality)/float64(count))
}

// BenchAvgdlScale (env BLEVE_BENCH_AVGDL_SCALE, bench builds only) multiplies
// the average field length BM25 scores at: an index whose average has drifted
// from the one its segments were written at.
var BenchAvgdlScale = func() float64 {
	if f, err := strconv.ParseFloat(os.Getenv("BLEVE_BENCH_AVGDL_SCALE"), 64); err == nil && f > 0 {
		return f
	}
	return 1
}()

// BenchNoPrune (env BLEVE_BENCH_NOPRUNE=1, bench builds only) makes no term
// prunable: every match is scored, through the same per segment code.
var BenchNoPrune = os.Getenv("BLEVE_BENCH_NOPRUNE") == "1"

func MergeLocations(locations []FieldTermLocationMap) FieldTermLocationMap {
	rv := locations[0]

	for i := 1; i < len(locations); i++ {
		nextLocations := locations[i]
		for field, termLocationMap := range nextLocations {
			rvTermLocationMap, rvHasField := rv[field]
			if rvHasField {
				rv[field] = MergeTermLocationMaps(rvTermLocationMap, termLocationMap)
			} else {
				rv[field] = termLocationMap
			}
		}
	}

	return rv
}

func MergeTermLocationMaps(rv, other TermLocationMap) TermLocationMap {
	for term, locationMap := range other {
		// for a given term/document there cannot be different locations
		// if they came back from different clauses, overwrite is ok
		rv[term] = locationMap
	}
	return rv
}

func MergeFieldTermLocations(dest []FieldTermLocation, matches []*DocumentMatch) []FieldTermLocation {
	n := len(dest)
	for _, dm := range matches {
		if dm != nil {
			n += len(dm.FieldTermLocations)
		}
	}
	if n == len(dest) {
		return dest
	}
	if cap(dest) < n {
		dest = append(make([]FieldTermLocation, 0, n), dest...)
	}

	for _, dm := range matches {
		if dm != nil {
			dest = mergeFieldTermLocationFromMatch(dest, dm)
		}
	}

	return dest
}

// MergeFieldTermLocationsFromMatch merges field term locations from a single DocumentMatch
// into dest, returning the updated slice.
func MergeFieldTermLocationsFromMatch(dest []FieldTermLocation, match *DocumentMatch) []FieldTermLocation {
	if match == nil {
		return dest
	}
	n := len(dest) + len(match.FieldTermLocations)
	if cap(dest) < n {
		dest = append(make([]FieldTermLocation, 0, n), dest...)
	}
	return mergeFieldTermLocationFromMatch(dest, match)
}

// mergeFieldTermLocationFromMatch appends field term locations from a DocumentMatch into dest.
// Assumes dest has sufficient capacity.
func mergeFieldTermLocationFromMatch(dest []FieldTermLocation, dm *DocumentMatch) []FieldTermLocation {
	for _, ftl := range dm.FieldTermLocations {
		dest = append(dest, FieldTermLocation{
			Field: ftl.Field,
			Term:  ftl.Term,
			Location: Location{
				Pos:            ftl.Location.Pos,
				Start:          ftl.Location.Start,
				End:            ftl.Location.End,
				ArrayPositions: append(ArrayPositions(nil), ftl.Location.ArrayPositions...),
			},
		})
	}

	return dest
}

type (
	SearchIncrementalCostCallbackMsg uint
	SearchQueryType                  uint
)

const (
	Term = SearchQueryType(1 << iota)
	Geo
	Numeric
	GenericCost
)

const (
	AddM = SearchIncrementalCostCallbackMsg(1 << iota)
	AbortM
	DoneM
)

// ContextKey is used to identify the context key in the context.Context
type ContextKey string

func (c ContextKey) String() string {
	return string(c)
}

const (
	SearchIncrementalCostKey ContextKey = "_search_incremental_cost_key"
	QueryTypeKey             ContextKey = "_query_type_key"
	FuzzyMatchPhraseKey      ContextKey = "_fuzzy_match_phrase_key"
	IncludeScoreBreakdownKey ContextKey = "_include_score_breakdown_key"

	// PreSearchKey indicates whether to perform a preliminary search to gather necessary
	// information which would be used in the actual search down the line.
	PreSearchKey ContextKey = "_presearch_key"

	// GetScoringModelCallbackKey is used to help the underlying searcher identify
	// which scoring mechanism to use based on index mapping.
	GetScoringModelCallbackKey ContextKey = "_get_scoring_model"

	// SearchIOStatsCallbackKey is used to help the underlying searcher identify
	SearchIOStatsCallbackKey ContextKey = "_search_io_stats_callback_key"

	// GeoBufferPoolCallbackKey ContextKey is used to help the underlying searcher
	GeoBufferPoolCallbackKey ContextKey = "_geo_buffer_pool_callback_key"

	// SearchTypeKey is used to identify type of the search being performed.
	//
	// for consistent scoring in cases an index is partitioned/sharded (using an
	// index alias), GlobalScoring helps in aggregating the necessary stats across
	// all the child bleve indexes (shards/partitions) first before the actual search
	// is performed, such that the scoring involved using these stats would be at a
	// global level.
	SearchTypeKey ContextKey = "_search_type_key"

	// The following keys are used to invoke the callbacks at the start and end stages
	// of optimizing the disjunction/conjunction searcher creation.
	SearcherStartCallbackKey ContextKey = "_searcher_start_callback_key"
	SearcherEndCallbackKey   ContextKey = "_searcher_end_callback_key"

	// FieldTermSynonymMapKey is used to store and transport the synonym definitions data
	// to the actual search phase which would use the synonyms to perform the search.
	FieldTermSynonymMapKey ContextKey = "_field_term_synonym_map_key"

	// BM25StatsKey is used to store and transport the BM25 Data
	// to the actual search phase which would use it to perform the search.
	BM25StatsKey ContextKey = "_bm25_stats_key"

	// ScoreFusionKey is used to communicate whether KNN hits need to be preserved for
	// hybrid search algorithms (like RRF)
	ScoreFusionKey ContextKey = "_fusion_rescoring_key"

	// NestedSearchKey is used to communicate whether the search is performed
	// in an index with nested documents
	NestedSearchKey ContextKey = "_nested_search_key"

	// MaxTermSearchersKey carries an application-set int limit on the total
	// number of leaf term searchers created for a single search; <= 0 disables
	// the check. Unlike DisjunctionMaxClauseCount, which is per fan-out node,
	// this bounds the count across the whole query tree.
	MaxTermSearchersKey ContextKey = "_max_term_searchers_key"

	// termSearchersCounterKey carries the per-search counter installed by
	// ContextWithTermSearchersCounter.
	termSearchersCounterKey ContextKey = "_term_searchers_counter_key"
)

func RecordSearchCost(ctx context.Context,
	msg SearchIncrementalCostCallbackMsg, bytes uint64,
) {
	if ctx != nil {
		queryType, ok := ctx.Value(QueryTypeKey).(SearchQueryType)
		if !ok {
			// for the cost of the non query type specific factors such as
			// doc values and stored fields section.
			queryType = GenericCost
		}

		aggCallbackFn := ctx.Value(SearchIncrementalCostKey)
		if aggCallbackFn != nil {
			aggCallbackFn.(SearchIncrementalCostCallbackFn)(msg, queryType, bytes)
		}
	}
}

// Assigning the size of the largest buffer in the pool to 24KB and
// the smallest buffer to 24 bytes. The pools are used to read a
// sequence of vertices which are always 24 bytes each.
const (
	MaxGeoBufPoolSize = 24 * 1024
	MinGeoBufPoolSize = 24
)

// PreSearchDataKey are used to store the data gathered during the presearch phase
// which would be use in the actual search phase.
const (
	KnnPreSearchDataKey     = "_knn_pre_search_data_key"
	SynonymPreSearchDataKey = "_synonym_pre_search_data_key"
	BM25PreSearchDataKey    = "_bm25_pre_search_data_key"
)

const GlobalScoring = "_global_scoring"

type (
	// SearcherStartCallbackFn is a callback function type used to signal the start of
	// searcher creation phase.
	SearcherStartCallbackFn func(size uint64) error
	// SearcherEndCallbackFn is a callback function type used to signal the end of
	// a searcher creation phase.
	SearcherEndCallbackFn func(size uint64) error
	// GetScoringModelCallbackFn is a callback function type used to get the scoring model
	// to be used for scoring documents during search.
	GetScoringModelCallbackFn func() string
	// HybridMergeCallbackFn is a callback function type used to merge a KNN document match
	// into a full text search document match, of the same docID as part of hybrid search.
	HybridMergeCallbackFn func(ftsMatch *DocumentMatch, knnMatch *DocumentMatch)
	// DescendantAdderCallback is a callback function type used to customize how a descendant
	// DocumentMatch is merged into its parent. This allows different descendant addition strategies for
	// different use cases (e.g., TopN vs KNN collection).
	DescendantAdderCallbackFn func(parent *DocumentMatch, descendant *DocumentMatch) error
	// GeoBufferPoolCallbackFunc is a callback function type used to get the geo buffer pool
	// to be used during geo searches.
	GeoBufferPoolCallbackFunc func() *s2.GeoBufferPool
	// SearchIOStatsCallbackFunc is a callback function type used to report search IO stats
	// during search.
	SearchIOStatsCallbackFunc func(uint64)
	// Implementation of SearchIncrementalCostCallbackFn should handle the following messages
	//   - add: increment the cost of a search operation
	//     (which can be specific to a query type as well)
	//   - abort: query was aborted due to a cancel of search's context (for eg),
	//     which can be handled differently as well
	//   - done: indicates that a search was complete and the tracked cost can be
	//     handled safely by the implementation.
	SearchIncrementalCostCallbackFn func(SearchIncrementalCostCallbackMsg,
		SearchQueryType, uint64)
)

// field -> term -> synonyms
type FieldTermSynonymMap map[string]map[string][]string

func (f FieldTermSynonymMap) MergeWith(fts FieldTermSynonymMap) {
	for field, termSynonymMap := range fts {
		// Ensure the field exists in the receiver
		if _, exists := f[field]; !exists {
			f[field] = make(map[string][]string)
		}
		for term, synonyms := range termSynonymMap {
			// Append synonyms
			f[field][term] = append(f[field][term], synonyms...)
		}
	}
}

// BM25 specific multipliers which control the scoring of a document.
//
// BM25_b - controls the extent to which doc's field length normalize term frequency part of score
// BM25_k1 - controls the saturation of the score due to term frequency
// the default values are as per elastic search's implementation
//   - https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-similarity.html#bm25
//   - https://www.elastic.co/blog/practical-bm25-part-3-considerations-for-picking-b-and-k1-in-elasticsearch
var (
	BM25_k1 float64 = 1.2
	BM25_b  float64 = 0.75
)

type BM25Stats struct {
	DocCount         float64        `json:"doc_count"`
	FieldCardinality map[string]int `json:"field_cardinality"`

	// The true statistics (see FieldLengthReader), when every index the stats
	// are summed over has them: the documents scores are over, and for each field
	// its total length and the documents that is summed over. A field missing
	// from FieldLength is scored with DocCount and FieldCardinality.
	ScoringDocCount float64                    `json:"scoring_doc_count,omitempty"`
	FieldLength     map[string]FieldLengthStat `json:"field_length,omitempty"`
}

// FieldLengthStat is the total length of a field and the number of documents it
// is summed over.
type FieldLengthStat struct {
	Total uint64 `json:"total"`
	Docs  uint64 `json:"docs"`
}

// FieldStats are the count and average field length BM25 scores field with,
// from the stats.
func (b *BM25Stats) FieldStats(field string) (count uint64, avgDocLength float64, ok bool) {
	if fl, found := b.FieldLength[field]; found && fl.Total > 0 && fl.Docs > 0 {
		return uint64(b.ScoringDocCount), BenchAvgdlScale * float64(fl.Total) / float64(fl.Docs), true
	}
	fieldCardinality, found := b.FieldCardinality[field]
	if !found {
		return 0, 0, false
	}
	count = uint64(b.DocCount)
	return count, legacyAvgDocLength(fieldCardinality, count), true
}

// FieldSet represents a set of queried fields.
type FieldSet map[string]struct{}

// NewFieldSet creates a new FieldSet.
func NewFieldSet() FieldSet {
	return make(map[string]struct{})
}

// Add adds a field to the set.
func (fs FieldSet) AddField(field string) {
	fs[field] = struct{}{}
}

// HasID returns true if the field set contains the "_id" field.
func (fs FieldSet) HasID() bool {
	_, ok := fs["_id"]
	return ok
}

// HasAll returns true if the field set contains the "_all" field.
func (fs FieldSet) HasAll() bool {
	_, ok := fs["_all"]
	return ok
}
