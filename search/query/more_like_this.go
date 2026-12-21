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

package query

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/blevesearch/bleve/v2/analysis"
	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/scorer"
	"github.com/blevesearch/bleve/v2/util"
	index "github.com/blevesearch/bleve_index_api"
)

const (
	DefaultMoreLikeThisMinTermFreq   = 1
	DefaultMoreLikeThisMinDocFreq    = 1
	DefaultMoreLikeThisMaxQueryTerms = 25
	// DefaultMoreLikeThisMin is the share of the kept terms a hit must
	// match, as in Elasticsearch.
	DefaultMoreLikeThisMin MinShouldMatch = "30%"
)

// MinShouldMatch is how many of the kept terms a hit must match: a count,
// given as a JSON number or a numeric string ("2"), or a share of the kept
// terms given as a percentage ("30%"). Empty means the default.
type MinShouldMatch string

// parse returns the value as a number and whether it is a percentage.
func (m MinShouldMatch) parse() (value float64, percent bool, err error) {
	s := strings.TrimSpace(string(m))
	if s == "" {
		s = string(DefaultMoreLikeThisMin)
	}
	s, percent = strings.CutSuffix(s, "%")
	value, err = strconv.ParseFloat(s, 64)
	return value, percent, err
}

// Validate checks the value is a non-negative count or a percentage
// between 0 and 100.
func (m MinShouldMatch) Validate() error {
	value, percent, err := m.parse()
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 ||
		(percent && value > 100) || (!percent && value != math.Floor(value)) {
		return fmt.Errorf("min must be a whole number or a percentage between 0%% and 100%%, got %q", string(m))
	}
	return nil
}

// resolve turns the value into the number of terms a hit must match out of
// numTerms kept terms: a percentage is rounded down, and the result is kept
// between 0 and numTerms. A value that does not validate resolves to 0.
func (m MinShouldMatch) resolve(numTerms int) float64 {
	value, percent, err := m.parse()
	if err != nil || math.IsNaN(value) {
		return 0
	}
	if percent {
		value = math.Floor(value * float64(numTerms) / 100)
	}
	return max(0, min(value, float64(numTerms)))
}

func (m MinShouldMatch) MarshalJSON() ([]byte, error) {
	if value, percent, err := m.parse(); err == nil && !percent {
		return util.MarshalJSON(value)
	}
	return util.MarshalJSON(strings.TrimSpace(string(m)))
}

func (m *MinShouldMatch) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || bytes.Equal(data, []byte("null")) {
		// absent or null: whatever the caller preset, usually the default
		return nil
	}
	if data[0] == '"' {
		var s string
		if err := util.UnmarshalJSON(data, &s); err != nil {
			return err
		}
		*m = MinShouldMatch(strings.TrimSpace(s))
		return nil
	}
	var count float64
	if err := util.UnmarshalJSON(data, &count); err != nil {
		return fmt.Errorf("min must be a count or a percentage string: %v", err)
	}
	*m = MinShouldMatch(strconv.FormatFloat(count, 'f', -1, 64))
	return nil
}

// MoreLikeThisQuery finds documents similar to the given documents (LikeIDs)
// or to the given text (LikeText). The input is reduced to its most
// distinctive terms, ranked by tf*idf, and the query then runs as a
// disjunction of those terms. The source documents are excluded from the
// results.
type MoreLikeThisQuery struct {
	// Fields are the fields the input and the candidates are compared on.
	// With a per-field LikeTextByField they default to its fields.
	Fields []string `json:"fields,omitempty"`
	// LikeIDs are the IDs of the documents to be similar to.
	LikeIDs []string `json:"like_ids,omitempty"`
	// LikeText is text to be similar to, compared on every field. In JSON
	// it is the string form of "like_text".
	LikeText string `json:"-"`
	// LikeTextByField is text to be similar to, per field. In JSON it is
	// the object form of "like_text".
	LikeTextByField map[string]string `json:"-"`
	// MinTermFreq drops terms occurring fewer times in the input.
	MinTermFreq int `json:"min_term_freq"`
	// MinDocFreq drops terms found in fewer documents of the index.
	MinDocFreq int `json:"min_doc_freq"`
	// MaxQueryTerms is the number of top-ranked terms kept for the query.
	MaxQueryTerms int `json:"max_query_terms"`
	// Min is how many of the kept terms a hit must match; the default is
	// 30% of them.
	Min MinShouldMatch `json:"min"`
	// BoostTerms, when greater than 0, boosts every kept term by its tf*idf
	// weight relative to the best term, times this factor.
	BoostTerms float64 `json:"boost_terms,omitempty"`
	BoostVal   *Boost  `json:"boost,omitempty"`
}

// NewMoreLikeThisQuery creates a query for documents similar to the given
// document IDs, compared on the given fields, with the default thresholds.
func NewMoreLikeThisQuery(fields []string, likeIDs []string) *MoreLikeThisQuery {
	return &MoreLikeThisQuery{
		Fields:        fields,
		LikeIDs:       likeIDs,
		MinTermFreq:   DefaultMoreLikeThisMinTermFreq,
		MinDocFreq:    DefaultMoreLikeThisMinDocFreq,
		MaxQueryTerms: DefaultMoreLikeThisMaxQueryTerms,
		Min:           DefaultMoreLikeThisMin,
	}
}

func (q *MoreLikeThisQuery) SetBoost(b float64) {
	boost := Boost(b)
	q.BoostVal = &boost
}

func (q *MoreLikeThisQuery) Boost() float64 {
	return q.BoostVal.Value()
}

// SetMin sets the number of kept terms a hit must match.
func (q *MoreLikeThisQuery) SetMin(count float64) {
	q.Min = MinShouldMatch(strconv.FormatFloat(count, 'f', -1, 64))
}

// SetMinPercent sets the share of the kept terms a hit must match.
func (q *MoreLikeThisQuery) SetMinPercent(pct float64) {
	q.Min = MinShouldMatch(strconv.FormatFloat(pct, 'f', -1, 64) + "%")
}

func (q *MoreLikeThisQuery) hasLikeText() bool {
	return q.LikeText != "" || len(q.LikeTextByField) > 0
}

// ComparedFields returns the fields to compare on: Fields, or with a
// per-field text and no Fields, the fields that have a text.
func (q *MoreLikeThisQuery) ComparedFields() []string {
	if len(q.Fields) > 0 || len(q.LikeTextByField) == 0 {
		return q.Fields
	}
	return slices.Sorted(maps.Keys(q.LikeTextByField))
}

func (q *MoreLikeThisQuery) Validate() error {
	fields := q.ComparedFields()
	if len(fields) == 0 {
		return fmt.Errorf("more_like_this query must specify fields")
	}
	for _, field := range fields {
		if field == "" || field == "_all" || field == "_id" {
			return fmt.Errorf("more_like_this query cannot compare on field %q", field)
		}
	}
	if len(q.LikeIDs) == 0 && !q.hasLikeText() {
		return fmt.Errorf("more_like_this query must specify like_ids or like_text")
	}
	if len(q.LikeIDs) > 0 && q.hasLikeText() {
		return fmt.Errorf("more_like_this query accepts either like_ids or like_text, not both")
	}
	if q.LikeText != "" && len(q.LikeTextByField) > 0 {
		return fmt.Errorf("more_like_this like_text is either one text or a text per field, not both")
	}
	for field, text := range q.LikeTextByField {
		if strings.TrimSpace(text) == "" {
			return fmt.Errorf("more_like_this like_text for field %q is empty", field)
		}
	}
	if len(q.LikeTextByField) > 0 && len(q.Fields) > 0 {
		known := make(map[string]struct{}, len(q.Fields))
		for _, field := range q.Fields {
			known[field] = struct{}{}
		}
		for field := range q.LikeTextByField {
			if _, ok := known[field]; !ok {
				return fmt.Errorf("more_like_this like_text names field %q which is not in fields", field)
			}
		}
	}
	if q.MaxQueryTerms <= 0 {
		return fmt.Errorf("more_like_this max_query_terms must be greater than 0")
	}
	if q.MinTermFreq < 0 || q.MinDocFreq < 0 || q.BoostTerms < 0 {
		return fmt.Errorf("more_like_this min_term_freq, min_doc_freq and boost_terms must not be negative")
	}
	if err := q.Min.Validate(); err != nil {
		return fmt.Errorf("more_like_this %v", err)
	}
	return nil
}

// Searcher resolves the query against one index reader, for callers that
// drive a query directly.
func (q *MoreLikeThisQuery) Searcher(ctx context.Context, i index.IndexReader, m mapping.IndexMapping,
	options search.SearcherOptions) (search.Searcher, error) {
	stats, err := q.CollectStats(ctx, i, m)
	if err != nil {
		return nil, err
	}
	return q.Rewrite(stats, MLTRewriteOptions{BM25: scoresWithBM25(ctx)}).Searcher(ctx, i, m, options)
}

// scoresWithBM25 reports whether the searchers built with ctx score with
// BM25, which they learn from the same callback.
func scoresWithBM25(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	scoringModel, ok := ctx.Value(search.GetScoringModelCallbackKey).(search.GetScoringModelCallbackFn)
	return ok && scoringModel() == index.BM25Scoring
}

// mltTermKey identifies a term of a more_like_this node.
type mltTermKey struct {
	field, term string
}

// CollectStats gathers from one index reader what Rewrite needs: every term
// of the input with its frequency in the input (tf), the number of
// documents of this reader containing it (df) and the reader's document
// count.
func (q *MoreLikeThisQuery) CollectStats(ctx context.Context, r index.IndexReader,
	m mapping.IndexMapping) (*search.MLTStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	docCount, err := r.DocCount()
	if err != nil {
		return nil, err
	}
	if q.hasLikeText() {
		return q.collectLikeTextStats(ctx, r, m, docCount)
	}
	return q.collectLikeIDsStats(ctx, r, docCount)
}

// collectLikeTextStats analyzes the text with the analyzer of each compared
// field; tf is the frequency of a term in the text.
func (q *MoreLikeThisQuery) collectLikeTextStats(ctx context.Context, r index.IndexReader,
	m mapping.IndexMapping, docCount uint64) (*search.MLTStats, error) {
	// a text is analyzed once for the fields that share an analyzer
	type analyzedText struct {
		analyzer, text string
	}
	analyzed := make(map[analyzedText]index.TokenFrequencies)
	minTermFreq := uint64(max(q.MinTermFreq, 0))
	rv := &search.MLTStats{}
	for _, field := range q.ComparedFields() {
		text := q.LikeText
		if len(q.LikeTextByField) > 0 {
			text = q.LikeTextByField[field]
		}
		if text == "" {
			continue
		}
		key := analyzedText{m.AnalyzerNameForPath(field), text}
		freqs, ok := analyzed[key]
		if !ok {
			analyzer := m.AnalyzerNamed(key.analyzer)
			if analyzer == nil {
				return nil, fmt.Errorf("more_like_this: no analyzer for field %q", field)
			}
			freqs = analysis.TokenFrequency(analyzer.Analyze([]byte(text)), nil, 0)
			analyzed[key] = freqs
		}
		for term, freq := range freqs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			st := &search.MLTTermStat{Field: field, Term: term, TF: uint64(freq.Frequency()), DocCount: docCount}
			// the rewrite drops a term below min_term_freq whatever its df
			if st.TF >= minTermFreq {
				var err error
				if st.DF, err = docFreq(ctx, r, field, term); err != nil {
					return nil, err
				}
			}
			rv.Terms = append(rv.Terms, st)
		}
	}
	return rv, nil
}

// docFreq reads the number of documents containing the term.
func docFreq(ctx context.Context, r index.IndexReader, field, term string) (df uint64, err error) {
	tfr, err := r.TermFieldReader(ctx, []byte(term), field, false, false, false)
	if err != nil {
		return 0, err
	}
	defer func() {
		if cerr := tfr.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()
	return tfr.Count(), nil
}

// collectLikeIDsStats reports every source document this reader holds, with
// its terms in the compared fields read from doc values. The posting list
// of a term is opened once, however many source documents share the term.
func (q *MoreLikeThisQuery) collectLikeIDsStats(ctx context.Context, r index.IndexReader,
	docCount uint64) (*search.MLTStats, error) {
	dvReader, err := r.DocValueReader(q.ComparedFields())
	if err != nil {
		return nil, err
	}
	defer func() {
		reportBytesRead(ctx, dvReader.BytesRead())
	}()
	docIDReader, err := r.DocIDReaderOnly(q.LikeIDs)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = docIDReader.Close()
	}()

	rv := &search.MLTStats{}
	// the source documents in the reader's order and, for every distinct
	// term, the positions in that order of the documents holding it
	var internalIDs []index.IndexInternalID
	var terms []mltTermKey
	docsOf := make(map[mltTermKey][]int)
	for {
		internalID, err := docIDReader.Next()
		if err != nil {
			return nil, err
		}
		if internalID == nil {
			break
		}
		internalID = index.NewIndexInternalIDFrom(nil, internalID)
		id, err := r.ExternalID(internalID)
		if err != nil {
			return nil, err
		}
		doc := len(internalIDs)
		err = dvReader.VisitDocValues(internalID, func(field string, term []byte) {
			key := mltTermKey{field, string(term)}
			docs, known := docsOf[key]
			if !known {
				terms = append(terms, key)
			}
			if len(docs) == 0 || docs[len(docs)-1] != doc {
				docsOf[key] = append(docs, doc)
			}
		})
		if err != nil {
			return nil, err
		}
		internalIDs = append(internalIDs, internalID)
		rv.SourceDocs = append(rv.SourceDocs, &search.MLTSourceDoc{ID: id})
	}
	for _, key := range terms {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := addTermStats(ctx, r, key, docCount, docsOf[key], internalIDs, rv.SourceDocs); err != nil {
			return nil, err
		}
	}
	return rv, nil
}

// addTermStats opens the posting list of a term and adds the term's stat to
// every source document holding it: its frequency in that document (tf)
// and the number of documents containing it (df).
func addTermStats(ctx context.Context, r index.IndexReader, key mltTermKey, docCount uint64,
	docs []int, internalIDs []index.IndexInternalID, sourceDocs []*search.MLTSourceDoc) (err error) {
	tfr, err := r.TermFieldReader(ctx, []byte(key.term), key.field, true, false, false)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := tfr.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()
	df := tfr.Count()
	preAlloced := &index.TermFieldDoc{}
	// docs is in the reader's order, so the posting list is only read
	// forward
	for _, doc := range docs {
		tfd, err := tfr.Advance(internalIDs[doc], preAlloced.Reset())
		if err != nil {
			return err
		}
		tf := uint64(1)
		if tfd != nil && tfd.ID.Equals(internalIDs[doc]) && tfd.Freq > 0 {
			tf = tfd.Freq
		}
		sourceDocs[doc].Terms = append(sourceDocs[doc].Terms, &search.MLTTermStat{
			Field: key.field, Term: key.term, TF: tf, DF: df, DocCount: docCount,
		})
	}
	return nil
}

// reportBytesRead accounts doc value reads towards the search cost, the way
// the collector does for the doc values of the hits.
func reportBytesRead(ctx context.Context, bytes uint64) {
	if bytes == 0 {
		return
	}
	if fn, ok := ctx.Value(search.SearchIOStatsCallbackKey).(search.SearchIOStatsCallbackFunc); ok {
		fn(bytes)
		search.RecordSearchCost(ctx, search.AddM, bytes)
	}
}

// MergeMLTStats merges what the members of an index alias report for one
// more_like_this node, whatever the order they answer in.
//
// A source document is kept once, whichever member reported it. The df and
// the document count of a term are added up once per member that reported
// the term, so that its idf comes from the members that know it. The tf of
// a like_text term is the largest one reported.
func MergeMLTStats(contributions []*search.MLTStats) *search.MLTStats {
	// a single member answering, as for the like_ids of one document, needs
	// no merge
	var only *search.MLTStats
	answers := 0
	for _, stats := range contributions {
		if stats != nil && len(stats.SourceDocs)+len(stats.Terms) > 0 {
			only = stats
			answers++
		}
	}
	switch answers {
	case 0:
		return &search.MLTStats{}
	case 1:
		return only
	}

	type mergedTerm struct {
		search.MLTTermStat
		// counted is the number of contributions seen when df and the
		// document count were last added, so that each adds them once
		counted int
	}
	docs := make(map[string]*search.MLTSourceDoc)
	terms := make(map[mltTermKey]*mergedTerm)
	for n, stats := range contributions {
		if stats == nil {
			continue
		}
		add := func(st *search.MLTTermStat) {
			key := mltTermKey{st.Field, st.Term}
			merged, ok := terms[key]
			if !ok {
				merged = &mergedTerm{MLTTermStat: search.MLTTermStat{Field: st.Field, Term: st.Term}}
				terms[key] = merged
			}
			merged.TF = max(merged.TF, st.TF)
			if merged.counted != n+1 {
				merged.counted = n + 1
				merged.DF += st.DF
				merged.DocCount += st.DocCount
			}
		}
		for _, st := range stats.Terms {
			add(st)
		}
		for _, doc := range stats.SourceDocs {
			if _, dup := docs[doc.ID]; !dup {
				docs[doc.ID] = doc
			}
			for _, st := range doc.Terms {
				add(st)
			}
		}
	}

	rv := &search.MLTStats{}
	if len(docs) == 0 {
		rv.Terms = make([]*search.MLTTermStat, 0, len(terms))
		for _, merged := range terms {
			rv.Terms = append(rv.Terms, &merged.MLTTermStat)
		}
		return rv
	}
	// like_ids: the documents with their own tf, each term carrying the
	// merged df and document count, so that an enclosing alias can merge
	// this result the same way
	for _, id := range slices.Sorted(maps.Keys(docs)) {
		doc := docs[id]
		out := &search.MLTSourceDoc{ID: id, Terms: make([]*search.MLTTermStat, 0, len(doc.Terms))}
		for _, st := range doc.Terms {
			merged := terms[mltTermKey{st.Field, st.Term}]
			out.Terms = append(out.Terms, &search.MLTTermStat{
				Field: st.Field, Term: st.Term, TF: st.TF, DF: merged.DF, DocCount: merged.DocCount,
			})
		}
		rv.SourceDocs = append(rv.SourceDocs, out)
	}
	return rv
}

// MLTRewriteOptions controls how a more_like_this node is rewritten.
type MLTRewriteOptions struct {
	// BM25 selects the BM25 form of idf for ranking the terms, matching an
	// index whose scoring model is BM25.
	BM25 bool
	// Notes attaches to the generated queries where their terms and
	// boosts came from; set when the rewritten query is returned.
	Notes bool
}

// MLTTermNotes explains a term of a rewritten more_like_this query.
type MLTTermNotes struct {
	// Sources are the source documents the term was found in.
	Sources []string `json:"sources,omitempty"`
	TF      uint64   `json:"tf"`
	DF      uint64   `json:"df"`
	N       uint64   `json:"n"`
	IDF     float64  `json:"idf"`
	Weight  float64  `json:"weight"`
}

// MLTQueryNotes explains the disjunction generated for a more_like_this
// node.
type MLTQueryNotes struct {
	Fields     []string          `json:"fields"`
	LikeIDs    []string          `json:"like_ids,omitempty"`
	LikeText   string            `json:"like_text,omitempty"`
	LikeTexts  map[string]string `json:"like_text_by_field,omitempty"`
	Candidates int               `json:"candidate_terms"`
	Kept       int               `json:"kept_terms"`
	Min        float64           `json:"min"`
	BoostTerms float64           `json:"boost_terms,omitempty"`
}

// mltCandidate is a term the rewrite may keep.
type mltCandidate struct {
	mltTermKey
	tf, df, docCount uint64
	idf, weight      float64
	// sources are the source documents the term was found in, for the notes
	sources []string
}

// mltCandidates flattens the statistics into one candidate per field and
// term. The frequencies of a term across the source documents are added
// up; df and the document count are the same in every source document of
// one contribution, and are kept as first reported.
func mltCandidates(stats *search.MLTStats, withSources bool) []mltCandidate {
	if stats == nil {
		return nil
	}
	size := len(stats.Terms)
	for _, doc := range stats.SourceDocs {
		size += len(doc.Terms)
	}
	rv := make([]mltCandidate, 0, size)
	byKey := make(map[mltTermKey]int, size)
	add := func(st *search.MLTTermStat, source string) {
		key := mltTermKey{st.Field, st.Term}
		i, ok := byKey[key]
		if !ok {
			i = len(rv)
			byKey[key] = i
			rv = append(rv, mltCandidate{mltTermKey: key, df: st.DF, docCount: st.DocCount})
		}
		rv[i].tf += st.TF
		if withSources && source != "" {
			rv[i].sources = append(rv[i].sources, source)
		}
	}
	for _, doc := range stats.SourceDocs {
		for _, st := range doc.Terms {
			add(st, doc.ID)
		}
	}
	for _, st := range stats.Terms {
		add(st, "")
	}
	return rv
}

// Rewrite turns the collected statistics into the equivalent query built
// from standard query types: a disjunction of the top MaxQueryTerms terms
// by tf*idf, each boosted by its relative weight when BoostTerms is set,
// with the source documents in a must_not clause. It is a match_none query
// when no term qualifies.
//
// A query that was not validated is rewritten leniently: thresholds below
// zero are ignored and a MaxQueryTerms of zero or less means the default.
func (q *MoreLikeThisQuery) Rewrite(stats *search.MLTStats, opts MLTRewriteOptions) Query {
	candidates := mltCandidates(stats, opts.Notes)
	numCandidates := len(candidates)
	minTermFreq, minDocFreq := uint64(max(q.MinTermFreq, 0)), uint64(max(q.MinDocFreq, 0))
	kept := candidates[:0]
	for _, c := range candidates {
		if c.df == 0 || c.tf < minTermFreq || c.df < minDocFreq {
			continue
		}
		// the idf of the index's scoring model, so that the terms are
		// ranked the way they will be scored
		c.idf = scorer.IDF(opts.BM25, c.docCount, c.df)
		c.weight = float64(c.tf) * c.idf
		kept = append(kept, c)
	}
	if len(kept) == 0 {
		return NewMatchNoneQuery()
	}
	slices.SortFunc(kept, func(a, b mltCandidate) int {
		return cmp.Or(cmp.Compare(b.weight, a.weight), cmp.Compare(a.field, b.field), cmp.Compare(a.term, b.term))
	})
	maxTerms := q.MaxQueryTerms
	if maxTerms <= 0 {
		maxTerms = DefaultMoreLikeThisMaxQueryTerms
	}
	if len(kept) > maxTerms {
		kept = kept[:maxTerms]
	}

	queryBoost := q.BoostVal.Value()
	bestWeight := kept[0].weight
	disjunction := NewDisjunctionQuery(nil)
	for _, c := range kept {
		tq := NewTermQuery(c.term)
		tq.SetField(c.field)
		boost := queryBoost
		if q.BoostTerms > 0 && bestWeight > 0 {
			boost *= q.BoostTerms * c.weight / bestWeight
		}
		if boost != 1 {
			tq.SetBoost(boost)
		}
		if opts.Notes {
			notes, _ := util.MarshalJSON(&MLTTermNotes{
				Sources: c.sources,
				TF:      c.tf,
				DF:      c.df,
				N:       c.docCount,
				IDF:     c.idf,
				Weight:  c.weight,
			})
			tq.Notes = Notes(notes)
		}
		disjunction.AddQuery(tq)
	}
	minMatch := q.Min.resolve(len(kept))
	disjunction.SetMin(minMatch)
	if opts.Notes {
		notes, _ := util.MarshalJSON(&MLTQueryNotes{
			Fields:     q.ComparedFields(),
			LikeIDs:    q.LikeIDs,
			LikeText:   q.LikeText,
			LikeTexts:  q.LikeTextByField,
			Candidates: numCandidates,
			Kept:       len(kept),
			Min:        minMatch,
			BoostTerms: q.BoostTerms,
		})
		disjunction.Notes = Notes(notes)
	}

	if len(q.LikeIDs) == 0 {
		return disjunction
	}
	return NewBooleanQuery([]Query{disjunction}, nil, []Query{NewDocIDQuery(q.LikeIDs)})
}

// moreLikeThisFields is the query with its fields and JSON tags, without
// its methods.
type moreLikeThisFields MoreLikeThisQuery

// moreLikeThisJSON is the wire shape of the node under the "more_like_this"
// key; like_text is kept raw since it is a string or an object.
type moreLikeThisJSON struct {
	moreLikeThisFields
	LikeText json.RawMessage `json:"like_text,omitempty"`
}

func (q *MoreLikeThisQuery) MarshalJSON() ([]byte, error) {
	inner := moreLikeThisJSON{moreLikeThisFields: moreLikeThisFields(*q)}
	var err error
	switch {
	case len(q.LikeTextByField) > 0:
		inner.LikeText, err = util.MarshalJSON(q.LikeTextByField)
	case q.LikeText != "":
		inner.LikeText, err = util.MarshalJSON(q.LikeText)
	}
	if err != nil {
		return nil, err
	}
	return util.MarshalJSON(map[string]*moreLikeThisJSON{
		"more_like_this": &inner,
	})
}

func (q *MoreLikeThisQuery) UnmarshalJSON(data []byte) error {
	// the thresholds not given keep their defaults
	inner := moreLikeThisJSON{moreLikeThisFields: moreLikeThisFields(*NewMoreLikeThisQuery(nil, nil))}
	tmp := struct {
		MLT *moreLikeThisJSON `json:"more_like_this"`
	}{MLT: &inner}
	if err := util.UnmarshalJSON(data, &tmp); err != nil {
		return err
	}
	if tmp.MLT == nil {
		return fmt.Errorf("more_like_this must be an object")
	}
	rv := MoreLikeThisQuery(inner.moreLikeThisFields)
	if likeText := bytes.TrimSpace(inner.LikeText); len(likeText) > 0 && string(likeText) != "null" {
		if likeText[0] == '{' {
			if err := util.UnmarshalJSON(likeText, &rv.LikeTextByField); err != nil {
				return fmt.Errorf("more_like_this like_text: %v", err)
			}
		} else if err := util.UnmarshalJSON(likeText, &rv.LikeText); err != nil {
			return fmt.Errorf("more_like_this like_text must be a string or an object keyed by field: %v", err)
		}
	}
	*q = rv
	return nil
}
