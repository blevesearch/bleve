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

//go:build vectors
// +build vectors

package bleve

import (
	"context"
	"fmt"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/collector"
	"github.com/blevesearch/bleve/v2/search/query"
	index "github.com/blevesearch/bleve_index_api"
)

// kNN pre-filtering on nested (hierarchical) indexes
//
// In a nested index every element of a nested array is indexed as a document
// of its own, a descendant of the document holding the array. A vector lives in
// the document of its own nested object, whereas the documents a pre-filter
// matches can be anywhere in the hierarchy: in the vector's own object, in an
// ancestor, in a sibling array or in a descendant. The vector index only looks
// at the eligible documents that hold vectors, so the filter hits have to be
// mapped onto the vector field's level first.
//
// A vector V is eligible when the filter matches in V's context: the document
// with every nested array on V's path reduced to the element V belongs to, that
// is V's own object, its ancestors, and all the other arrays hanging off them.
// For a filter clause on fields at nested path P, a hit X belongs to V's
// context when X and V have the same ancestor at the deepest nested level that P
// and V's path share, which is the level a nested conjunction of the two would
// join at. For a vector in company.departments.employees:
//
//	company.tier                         joins at the root: every employee of the company
//	company.departments.name             joins at the department: its employees
//	company.departments.projects.status  joins at the department: its employees
//	company.locations.country            joins at the root: every employee of the company
//	company.departments.employees.role   joins at the employee: the employee itself
//
// and for a vector at the root, a hit anywhere in the document makes it eligible.
//
// A conjunction, disjunction or boolean query whose clauses are at different
// nested levels is evaluated clause by clause in V's context when its clauses
// join at a level on V's path (an ancestor of V, or V itself). Otherwise the
// clauses have to co-occur in a nested object that is not on V's path, e.g. a
// department and one of its projects for a vector in company.locations, so the
// query is run as a whole, as a nested conjunction, and its hits are mapped
// onto V's level.

// nestedKNNFilter computes the eligible documents of a kNN pre-filter on a
// nested index.
type nestedKNNFilter struct {
	ctx    context.Context
	reader index.IndexReader
	nr     index.NestedReader
	m      mapping.IndexMapping
	nm     mapping.NestedMapping
	// the kNN vector field and its nested level
	field string
	level int
	// reusable buffers for ancestor chains
	hitAncestors  []index.AncestorID
	scanAncestors []index.AncestorID
	scanID        index.IndexInternalID
	// every document at or above the vector field's level, built when first needed
	all *roaring64.Bitmap
}

// newNestedKNNFilter returns nil when the filter hits can be used as they are:
// the index has no nested mappings, or every field of the filter is in the
// vector field's own nested object, so the filter only matches documents at
// the vector field's level.
func newNestedKNNFilter(ctx context.Context, reader index.IndexReader, m mapping.IndexMapping,
	field string, filter query.Query) (*nestedKNNFilter, error) {
	nm, ok := m.(mapping.NestedMapping)
	if !ok || nm.CountNested() == 0 {
		return nil, nil
	}
	nr, ok := reader.(index.NestedReader)
	if !ok {
		return nil, nil
	}
	rv := &nestedKNNFilter{
		ctx:    ctx,
		reader: reader,
		nr:     nr,
		m:      m,
		nm:     nm,
		field:  field,
	}
	fs := search.NewFieldSet()
	fs.AddField(field)
	_, rv.level = rv.levels(fs)
	fs, err := query.ExtractFields(filter, m, fs)
	if err != nil {
		return nil, err
	}
	if common, max := rv.levels(fs); common == max && max == rv.level {
		return nil, nil
	}
	return rv, nil
}

// levels returns the deepest nested level shared by all the fields and the
// deepest nested level of any of them. _all and _id are root level fields.
func (f *nestedKNNFilter) levels(fs search.FieldSet) (common, max int) {
	common, max = f.nm.NestedDepth(fs)
	if fs.HasAll() || fs.HasID() {
		common = 0
	}
	return common, max
}

// EligibleSelector evaluates the filter and returns a selector with the
// eligible documents, or nil if there are none.
func (f *nestedKNNFilter) EligibleSelector(filter query.Query) (index.EligibleDocumentSelector, error) {
	vr, ok := f.reader.(index.VectorIndexReader)
	if !ok {
		return nil, fmt.Errorf("reader is not a VectorIndexReader")
	}
	eligible, err := f.eval(filter)
	if err != nil {
		return nil, err
	}
	if eligible.IsEmpty() {
		return nil, nil
	}
	selector := vr.NewEligibleDocumentSelector()
	var id index.IndexInternalID
	it := eligible.Iterator()
	for it.HasNext() {
		id = index.NewIndexInternalID(id, it.Next())
		if err := selector.AddEligibleDocumentMatch(id); err != nil {
			return nil, err
		}
	}
	return selector, nil
}

// eval returns the documents at the vector field's level (or above it, for
// arrays indexed without a nested document of their own) in whose context q
// matches. The caller owns the returned bitmap.
func (f *nestedKNNFilter) eval(q query.Query) (*roaring64.Bitmap, error) {
	switch q := q.(type) {
	case *query.MatchAllQuery:
		return f.everything()
	case *query.MatchNoneQuery:
		return roaring64.New(), nil
	case *query.QueryStringQuery:
		parsed, err := q.Parse()
		if err != nil {
			return nil, err
		}
		return f.eval(parsed)
	case *query.BooleanQuery:
		if q.Must == nil && q.Should == nil && q.Filter == nil {
			// must_not alone matches every other document, at every
			// level, so it is evaluated as a complement in V's context
			return f.boolean(q)
		}
	}

	fs, err := query.ExtractFields(q, f.m, nil)
	if err != nil {
		return nil, err
	}
	if fs == nil {
		fs = search.NewFieldSet()
	}
	common, max := f.levels(fs)
	fs.AddField(f.field)
	// the level at which q's hits join the vector field
	join, _ := f.levels(fs)

	if common < max {
		// the clauses of q are at different nested levels
		switch q := q.(type) {
		case *query.DisjunctionQuery:
			if q.Min <= 1 {
				return f.union(q.Disjuncts)
			}
		case *query.ConjunctionQuery:
			if join == common {
				return f.intersection(q.Conjuncts)
			}
		case *query.BooleanQuery:
			if join == common {
				return f.boolean(q)
			}
		}
	}
	return f.hits(q, join)
}

func (f *nestedKNNFilter) union(qs []query.Query) (*roaring64.Bitmap, error) {
	rv := roaring64.New()
	for _, q := range qs {
		bm, err := f.eval(q)
		if err != nil {
			return nil, err
		}
		rv.Or(bm)
	}
	return rv, nil
}

func (f *nestedKNNFilter) intersection(qs []query.Query) (*roaring64.Bitmap, error) {
	var rv *roaring64.Bitmap
	for _, q := range qs {
		bm, err := f.eval(q)
		if err != nil {
			return nil, err
		}
		if rv == nil {
			rv = bm
		} else {
			rv.And(bm)
		}
		if rv.IsEmpty() {
			break
		}
	}
	if rv == nil {
		rv = roaring64.New()
	}
	return rv, nil
}

// boolean follows the boolean searcher: should is required when there is no
// must, or when its min is above zero, and must_not alone matches everything else.
func (f *nestedKNNFilter) boolean(q *query.BooleanQuery) (*roaring64.Bitmap, error) {
	var required []query.Query
	if q.Must != nil {
		required = append(required, q.Must)
	}
	if q.Should != nil {
		if d, ok := q.Should.(*query.DisjunctionQuery); q.Must == nil || (ok && d.Min > 0) {
			required = append(required, q.Should)
		}
	}
	if q.Filter != nil {
		required = append(required, q.Filter)
	}
	var rv *roaring64.Bitmap
	var err error
	switch {
	case len(required) > 0:
		rv, err = f.intersection(required)
	case q.MustNot != nil:
		rv, err = f.everything()
	default:
		rv = roaring64.New()
	}
	if err != nil {
		return nil, err
	}
	if q.MustNot != nil && !rv.IsEmpty() {
		excluded, err := f.eval(q.MustNot)
		if err != nil {
			return nil, err
		}
		rv.AndNot(excluded)
	}
	return rv, nil
}

// everything returns every document at or above the vector field's level.
func (f *nestedKNNFilter) everything() (*roaring64.Bitmap, error) {
	if f.all == nil {
		all, err := f.hits(query.NewMatchAllQuery(), 0)
		if err != nil {
			return nil, err
		}
		f.all = all
	}
	return f.all.Clone(), nil
}

// hits runs q and maps each hit onto the documents in the subtree of the hit's
// ancestor at the join level.
func (f *nestedKNNFilter) hits(q query.Query, join int) (rv *roaring64.Bitmap, err error) {
	s, err := q.Searcher(f.ctx, f.reader, f.m, search.SearcherOptions{Score: "none"})
	if err != nil {
		return nil, err
	}
	defer func() {
		if cerr := s.Close(); err == nil && cerr != nil {
			err = cerr
		}
	}()
	sctx := &search.SearchContext{
		DocumentMatchPool: search.NewDocumentMatchPool(s.DocumentMatchPoolSize(), 0),
		IndexReader:       f.reader,
	}
	rv = roaring64.New()
	var anchor, prevAnchor uint64
	var havePrev bool
	for n := uint64(0); ; n++ {
		if n%collector.CheckDoneEvery == 0 {
			select {
			case <-f.ctx.Done():
				return nil, f.ctx.Err()
			default:
			}
		}
		dm, err := s.Next(sctx)
		if err != nil {
			return nil, err
		}
		if dm == nil {
			break
		}
		f.hitAncestors, err = f.nr.Ancestors(dm.IndexInternalID, f.hitAncestors[:0])
		if err != nil {
			return nil, err
		}
		docNum := dm.IndexInternalID.Value()
		sctx.DocumentMatchPool.Put(dm)
		// the hit's ancestor at the join level; a hit above the join level (an
		// array indexed without nested documents) is its own anchor
		level := min(join, len(f.hitAncestors)-1)
		anchor = docNum
		if level >= 0 {
			anchor = uint64(f.hitAncestors[len(f.hitAncestors)-1-level])
		} else {
			level = 0
		}
		// hits come in doc number order and subtrees are contiguous,
		// so hits sharing an anchor are consecutive
		if havePrev && anchor == prevAnchor {
			continue
		}
		prevAnchor, havePrev = anchor, true
		err = f.addSubtree(anchor, level, rv)
		if err != nil {
			return nil, err
		}
	}
	return rv, nil
}

// addSubtree adds the anchor, which is at the given level, and its descendants
// down to the vector field's level. Descendants above the vector field's level
// are added because they hold the vectors of arrays that were indexed without
// nested documents; documents that hold no vectors of the field are ignored
// by the vector index. Nested documents are stored in preorder, so the subtree
// is the run of documents right after the anchor.
func (f *nestedKNNFilter) addSubtree(anchor uint64, level int, rv *roaring64.Bitmap) error {
	rv.Add(anchor)
	if level >= f.level {
		return nil
	}
	for docNum := anchor + 1; ; docNum++ {
		f.scanID = index.NewIndexInternalID(f.scanID, docNum)
		var err error
		f.scanAncestors, err = f.nr.Ancestors(f.scanID, f.scanAncestors[:0])
		if err != nil {
			return err
		}
		depth := len(f.scanAncestors) - 1
		if depth <= level || uint64(f.scanAncestors[depth-level]) != anchor {
			// past the end of the subtree
			return nil
		}
		if depth <= f.level {
			rv.Add(docNum)
		}
	}
}
