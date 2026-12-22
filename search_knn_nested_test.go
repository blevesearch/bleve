//  Copyright (c) 2026 Couchbase, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/blevesearch/bleve/v2/analysis/analyzer/keyword"
	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/search/query"
	index "github.com/blevesearch/bleve_index_api"
)

// Test data for pre-filtered kNN on hierarchical (nested) indexes:
//
//	company{id, tier, embedding,
//	        departments[]{name, budget, employees[]{name, role, embedding}, projects[]{title, status, embedding}},
//	        locations[]{city, country, embedding}}

const (
	hnDims = 4
	hnE    = "company.departments.employees"
	hnP    = "company.departments.projects"
	hnL    = "company.locations"
	hnD    = "company.departments"
)

type hnEmployee struct {
	name, role string
	vec        []float32
}

type hnProject struct {
	title, status string
	vec           []float32
}

type hnDepartment struct {
	name     string
	budget   float64
	employee []*hnEmployee
	project  []*hnProject
}

type hnLocation struct {
	city, country string
	vec           []float32
}

type hnCompany struct {
	id, tier string
	vec      []float32
	dept     []*hnDepartment
	loc      []*hnLocation
}

// hnCtx is the context of one vector: the vector's own object and its ancestors.
type hnCtx struct {
	c *hnCompany
	d *hnDepartment
	e *hnEmployee
	p *hnProject
	l *hnLocation
}

type hnSlot struct {
	ctx hnCtx
	vec []float32
}

func hnVecJSON(v []float32) []interface{} {
	rv := make([]interface{}, len(v))
	for i, f := range v {
		rv[i] = float64(f)
	}
	return rv
}

func (c *hnCompany) doc() map[string]interface{} {
	depts := make([]interface{}, 0, len(c.dept))
	for _, d := range c.dept {
		emps := make([]interface{}, 0, len(d.employee))
		for _, e := range d.employee {
			emps = append(emps, map[string]interface{}{"name": e.name, "role": e.role, "embedding": hnVecJSON(e.vec)})
		}
		projs := make([]interface{}, 0, len(d.project))
		for _, p := range d.project {
			projs = append(projs, map[string]interface{}{"title": p.title, "status": p.status, "embedding": hnVecJSON(p.vec)})
		}
		depts = append(depts, map[string]interface{}{"name": d.name, "budget": d.budget, "employees": emps, "projects": projs})
	}
	locs := make([]interface{}, 0, len(c.loc))
	for _, l := range c.loc {
		locs = append(locs, map[string]interface{}{"city": l.city, "country": l.country, "embedding": hnVecJSON(l.vec)})
	}
	return map[string]interface{}{
		"company": map[string]interface{}{
			"id": c.id, "tier": c.tier, "embedding": hnVecJSON(c.vec),
			"departments": depts, "locations": locs,
		},
	}
}

func (c *hnCompany) employees() []*hnEmployee {
	var rv []*hnEmployee
	for _, d := range c.dept {
		rv = append(rv, d.employee...)
	}
	return rv
}

func (c *hnCompany) projects() []*hnProject {
	var rv []*hnProject
	for _, d := range c.dept {
		rv = append(rv, d.project...)
	}
	return rv
}

// slots returns every vector of the given field in the company, with its context.
func (c *hnCompany) slots(field string) []hnSlot {
	var rv []hnSlot
	switch field {
	case "company.embedding":
		rv = append(rv, hnSlot{hnCtx{c: c}, c.vec})
	case hnE + ".embedding":
		for _, d := range c.dept {
			for _, e := range d.employee {
				rv = append(rv, hnSlot{hnCtx{c: c, d: d, e: e}, e.vec})
			}
		}
	case hnP + ".embedding":
		for _, d := range c.dept {
			for _, p := range d.project {
				rv = append(rv, hnSlot{hnCtx{c: c, d: d, p: p}, p.vec})
			}
		}
	case hnL + ".embedding":
		for _, l := range c.loc {
			rv = append(rv, hnSlot{hnCtx{c: c, l: l}, l.vec})
		}
	}
	return rv
}

func hnGenerate(n int) []*hnCompany {
	rng := rand.New(rand.NewSource(42))
	pick := func(s []string) string { return s[rng.Intn(len(s))] }
	vec := func() []float32 {
		v := make([]float32, hnDims)
		for i := range v {
			v[i] = float32(rng.Intn(201)-100) / 100
		}
		return v
	}
	rv := make([]*hnCompany, 0, n)
	for i := 0; i < n; i++ {
		c := &hnCompany{id: fmt.Sprintf("co_%03d", i), tier: pick([]string{"gold", "silver", "bronze"}), vec: vec()}
		for j := rng.Intn(4); j > 0; j-- {
			d := &hnDepartment{name: pick([]string{"eng", "sales", "hr"}), budget: float64(50000 + 10000*rng.Intn(6))}
			for k := rng.Intn(4); k > 0; k-- {
				d.employee = append(d.employee, &hnEmployee{
					name: pick([]string{"alice", "bob", "carol", "dave"}),
					role: pick([]string{"manager", "engineer", "analyst"}), vec: vec()})
			}
			for k := rng.Intn(3); k > 0; k-- {
				d.project = append(d.project, &hnProject{title: pick([]string{"apollo", "gemini"}),
					status: pick([]string{"active", "done"}), vec: vec()})
			}
			c.dept = append(c.dept, d)
		}
		for j := rng.Intn(3); j > 0; j-- {
			c.loc = append(c.loc, &hnLocation{city: pick([]string{"paris", "london", "nyc"}),
				country: pick([]string{"france", "uk", "us"}), vec: vec()})
		}
		rv = append(rv, c)
	}
	return rv
}

func hnMapping(nested bool) mapping.IndexMapping {
	newDM := func() *mapping.DocumentMapping {
		if nested {
			return mapping.NewNestedDocumentMapping()
		}
		return mapping.NewDocumentMapping()
	}
	kw := func() *mapping.FieldMapping {
		fm := mapping.NewTextFieldMapping()
		fm.Analyzer = keyword.Name
		return fm
	}
	vec := func() *mapping.FieldMapping {
		fm := mapping.NewVectorFieldMapping()
		fm.Dims = hnDims
		fm.Similarity = index.InnerProduct
		return fm
	}
	emp := newDM()
	emp.AddFieldMappingsAt("name", kw())
	emp.AddFieldMappingsAt("role", kw())
	emp.AddFieldMappingsAt("embedding", vec())
	proj := newDM()
	proj.AddFieldMappingsAt("title", kw())
	proj.AddFieldMappingsAt("status", kw())
	proj.AddFieldMappingsAt("embedding", vec())
	dept := newDM()
	dept.AddFieldMappingsAt("name", kw())
	dept.AddFieldMappingsAt("budget", mapping.NewNumericFieldMapping())
	dept.AddSubDocumentMapping("employees", emp)
	dept.AddSubDocumentMapping("projects", proj)
	loc := newDM()
	loc.AddFieldMappingsAt("city", kw())
	loc.AddFieldMappingsAt("country", kw())
	loc.AddFieldMappingsAt("embedding", vec())
	company := mapping.NewDocumentMapping()
	company.AddFieldMappingsAt("id", kw())
	company.AddFieldMappingsAt("tier", kw())
	company.AddFieldMappingsAt("embedding", vec())
	company.AddSubDocumentMapping("departments", dept)
	company.AddSubDocumentMapping("locations", loc)
	im := NewIndexMapping()
	im.DefaultMapping.AddSubDocumentMapping("company", company)
	return im
}

func hnTerm(field, val string) query.Query {
	q := query.NewTermQuery(val)
	q.SetField(field)
	return q
}

type hnScenario struct {
	name   string
	field  string
	filter func() query.Query
	// flat: a document is eligible if the filter matches it anywhere
	flat func(c *hnCompany) bool
	// nested: a vector is eligible if the filter matches the vector's own
	// object, its ancestors, or (for sibling arrays) objects that share the
	// nested ancestor with it
	nested func(x hnCtx) bool
}

func hnScenarios() []hnScenario {
	anyEmp := func(c *hnCompany, f func(e *hnEmployee) bool) bool {
		for _, e := range c.employees() {
			if f(e) {
				return true
			}
		}
		return false
	}
	anyDept := func(c *hnCompany, f func(d *hnDepartment) bool) bool {
		for _, d := range c.dept {
			if f(d) {
				return true
			}
		}
		return false
	}
	anyProj := func(ps []*hnProject, f func(p *hnProject) bool) bool {
		for _, p := range ps {
			if f(p) {
				return true
			}
		}
		return false
	}
	anyLoc := func(c *hnCompany, f func(l *hnLocation) bool) bool {
		for _, l := range c.loc {
			if f(l) {
				return true
			}
		}
		return false
	}
	isMgr := func(e *hnEmployee) bool { return e.role == "manager" }
	isMgrAlice := func(e *hnEmployee) bool { return e.role == "manager" && e.name == "alice" }
	isActive := func(p *hnProject) bool { return p.status == "active" }
	isFrance := func(l *hnLocation) bool { return l.country == "france" }
	deptIs := func(n string) func(d *hnDepartment) bool { return func(d *hnDepartment) bool { return d.name == n } }

	return []hnScenario{
		{"no filter", hnE + ".embedding", nil,
			func(c *hnCompany) bool { return true },
			func(x hnCtx) bool { return true }},
		{"same object", hnE + ".embedding",
			func() query.Query { return hnTerm(hnE+".role", "manager") },
			func(c *hnCompany) bool { return anyEmp(c, isMgr) },
			func(x hnCtx) bool { return isMgr(x.e) }},
		{"same object AND", hnE + ".embedding",
			func() query.Query {
				return query.NewConjunctionQuery([]query.Query{hnTerm(hnE+".role", "manager"), hnTerm(hnE+".name", "alice")})
			},
			func(c *hnCompany) bool {
				return anyEmp(c, isMgr) && anyEmp(c, func(e *hnEmployee) bool { return e.name == "alice" })
			},
			func(x hnCtx) bool { return isMgrAlice(x.e) }},
		{"root", hnE + ".embedding",
			func() query.Query { return hnTerm("company.tier", "gold") },
			func(c *hnCompany) bool { return c.tier == "gold" },
			func(x hnCtx) bool { return x.c.tier == "gold" }},
		{"parent", hnE + ".embedding",
			func() query.Query { return hnTerm(hnD+".name", "eng") },
			func(c *hnCompany) bool { return anyDept(c, deptIs("eng")) },
			func(x hnCtx) bool { return x.d.name == "eng" }},
		{"parent numeric", hnE + ".embedding",
			func() query.Query {
				min, incl := 90000.0, true
				q := query.NewNumericRangeInclusiveQuery(&min, nil, &incl, nil)
				q.SetField(hnD + ".budget")
				return q
			},
			func(c *hnCompany) bool { return anyDept(c, func(d *hnDepartment) bool { return d.budget >= 90000 }) },
			func(x hnCtx) bool { return x.d.budget >= 90000 }},
		{"sibling in same parent", hnE + ".embedding",
			func() query.Query { return hnTerm(hnP+".status", "active") },
			func(c *hnCompany) bool { return anyProj(c.projects(), isActive) },
			func(x hnCtx) bool { return anyProj(x.d.project, isActive) }},
		{"sibling joined at root", hnE + ".embedding",
			func() query.Query { return hnTerm(hnL+".country", "france") },
			func(c *hnCompany) bool { return anyLoc(c, isFrance) },
			func(x hnCtx) bool { return anyLoc(x.c, isFrance) }},
		{"cross-level AND", hnE + ".embedding",
			func() query.Query {
				return query.NewConjunctionQuery([]query.Query{hnTerm("company.tier", "gold"), hnTerm(hnE+".role", "manager")})
			},
			func(c *hnCompany) bool { return c.tier == "gold" && anyEmp(c, isMgr) },
			func(x hnCtx) bool { return x.c.tier == "gold" && isMgr(x.e) }},
		{"cross-level OR", hnE + ".embedding",
			func() query.Query {
				return query.NewDisjunctionQuery([]query.Query{hnTerm("company.tier", "gold"), hnTerm(hnE+".role", "manager")})
			},
			func(c *hnCompany) bool { return c.tier == "gold" || anyEmp(c, isMgr) },
			func(x hnCtx) bool { return x.c.tier == "gold" || isMgr(x.e) }},
		{"child filter, root vector", "company.embedding",
			func() query.Query { return hnTerm(hnE+".role", "manager") },
			func(c *hnCompany) bool { return anyEmp(c, isMgr) },
			func(x hnCtx) bool { return anyEmp(x.c, isMgr) }},
		{"child AND on one object, root vector", "company.embedding",
			func() query.Query {
				return query.NewConjunctionQuery([]query.Query{hnTerm(hnE+".role", "manager"), hnTerm(hnE+".name", "alice")})
			},
			func(c *hnCompany) bool {
				return anyEmp(c, isMgr) && anyEmp(c, func(e *hnEmployee) bool { return e.name == "alice" })
			},
			func(x hnCtx) bool { return anyEmp(x.c, isMgrAlice) }},
		{"parent, projects vector", hnP + ".embedding",
			func() query.Query { return hnTerm(hnD+".name", "sales") },
			func(c *hnCompany) bool { return anyDept(c, deptIs("sales")) },
			func(x hnCtx) bool { return x.d.name == "sales" }},
		{"parent AND same object", hnE + ".embedding",
			func() query.Query {
				return query.NewConjunctionQuery([]query.Query{hnTerm(hnD+".name", "sales"), hnTerm(hnE+".role", "manager")})
			},
			func(c *hnCompany) bool { return anyDept(c, deptIs("sales")) && anyEmp(c, isMgr) },
			func(x hnCtx) bool { return x.d.name == "sales" && isMgr(x.e) }},
		{"cousin AND joined below root, locations vector", hnL + ".embedding",
			func() query.Query {
				return query.NewConjunctionQuery([]query.Query{hnTerm(hnD+".name", "eng"), hnTerm(hnP+".status", "active")})
			},
			func(c *hnCompany) bool { return anyDept(c, deptIs("eng")) && anyProj(c.projects(), isActive) },
			func(x hnCtx) bool {
				return anyDept(x.c, func(d *hnDepartment) bool { return d.name == "eng" && anyProj(d.project, isActive) })
			}},
		{"sibling OR", hnE + ".embedding",
			func() query.Query {
				return query.NewDisjunctionQuery([]query.Query{hnTerm(hnP+".status", "active"), hnTerm(hnL+".country", "france")})
			},
			func(c *hnCompany) bool { return anyProj(c.projects(), isActive) || anyLoc(c, isFrance) },
			func(x hnCtx) bool { return anyProj(x.d.project, isActive) || anyLoc(x.c, isFrance) }},
		{"boolean must + must_not across levels", hnE + ".embedding",
			func() query.Query {
				return query.NewBooleanQuery([]query.Query{hnTerm(hnE+".role", "manager")}, nil,
					[]query.Query{hnTerm("company.tier", "gold")})
			},
			func(c *hnCompany) bool { return anyEmp(c, isMgr) && c.tier != "gold" },
			func(x hnCtx) bool { return isMgr(x.e) && x.c.tier != "gold" }},
		{"boolean must_not only, parent", hnE + ".embedding",
			func() query.Query {
				return query.NewBooleanQuery(nil, nil, []query.Query{hnTerm(hnD+".name", "eng")})
			},
			func(c *hnCompany) bool { return !anyDept(c, deptIs("eng")) },
			func(x hnCtx) bool { return x.d.name != "eng" }},
		{"query string across levels", hnE + ".embedding",
			func() query.Query {
				return query.NewQueryStringQuery("+company.tier:gold +company.departments.employees.role:manager")
			},
			func(c *hnCompany) bool { return c.tier == "gold" && anyEmp(c, isMgr) },
			func(x hnCtx) bool { return x.c.tier == "gold" && isMgr(x.e) }},
	}
}

func hnDot(a, b []float32) float64 {
	var rv float32
	for i := range a {
		rv += a[i] * b[i]
	}
	return float64(rv)
}

// hnExpected returns docID -> score of the best eligible vector, for every
// company that has at least one eligible vector.
func hnExpected(companies []*hnCompany, s hnScenario, nested bool, q []float32) map[string]float64 {
	rv := make(map[string]float64)
	for _, c := range companies {
		var eligible [][]float32
		for _, sl := range c.slots(s.field) {
			if (nested && s.nested(sl.ctx)) || (!nested && s.flat(c)) {
				eligible = append(eligible, sl.vec)
			}
		}
		if len(eligible) == 0 {
			continue
		}
		best := math.Inf(-1)
		for _, v := range eligible {
			best = math.Max(best, hnDot(q, v))
		}
		rv[c.id] = best
	}
	return rv
}

func hnDiff(expected, got map[string]float64) string {
	var ids []string
	for id := range expected {
		ids = append(ids, id)
	}
	for id := range got {
		if _, ok := expected[id]; !ok {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	var rv string
	for _, id := range ids {
		e, eok := expected[id]
		g, gok := got[id]
		switch {
		case eok && !gok:
			rv += fmt.Sprintf("\n  missing %s (expected score %.4f)", id, e)
		case !eok && gok:
			rv += fmt.Sprintf("\n  unexpected %s (score %.4f)", id, g)
		case math.Abs(e-g) > 1e-3:
			rv += fmt.Sprintf("\n  %s: expected score %.4f, got %.4f", id, e, g)
		}
	}
	return rv
}

// TestHierarchicalNestedKNNPreFilter checks that a kNN pre-filter on a nested
// index restricts the candidate vectors to those whose own nested object,
// ancestors or related sibling objects satisfy the filter, whatever level the
// filter and the vector field are at. A flat index with the same documents
// is checked against document level semantics.
func TestHierarchicalNestedKNNPreFilter(t *testing.T) {
	companies := hnGenerate(60)
	rng := rand.New(rand.NewSource(7))
	var qvecs [][]float32
	for i := 0; i < 3; i++ {
		v := make([]float32, hnDims)
		for j := range v {
			v[j] = float32(rng.Intn(201)-100) / 100
		}
		qvecs = append(qvecs, v)
	}

	for _, nested := range []bool{false, true} {
		name := "flat"
		if nested {
			name = "nested"
		}
		t.Run(name, func(t *testing.T) {
			tmpIndexPath := createTmpIndexPath(t)
			defer cleanupTmpIndexPath(t, tmpIndexPath)

			idx, err := New(tmpIndexPath, hnMapping(nested))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := idx.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			// index in a few batches, so that the documents span several segments
			for start := 0; start < len(companies); start += 20 {
				batch := idx.NewBatch()
				for _, c := range companies[start:min(start+20, len(companies))] {
					if err := batch.Index(c.id, c.doc()); err != nil {
						t.Fatal(err)
					}
				}
				if err := idx.Batch(batch); err != nil {
					t.Fatal(err)
				}
			}

			for _, s := range hnScenarios() {
				t.Run(s.name, func(t *testing.T) {
					for qi, q := range qvecs {
						req := NewSearchRequest(query.NewMatchNoneQuery())
						if s.filter == nil {
							req.AddKNN(s.field, q, int64(len(companies)), 1.0)
						} else {
							req.AddKNNWithFilter(s.field, q, int64(len(companies)), 1.0, s.filter())
						}
						req.Size = len(companies)
						res, err := idx.Search(req)
						if err != nil {
							t.Fatal(err)
						}
						got := make(map[string]float64, len(res.Hits))
						for _, h := range res.Hits {
							got[h.ID] = h.Score
						}
						expected := hnExpected(companies, s, nested, q)
						if len(expected) == 0 {
							t.Fatalf("q%d: test data has no eligible documents", qi)
						}
						if d := hnDiff(expected, got); d != "" {
							t.Errorf("q%d: %d hits, expected %d:%s", qi, len(got), len(expected), d)
						}
					}
				})
			}
		})
	}
}
