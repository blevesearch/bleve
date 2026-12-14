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

package bleve

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/util"
)

const reqSimple = `{"query":{"match":"quick brown fox","field":"title"},"size":10}`

const reqTypical = `{
 "query":{"query":"+title:couchbase description:search -status:archived"},
 "size":20,"from":40,
 "fields":["title","description","updated","category"],
 "highlight":{"style":"html","fields":["title","description"]},
 "facets":{
  "categories":{"field":"category","size":10},
  "updated":{"field":"updated","size":3,"date_ranges":[
    {"name":"old","end":"2020-01-01T00:00:00Z"},
    {"name":"recent","start":"2020-01-01T00:00:00Z","end":"2025-01-01T00:00:00Z"},
    {"name":"new","start":"2025-01-01T00:00:00Z"}]},
  "price":{"field":"price","size":3,"numeric_ranges":[
    {"name":"cheap","max":10},{"name":"mid","min":10,"max":100},{"name":"pricey","min":100}]}
 },
 "sort":["-_score","updated",{"by":"field","field":"price","desc":true,"type":"number"}],
 "includeLocations":false
}`

func boolLeaf(i int) string {
	switch i % 7 {
	case 0:
		return fmt.Sprintf(`{"match":"term%d other words","field":"body","operator":"and","fuzziness":1}`, i)
	case 1:
		return fmt.Sprintf(`{"term":"t%d","field":"tags","boost":1.5}`, i)
	case 2:
		return fmt.Sprintf(`{"min":%d,"max":%d,"inclusive_min":true,"field":"price"}`, i, i*10+5)
	case 3:
		return fmt.Sprintf(`{"wildcard":"pre%d*","field":"sku"}`, i)
	case 4:
		return fmt.Sprintf(`{"match_phrase":"exact phrase %d","field":"title"}`, i)
	case 5:
		return fmt.Sprintf(`{"start":"202%d-01-01","end":"202%d-12-31","field":"updated"}`, i%5, i%5)
	default:
		return fmt.Sprintf(`{"location":{"lon":-122.%d,"lat":37.%d},"distance":"%dmi","field":"geo"}`, i, i, i+1)
	}
}

// reqBool is a 3-level boolean tree, the shape that ParseQuery re-scans at
// every level.
func reqBool() string {
	leaf := 0
	next := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = boolLeaf(leaf)
			leaf++
		}
		return strings.Join(parts, ",")
	}
	inner := func() string {
		return fmt.Sprintf(`{"must":{"conjuncts":[%s]},"should":{"disjuncts":[%s],"min":1}}`, next(3), next(3))
	}
	return fmt.Sprintf(`{"query":{
 "must":{"conjuncts":[%s,%s,{"disjuncts":[%s,%s]}]},
 "should":{"disjuncts":[%s],"min":1},
 "must_not":{"disjuncts":[%s]}},
 "size":10,"fields":["*"],"sort":["-_score"]}`,
		inner(), inner(), inner(), next(2), next(4), next(2))
}

func vec(n int, seed int64) []float32 {
	r := rand.New(rand.NewSource(seed))
	v := make([]float32, n)
	for i := range v {
		v[i] = r.Float32()*2 - 1
	}
	return v
}

func reqKNN(dims int, b64 bool) string {
	v := vec(dims, 7)
	var knn string
	if b64 {
		buf := make([]byte, 4*len(v))
		for i, f := range v {
			binary.LittleEndian.PutUint32(buf[4*i:], math.Float32bits(f))
		}
		knn = `"vector_base64":"` + base64.StdEncoding.EncodeToString(buf) + `"`
	} else {
		s := make([]string, len(v))
		for i, f := range v {
			s[i] = strconv.FormatFloat(float64(f), 'g', -1, 32)
		}
		knn = `"vector":[` + strings.Join(s, ",") + `]`
	}
	return `{"query":{"match_none":{}},"size":10,
 "knn":[{"field":"emb",` + knn + `,"k":10,"params":{"ivf_nprobe_pct":10},
  "filter":{"conjuncts":[{"term":"active","field":"status"},{"min":10,"max":100,"field":"price"}]}}],
 "fields":["title"]}`
}

// resultJSON builds a SearchResult as a remote node would return it.
func resultJSON(hits int) string {
	var b strings.Builder
	b.WriteString(`{"status":{"total":3,"failed":0,"successful":3},"hits":[`)
	for i := 0; i < hits; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"index":"idx_%d","id":"doc::%08d","score":%g,`+
			`"locations":{"body":{"couchbase":[{"pos":%d,"start":%d,"end":%d,"array_positions":null}],`+
			`"search":[{"pos":%d,"start":%d,"end":%d,"array_positions":[0]}]}},`+
			`"fragments":{"body":["… <mark>Couchbase</mark> full text <mark>search</mark> doc %d …"]},`+
			`"sort":["_score"],`+
			`"fields":{"title":"Document title %d","price":%d.5,"tags":["a","b","c%d"],"updated":"2025-%02d-01T00:00:00Z"}}`,
			i%3, i, 3.0/float64(i+1), i, i*7, i*7+9, i+3, i*7+20, i*7+26, i, i, i, i, i%12+1)
	}
	fmt.Fprintf(&b, `],"total_hits":%d,"total_relation":"eq","cost":12345,"max_score":3.0,"took":1234567,`+
		`"facets":{"categories":{"field":"category","total":%d,"missing":0,"other":5,`+
		`"terms":[{"term":"books","count":40},{"term":"music","count":30},{"term":"video","count":20}]}}}`, hits, hits)
	return b.String()
}

func mappingJSON() string {
	im := NewIndexMapping()
	im.DefaultAnalyzer = "en"
	for t := 0; t < 6; t++ {
		dm := NewDocumentMapping()
		for f := 0; f < 15; f++ {
			var fm *mapping.FieldMapping
			switch f % 5 {
			case 0:
				fm = NewTextFieldMapping()
				fm.Analyzer = "standard"
				fm.IncludeTermVectors = true
			case 1:
				fm = NewNumericFieldMapping()
			case 2:
				fm = NewDateTimeFieldMapping()
			case 3:
				fm = NewKeywordFieldMapping()
			default:
				fm = NewBooleanFieldMapping()
			}
			fm.Store = f%2 == 0
			fm.DocValues = true
			dm.AddFieldMappingsAt(fmt.Sprintf("field_%d", f), fm)
		}
		sub := NewDocumentMapping()
		sub.AddFieldMappingsAt("street", NewTextFieldMapping())
		sub.AddFieldMappingsAt("geo", NewGeoPointFieldMapping())
		dm.AddSubDocumentMapping("address", sub)
		im.AddDocumentMapping(fmt.Sprintf("type_%d", t), dm)
	}
	b, err := util.MarshalJSON(im)
	if err != nil {
		panic(err)
	}
	return string(b)
}

type jsonPayload struct {
	name string
	data []byte
	new  func() any
}

func jsonPayloads() []jsonPayload {
	newReq := func() any { return &SearchRequest{} }
	newRes := func() any { return &SearchResult{} }
	return []jsonPayload{
		{"req-simple", []byte(reqSimple), newReq},
		{"req-typical", []byte(reqTypical), newReq},
		{"req-bool3", []byte(reqBool()), newReq},
		{"req-knn768", []byte(reqKNN(768, false)), newReq},
		{"req-knn768b64", []byte(reqKNN(768, true)), newReq},
		{"result-10", []byte(resultJSON(10)), newRes},
		{"result-100", []byte(resultJSON(100)), newRes},
		{"mapping", []byte(mappingJSON()), func() any { return mapping.NewIndexMapping() }},
	}
}

func BenchmarkJSONDecode(b *testing.B) {
	for _, p := range jsonPayloads() {
		b.Run(p.name, func(b *testing.B) {
			b.SetBytes(int64(len(p.data)))
			b.ReportAllocs()
			for b.Loop() {
				if err := util.UnmarshalJSON(p.data, p.new()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkJSONEncode(b *testing.B) {
	for _, p := range jsonPayloads() {
		v := p.new()
		if err := util.UnmarshalJSON(p.data, v); err != nil {
			b.Fatal(err)
		}
		b.Run(p.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := util.MarshalJSON(v); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestJSONMatchesV1 checks that the default util JSON functions decode and
// encode the benchmark payloads exactly as plain encoding/json does.
func TestJSONMatchesV1(t *testing.T) {
	type result struct {
		decoded []any
		encoded [][]byte
	}
	run := func() (rv result) {
		for _, p := range jsonPayloads() {
			v := p.new()
			if err := util.UnmarshalJSON(p.data, v); err != nil {
				t.Fatalf("%s: decode: %v", p.name, err)
			}
			b, err := util.MarshalJSON(v)
			if err != nil {
				t.Fatalf("%s: encode: %v", p.name, err)
			}
			rv.decoded = append(rv.decoded, v)
			rv.encoded = append(rv.encoded, b)
		}
		return rv
	}

	got := run()

	origMarshal, origUnmarshal := util.MarshalJSON, util.UnmarshalJSON
	util.MarshalJSON, util.UnmarshalJSON = json.Marshal, json.Unmarshal
	want := run()
	util.MarshalJSON, util.UnmarshalJSON = origMarshal, origUnmarshal

	for i, p := range jsonPayloads() {
		if !reflect.DeepEqual(got.decoded[i], want.decoded[i]) {
			t.Errorf("%s: decoded value differs from encoding/json", p.name)
		}
		if string(got.encoded[i]) != string(want.encoded[i]) {
			t.Errorf("%s: encoded bytes differ from encoding/json", p.name)
		}
	}
}
