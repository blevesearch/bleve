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
	"encoding/json"
	"encoding/json/jsontext"
	"testing"
)

// mapQueryKeys is how ParseQuery used to find the dispatch keys: decode the
// whole input into a map.
func mapQueryKeys(input []byte) (rv queryKeys, err error) {
	var tmp map[string]interface{}
	if err = json.Unmarshal(input, &tmp); err != nil {
		return rv, err
	}
	for k, v := range tmp {
		rv.n++
		switch v.(type) {
		case float64:
			rv.set(k, jsontext.KindNumber)
		case string:
			rv.set(k, jsontext.KindString)
		default:
			if _, ok := queryTypeKeyIndex[k]; ok {
				var raw jsontext.Value
				_ = json.Unmarshal(mustMarshal(v), &raw)
				rv.set(k, raw.Kind())
			}
		}
	}
	return rv, nil
}

func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func TestScanQueryKeys(t *testing.T) {
	inputs := []string{
		`null`,
		`{}`,
		` { } `,
		`{"match":"x","field":"f"}`,
		`{"min":1,"max":"z"}`,
		`{"min":"a","max":10.5e3}`,
		`{"must":{"conjuncts":[{"term":"a"},{"min":1}]},"should":null}`,
		`{"start":"2020","end":null,"inclusive_start":true}`,
		`{"match":"escaped name","fuzziness":2}`,
		`{"m\"atch":"quote in name"}`,
		`{"min":"dup","min":5}`,
		`{"min":5,"min":"dup"}`,
		`{"unknown":[1,2,{"term":"nested only"}],"other":{"match":"nested"}}`,
		`{"query":"title:foo","boost":1.5}`,
		`{"geometry":{"shape":{"type":"point","coordinates":[1,2]},"relation":"intersects"}}`,
	}
	for _, in := range inputs {
		got, err := scanQueryKeys([]byte(in))
		if err != nil {
			t.Errorf("%s: scan error: %v", in, err)
			continue
		}
		want, err := mapQueryKeys([]byte(in))
		if err != nil {
			t.Fatalf("%s: map error: %v", in, err)
		}
		// n is only compared against zero (empty object -> match_none), and
		// counts duplicate names where the map does not
		if (got.n == 0) != (want.n == 0) || got.bits != want.bits {
			t.Errorf("%s: got n=%d bits=%b, want n=%d bits=%b", in, got.n, got.bits, want.n, want.bits)
		}
		for _, k := range []string{"min", "max"} {
			if got.kind(k) != want.kind(k) {
				t.Errorf("%s: kind(%s) got %v, want %v", in, k, got.kind(k), want.kind(k))
			}
		}
	}

	invalid := []string{
		``,
		`[]`,
		`"match"`,
		`1`,
		`{"match":}`,
		`{"match":"x"`,
		`{"match":"x"} {}`,
		`{"match":"x"}]`,
		`{match:"x"}`,
	}
	for _, in := range invalid {
		if _, err := scanQueryKeys([]byte(in)); err == nil {
			t.Errorf("%q: expected error", in)
		}
		if _, err := mapQueryKeys([]byte(in)); err == nil {
			t.Errorf("%q: expected map decode error too", in)
		}
	}
}
