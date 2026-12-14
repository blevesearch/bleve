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
	"encoding/json/jsontext"
	"fmt"
	"io"
	"sync"
)

// queryTypeKeys are the top-level names ParseQuery dispatches on.
var queryTypeKeys = [...]string{
	"fuzziness", "match", "match_phrase", "terms", "term", "must", "should",
	"must_not", "filter", "conjuncts", "disjuncts", "query", "min", "max",
	"start", "end", "prefix", "regexp", "wildcard", "match_all", "match_none",
	"custom_filter", "custom_score", "ids", "bool", "top_left", "bottom_right",
	"distance", "polygon_points", "geometry", "geometry_v2", "cidr",
}

// queryKeys.bits holds one bit per key
var _ [64 - len(queryTypeKeys)]struct{}

var queryTypeKeyIndex = func() map[string]int {
	rv := make(map[string]int, len(queryTypeKeys))
	for i, k := range queryTypeKeys {
		rv[k] = i
	}
	return rv
}()

// queryKeys records which dispatch keys are present at the top level of a
// query object, and the JSON kind of the last value seen for each.
type queryKeys struct {
	n     int // number of top-level members, including unrecognized ones
	bits  uint64
	kinds [len(queryTypeKeys)]jsontext.Kind
}

func (q *queryKeys) set(name string, k jsontext.Kind) {
	if i, ok := queryTypeKeyIndex[name]; ok {
		q.bits |= 1 << i
		q.kinds[i] = k
	}
}

func (q *queryKeys) has(name string) bool {
	i, ok := queryTypeKeyIndex[name]
	return ok && q.bits&(1<<i) != 0
}

func (q *queryKeys) kind(name string) jsontext.Kind {
	if !q.has(name) {
		return 0
	}
	return q.kinds[queryTypeKeyIndex[name]]
}

type keyScanner struct {
	buf bytes.Buffer
	dec *jsontext.Decoder
}

// keyScanOptions match encoding/json (v1), which accepts duplicate names and
// invalid UTF-8. Decoder.Reset also resets options, so pass them every time.
var keyScanOptions = []jsontext.Options{
	jsontext.AllowDuplicateNames(true),
	jsontext.AllowInvalidUTF8(true),
}

var keyScannerPool = sync.Pool{New: func() any {
	ks := &keyScanner{}
	ks.dec = jsontext.NewDecoder(&ks.buf, keyScanOptions...)
	return ks
}}

// scanQueryKeys reads only the top-level member names of input, skipping
// over values without materializing them.
func scanQueryKeys(input []byte) (rv queryKeys, err error) {
	ks := keyScannerPool.Get().(*keyScanner)
	// a *bytes.Buffer input lets jsontext parse in place without copying
	ks.buf = *bytes.NewBuffer(input)
	ks.dec.Reset(&ks.buf, keyScanOptions...)
	d := ks.dec
	defer func() {
		// drop references to input before pooling
		ks.buf = bytes.Buffer{}
		ks.dec.Reset(&ks.buf, keyScanOptions...)
		keyScannerPool.Put(ks)
	}()

	tok, err := d.ReadToken()
	if err != nil {
		return rv, err
	}
	switch tok.Kind() {
	case jsontext.KindNull:
		return rv, expectEOF(d)
	case jsontext.KindBeginObject:
	default:
		return rv, fmt.Errorf("json: cannot unmarshal %v into query object", tok.Kind())
	}
	for d.PeekKind() != jsontext.KindEndObject {
		name, err := d.ReadValue()
		if err != nil {
			return rv, err
		}
		kind := d.PeekKind()
		if err = d.SkipValue(); err != nil {
			return rv, err
		}
		rv.n++
		if bytes.IndexByte(name, '\\') < 0 {
			// the map lookup on string(bytes) does not allocate
			if i, ok := queryTypeKeyIndex[string(name[1:len(name)-1])]; ok {
				rv.bits |= 1 << i
				rv.kinds[i] = kind
			}
		} else {
			unq, err := jsontext.AppendUnquote(nil, name)
			if err != nil {
				return rv, err
			}
			rv.set(string(unq), kind)
		}
	}
	if _, err = d.ReadToken(); err != nil {
		return rv, err
	}
	return rv, expectEOF(d)
}

func expectEOF(d *jsontext.Decoder) error {
	if _, err := d.ReadToken(); err != io.EOF {
		if err == nil {
			return fmt.Errorf("json: invalid data after top-level value")
		}
		return err
	}
	return nil
}
