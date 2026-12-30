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

package searcher

import (
	"reflect"
	"testing"

	"github.com/blevesearch/bleve/v2/numeric"
)

func TestSplitRange(t *testing.T) {
	min := numeric.Float64ToInt64(1.0)
	max := numeric.Float64ToInt64(5.0)
	ranges := splitInt64Range(min, max, 4)
	enumerated := ranges.Enumerate(nil)
	// 5 is a single value, [4, 5) spans four buckets at shift 48,
	// and [1, 4) spans two buckets at shift 52.
	want := [][]byte{
		numeric.MustNewPrefixCodedInt64(max, 0),
		numeric.MustNewPrefixCodedInt64(numeric.Float64ToInt64(4), 48),
		numeric.MustNewPrefixCodedInt64(numeric.Float64ToInt64(4.25), 48),
		numeric.MustNewPrefixCodedInt64(numeric.Float64ToInt64(4.5), 48),
		numeric.MustNewPrefixCodedInt64(numeric.Float64ToInt64(4.75), 48),
		numeric.MustNewPrefixCodedInt64(min, 52),
		numeric.MustNewPrefixCodedInt64(numeric.Float64ToInt64(2), 52),
	}
	if len(enumerated) != len(want) {
		t.Fatalf("expected %d terms, got %d", len(want), len(enumerated))
	}
	if !reflect.DeepEqual(enumerated, want) {
		t.Errorf("expected %x, got %x", want, enumerated)
	}
}

func TestNumericRangeCarry(t *testing.T) {
	// Crossing zero carries through all nine trailing 7-bit digits.
	r := newRange(-1, 0, 0)
	want := [][]byte{numeric.MustNewPrefixCodedInt64(-1, 0), numeric.MustNewPrefixCodedInt64(0, 0)}
	var seen int
	got := r.Enumerate(func(term []byte) bool {
		if seen >= len(want) || !reflect.DeepEqual(term, want[seen]) {
			t.Fatalf("unexpected term %x at position %d", term, seen)
		}
		seen++
		return true
	})
	if !reflect.DeepEqual(got, want) {
		t.Errorf("expected %x, got %x", want, got)
	}
}
