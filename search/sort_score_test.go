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

import "testing"

func TestSortOrderIsScoreDescending(t *testing.T) {
	for _, tc := range []struct {
		name string
		so   SortOrder
		want bool
	}{
		{"descending score", SortOrder{&SortScore{Desc: true}}, true},
		{"ascending score", SortOrder{&SortScore{Desc: false}}, false},
		{"empty", SortOrder{}, false},
		{"nil", nil, false},
		{"doc id", SortOrder{&SortDocID{}}, false},
		{"score and doc id", SortOrder{&SortScore{Desc: true}, &SortDocID{}}, false},
	} {
		if got := tc.so.IsScoreDescending(); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
