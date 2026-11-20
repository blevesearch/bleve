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

package searcher

import (
	"github.com/blevesearch/bleve/v2/search"
	index "github.com/blevesearch/bleve_index_api"
)

// The explanation of a match is built from the bottom: a term looks its doc up in
// its postings and has its scorer explain the posting. See
// search.PerSegmentSearcher.ExplainMatch.

// ExplainMatch implements search.PerSegmentSearcher.
func (s *PerSegmentTermSearcher) ExplainMatch(seg int, doc uint64) (*search.Explanation, bool, error) {
	return s.explain(seg, doc, true)
}

// explain is ExplainMatch, or only whether the doc is a match if build is false.
func (s *PerSegmentTermSearcher) explain(seg int, doc uint64, build bool) (*search.Explanation, bool, error) {
	if seg < 0 || seg >= len(s.readers) || s.readers[seg] == nil {
		return nil, false, nil
	}
	r := s.readers[seg]
	if doc < r.Offset() || doc-r.Offset() > uint64(^uint32(0)) {
		return nil, false, nil
	}
	freq, norm, ok, err := r.Probe(uint32(doc - r.Offset()))
	if err != nil || !ok || !build {
		return nil, ok && err == nil, err
	}
	id := index.NewIndexInternalID(nil, doc)
	return s.scorer.Explain(s.field, s.term, id, freq, norm), true, nil
}
