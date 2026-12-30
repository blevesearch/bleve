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

package bleve

import (
	"context"
	"strconv"
	"time"

	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/search"
	"github.com/blevesearch/bleve/v2/search/query"
	index "github.com/blevesearch/bleve_index_api"
)

// mltStatsOf returns the more_like_this statistics a preSearch result
// carries, keyed by the node's position in the query tree.
func mltStatsOf(sr *SearchResult) map[string]*search.MLTStats {
	stats, _ := sr.PreSearchResults[search.MLTPreSearchDataKey].(map[string]*search.MLTStats)
	return stats
}

// collectMoreLikeThisStats is the leaf side of the more_like_this
// preSearch: it gathers from one index the term stats of every
// more_like_this node, keyed by the node's position in the query tree.
func collectMoreLikeThisStats(ctx context.Context, req *SearchRequest, reader index.IndexReader,
	m mapping.IndexMapping) (map[string]*search.MLTStats, error) {
	nodes := query.ExtractMoreLikeThisQueries(req.Query)
	if len(nodes) == 0 {
		return nil, nil
	}
	rv := make(map[string]*search.MLTStats, len(nodes))
	for idx, node := range nodes {
		stats, err := node.CollectStats(ctx, reader, m)
		if err != nil {
			return nil, err
		}
		rv[strconv.Itoa(idx)] = stats
	}
	return rv, nil
}

// rewriteMoreLikeThis substitutes every more_like_this node of the query by
// the standard query built from the stats gathered for its position. A
// node without stats becomes a match_none query.
func rewriteMoreLikeThis(q query.Query, stats map[string]*search.MLTStats,
	opts query.MLTRewriteOptions) query.Query {
	rv, _ := query.ReplaceMoreLikeThisQueries(q, func(idx int, mlt *query.MoreLikeThisQuery) (query.Query, error) {
		return mlt.Rewrite(stats[strconv.Itoa(idx)], opts), nil
	})
	return rv
}

// resolveMoreLikeThis substitutes every more_like_this node of the request's
// query using the statistics of one index alone, for a search that no index
// alias has rewritten.
func resolveMoreLikeThis(ctx context.Context, req *SearchRequest, reader index.IndexReader,
	m mapping.IndexMapping) (query.Query, error) {
	opts := mltRewriteOptions(req, m)
	return query.ReplaceMoreLikeThisQueries(req.Query, func(_ int, mlt *query.MoreLikeThisQuery) (query.Query, error) {
		stats, err := mlt.CollectStats(ctx, reader, m)
		if err != nil {
			return nil, err
		}
		return mlt.Rewrite(stats, opts), nil
	})
}

// mltRewriteOptions returns how a request's more_like_this nodes are
// rewritten: with the idf of the mapping's scoring model, and with notes
// whenever the rewritten query is going to be returned.
func mltRewriteOptions(req *SearchRequest, m mapping.IndexMapping) query.MLTRewriteOptions {
	return query.MLTRewriteOptions{
		BM25:  isBM25Enabled(m),
		Notes: req.RewriteOnly || req.Explain,
	}
}

// rewriteOnly answers a rewrite_only request on an alias of several
// indexes: the members are only asked for the more_like_this term stats,
// and the query is returned as it would run.
func (i *indexAliasImpl) rewriteOnly(ctx context.Context, req *SearchRequest) (*SearchResult, error) {
	start := time.Now()
	if !query.HasMoreLikeThisQuery(req.Query) {
		// nothing to look up: the members count as covered
		return rewriteOnlyResult(req, req.Query, &SearchStatus{
			Total:      len(i.indexes),
			Successful: len(i.indexes),
			Errors:     make(map[string]error),
		}, 0, time.Since(start)), nil
	}
	preSearchResult, err := preSearch(ctx, req, &preSearchFlags{mlt: true}, i.indexes...)
	if err != nil {
		return nil, err
	}
	if preSearchResult.Status.Failed > 0 || len(preSearchResult.Status.Errors) > 0 {
		return preSearchResult, nil
	}
	rewritten := rewriteMoreLikeThis(req.Query, mltStatsOf(preSearchResult), mltRewriteOptions(req, i.mapping))
	return rewriteOnlyResult(req, rewritten, preSearchResult.Status, preSearchResult.Cost, time.Since(start)), nil
}

// rewriteOnlyResult is the result of a request that asked for the
// rewritten query instead of the hits.
func rewriteOnlyResult(req *SearchRequest, rewritten query.Query, status *SearchStatus, cost uint64,
	took time.Duration) *SearchResult {
	rv := &SearchResult{
		Status:         status,
		Hits:           search.DocumentMatchCollection{},
		TotalRelation:  TotalRelationEq,
		Cost:           cost,
		Took:           took,
		RewrittenQuery: &RewrittenQuery{Query: rewritten},
	}
	if req.Explain {
		rv.Request = req
	}
	return rv
}

// -----------------------------------------------------------------------------
// more_like_this preSearchResultProcessor: merges, for every more_like_this
// node of the query, the term stats that the members of the alias reported
type mltPreSearchResultProcessor struct {
	// contributions of the members, by the node's position in the query tree
	contributions map[string][]*search.MLTStats
}

func newMLTPreSearchResultProcessor() *mltPreSearchResultProcessor {
	return &mltPreSearchResultProcessor{
		contributions: make(map[string][]*search.MLTStats),
	}
}

func (p *mltPreSearchResultProcessor) add(sr *SearchResult, _ string) {
	for key, stats := range mltStatsOf(sr) {
		p.contributions[key] = append(p.contributions[key], stats)
	}
}

func (p *mltPreSearchResultProcessor) finalize(sr *SearchResult) {
	if len(p.contributions) == 0 {
		return
	}
	merged := make(map[string]*search.MLTStats, len(p.contributions))
	for key, contributions := range p.contributions {
		merged[key] = query.MergeMLTStats(contributions)
	}
	if sr.PreSearchResults == nil {
		sr.PreSearchResults = make(PreSearchResults)
	}
	sr.PreSearchResults[search.MLTPreSearchDataKey] = merged
}
