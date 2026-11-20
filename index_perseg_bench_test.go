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
	"os"
	"sort"
	"strconv"
	"time"
)

type latSummary struct {
	p50, p95, p99 time.Duration
	qps           float64
}

func summarize(lats []time.Duration) latSummary {
	sorted := append([]time.Duration(nil), lats...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	pct := func(p float64) time.Duration {
		return sorted[int(float64(len(sorted)-1)*p)].Round(time.Microsecond)
	}
	var total time.Duration
	for _, l := range lats {
		total += l
	}
	return latSummary{
		p50: pct(0.50), p95: pct(0.95), p99: pct(0.99),
		qps: float64(len(lats)) / total.Seconds(),
	}
}

func envInt(name string, dflt int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return dflt
}
