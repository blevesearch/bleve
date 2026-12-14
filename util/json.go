//  Copyright (c) 2023 Couchbase, Inc.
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

package util

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
)

// jsonOptions keeps encoding/json (v1) behavior for valid input, but with
// v2 error semantics: input is decoded in a single streaming pass instead
// of being fully validated up front, unmarshal stops at the first error,
// and error messages use the v2 format.
var jsonOptions = jsonv2.JoinOptions(
	json.DefaultOptionsV1(),
	json.ReportErrorsWithLegacySemantics(false),
)

// Should only be overwritten during process init()'ialization.
var (
	MarshalJSON = func(v any) ([]byte, error) {
		return jsonv2.Marshal(v, jsonOptions)
	}
	UnmarshalJSON = func(data []byte, v any) error {
		return jsonv2.Unmarshal(data, v, jsonOptions)
	}
)
