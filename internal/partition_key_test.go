// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package internal

import (
	"bytes"
	"testing"
)

func TestPartitionBucketKeyDistinctValues(t *testing.T) {
	tests := []struct {
		name string
		a, b map[int]any
	}{
		{
			name: "field delimiters",
			a: map[int]any{1000: "a;1001=b", 1001: "c"},
			b: map[int]any{1000: "a", 1001: "b;1001=c"},
		},
		{
			name: "null and string nil",
			a: map[int]any{1000: nil},
			b: map[int]any{1000: "<nil>"},
		},
		{
			name: "binary and formatted string",
			a: map[int]any{1000: []byte{1, 2, 0xff}},
			b: map[int]any{1000: "[1 2 255]"},
		},
		{
			name: "empty string and null",
			a: map[int]any{1000: ""},
			b: map[int]any{1000: nil},
		},
		{
			name: "embedded separators",
			a: map[int]any{1000: "a;1000=b"},
			b: map[int]any{1000: "a"},
		},
		{
			name: "binary boundary",
			a: map[int]any{1000: []byte{0, ';', '='}},
			b: map[int]any{1000: []byte{0, ';'}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if a, b := PartitionBucketKey(1, tt.a), PartitionBucketKey(1, tt.b); a == b {
				t.Fatalf("distinct partitions share key %q", a)
			}
		})
	}
}

func TestPartitionBucketKeyStableMapOrderAndSpec(t *testing.T) {
	a := map[int]any{1001: "b", 1000: "a"}
	b := map[int]any{1000: "a", 1001: "b"}
	if !bytes.Equal(AppendPartitionTuple(nil, a), AppendPartitionTuple(nil, b)) {
		t.Fatal("identical tuples must have identical keys")
	}
	if PartitionBucketKey(4, a) != PartitionBucketKey(4, b) {
		t.Fatal("map iteration order changed the partition key")
	}
	if PartitionBucketKey(4, a) == PartitionBucketKey(5, a) {
		t.Fatal("two different specs share a partition key")
	}
	if got := PartitionBucketKey(4, nil); got != "4:_" {
		t.Fatalf("unpartitioned key: got %q", got)
	}
}
