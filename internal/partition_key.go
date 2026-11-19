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
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
)

// AppendPartitionTuple encodes a partition tuple as a deterministic, unambiguous
// key. Field IDs are sorted; each non-null value carries its byte length so
// delimiters inside string or formatted values cannot merge different tuples.
// The encoding distinguishes SQL NULL from the literal string "<nil>" and
// binary values from their string representations. It is an internal identity
// key, not a serialization format or a human-readable partition path.
func AppendPartitionTuple(dst []byte, part map[int]any) []byte {
	var inlineIDs [8]int
	ids := inlineIDs[:0]
	if len(part) > len(inlineIDs) {
		ids = make([]int, 0, len(part))
	}
	for id := range part {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	for _, id := range ids {
		dst = strconv.AppendInt(dst, int64(id), 10)
		dst = append(dst, '=')
		switch value := part[id].(type) {
		case nil:
			dst = append(dst, 'n', ';')
		case string:
			dst = append(dst, 's')
			dst = strconv.AppendInt(dst, int64(len(value)), 10)
			dst = append(dst, ':')
			dst = append(dst, value...)
			dst = append(dst, ';')
		case []byte:
			dst = append(dst, 'b')
			dst = strconv.AppendInt(dst, int64(len(value)), 10)
			dst = append(dst, ':')
			dst = hex.AppendEncode(dst, value)
			dst = append(dst, ';')
		default:
			// Most partition primitives fit in this stack buffer. Keep the
			// formatted-value fallback for Iceberg types with String methods.
			var buf [64]byte
			encoded := buf[:0]
			switch v := value.(type) {
			case int32:
				encoded = strconv.AppendInt(encoded, int64(v), 10)
			case int64:
				encoded = strconv.AppendInt(encoded, v, 10)
			case bool:
				encoded = strconv.AppendBool(encoded, v)
			default:
				encoded = fmt.Append(encoded, v)
			}
			dst = append(dst, 'v')
			dst = strconv.AppendInt(dst, int64(len(encoded)), 10)
			dst = append(dst, ':')
			dst = append(dst, encoded...)
			dst = append(dst, ';')
		}
	}

	return dst
}

// PartitionBucketKey identifies a partition within one Iceberg partition spec.
// The unpartitioned marker retains the original compact form for logs.
func PartitionBucketKey(specID int32, part map[int]any) string {
	if len(part) == 0 {
		return strconv.FormatInt(int64(specID), 10) + ":_"
	}

	return PartitionBucketKeyFromTuple(specID, AppendPartitionTuple(nil, part))
}

// PartitionBucketKeyFromTuple prefixes an encoded tuple with its spec ID.
func PartitionBucketKeyFromTuple(specID int32, tuple []byte) string {
	key := make([]byte, 0, len(tuple)+12)
	key = strconv.AppendInt(key, int64(specID), 10)
	key = append(key, ':')

	return string(append(key, tuple...))
}
