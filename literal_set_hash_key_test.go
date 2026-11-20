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

package iceberg

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/stretchr/testify/require"
)

func TestLiteralSetDistinctByteBackedTypes(t *testing.T) {
	// The same encoded coordinates are valid for different geo types.
	bounds := make([]byte, 32)

	var builder variant.Builder
	require.NoError(t, builder.AppendBinary(bytes.Clone(bounds)))
	variantValue, err := builder.Build()
	require.NoError(t, err)

	literals := []Literal{
		BinaryLiteral(bytes.Clone(bounds)),
		FixedLiteral(bytes.Clone(bounds)),
		GeoLiteral{val: bytes.Clone(bounds), typ: GeometryType{}},
		GeoLiteral{val: bytes.Clone(bounds), typ: GeographyType{}},
		GeoLiteral{val: bytes.Clone(bounds), typ: GeometryType{crs: "EPSG:3857"}},
		VariantLiteral(variantValue),
	}
	for i, lit := range literals {
		for j := i + 1; j < len(literals); j++ {
			require.False(t, lit.Equals(literals[j]), "literals %d and %d must be distinct", i, j)
		}
	}

	set := newLiteralSet(literals...)
	require.Equal(t, len(literals), set.Len())
	for _, lit := range literals {
		require.True(t, set.Contains(lit), "missing literal %s", lit.Type())
	}

	// Querying a singleton with the same bytes but a different literal type
	// must not report a match.
	for i, lit := range literals {
		single := newLiteralSet(lit)
		for j, other := range literals {
			require.Equal(t, i == j, single.Contains(other), "singleton %d versus %d", i, j)
		}
	}

	added := newLiteralSet()
	added.Add(literals...)
	require.True(t, added.Equals(set))
}
