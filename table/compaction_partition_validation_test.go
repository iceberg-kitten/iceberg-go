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

package table_test

import (
	"context"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// Invalid user-supplied groups must be rejected before reading or writing data.
func TestExecuteCompactionGroupRejectsMixedPartitions(t *testing.T) {
	spec := iceberg.NewPartitionSpecID(4,
		iceberg.PartitionField{
			SourceIDs: []int{1}, FieldID: 1000, Name: "first",
			Transform: iceberg.IdentityTransform{},
		},
		iceberg.PartitionField{
			SourceIDs: []int{2}, FieldID: 1001, Name: "second",
			Transform: iceberg.IdentityTransform{},
		},
	)
	newFile := func(path string, part map[int]any) iceberg.DataFile {
		t.Helper()
		builder, err := iceberg.NewDataFileBuilder(
			spec, iceberg.EntryContentData, path, iceberg.ParquetFile,
			part, nil, nil, 1, 128)
		require.NoError(t, err)

		return builder.Build()
	}

	for _, tc := range []struct {
		name string
		a, b map[int]any
	}{
		{
			name: "delimited strings that used to collide",
			a: map[int]any{1000: "a;1001=b", 1001: "c"},
			b: map[int]any{1000: "a", 1001: "b;1001=c"},
		},
		{
			name: "SQL null versus literal nil",
			a: map[int]any{1000: nil, 1001: "x"},
			b: map[int]any{1000: "<nil>", 1001: "x"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := table.CompactionTaskGroup{
				Tasks: []table.FileScanTask{
					{File: newFile("file-a.parquet", tc.a)},
					{File: newFile("file-b.parquet", tc.b)},
				},
			}
			// No table is needed: mixed-partition tasks must fail in preflight.
			_, err := table.ExecuteCompactionGroup(context.Background(), nil, group)
			require.ErrorIs(t, err, table.ErrInvalidOperation)
			require.ErrorContains(t, err, "different partitions")
		})
	}
}
