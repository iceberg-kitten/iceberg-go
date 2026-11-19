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
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// Mixed v3 inputs must not silently reassign the row IDs of already
// identified rows. A valid rewrite may see legacy files without row IDs,
// but it must not combine them with files carrying existing lineage.
func TestExecuteCompactionGroupMixedRowLineage(t *testing.T) {
	testCases := []struct {
		name       string
		version    int
		hasLineage []bool
		reject     bool
	}{
		{
			name:       "v3 lineage followed by legacy",
			version:    3,
			hasLineage: []bool{true, false},
			reject:     true,
		},
		{
			name:       "v3 legacy followed by lineage",
			version:    3,
			hasLineage: []bool{false, true},
			reject:     true,
		},
		{
			name:       "v3 all lineage",
			version:    3,
			hasLineage: []bool{true, true},
		},
		{
			name:       "v3 all legacy",
			version:    3,
			hasLineage: []bool{false, false},
		},
		{
			name:       "v2 ignores row lineage",
			version:    2,
			hasLineage: []bool{true, false},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var base *table.Table
			if tc.version == 3 {
				base = newV3RowLineageTestTable(t)
			} else {
				base = newRewriteTestTable(t)
			}

			var ioCalls atomic.Int32
			ioErr := errors.New("compaction attempted file IO")
			tbl := table.New(base.Identifier(), base.Metadata(), base.MetadataLocation(),
				func(context.Context) (iceio.IO, error) {
					ioCalls.Add(1)

					return nil, ioErr
				}, nil)

			tasks := make([]table.FileScanTask, 0, len(tc.hasLineage))
			for i, hasLineage := range tc.hasLineage {
				file, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
					iceberg.EntryContentData, fmt.Sprintf("missing-%d.parquet", i),
					iceberg.ParquetFile, nil, nil, nil, 1, 100)
				require.NoError(t, err)

				task := table.FileScanTask{File: file.Build(), Length: 100}
				if hasLineage {
					firstRowID := int64(i * 100)
					task.FirstRowID = &firstRowID
				}
				tasks = append(tasks, task)
			}

			result, err := table.ExecuteCompactionGroup(t.Context(), tbl,
				table.CompactionTaskGroup{PartitionKey: "test", Tasks: tasks})
			if tc.reject {
				require.ErrorIs(t, err, table.ErrInvalidOperation)
				require.ErrorContains(t, err, "mixes files with and without row lineage")
				require.Empty(t, result.NewDataFiles)
				require.Zero(t, ioCalls.Load(), "unsafe rewrite must fail before file IO")

				return
			}

			require.ErrorIs(t, err, ioErr, "compatible groups must proceed to file IO")
			require.Positive(t, ioCalls.Load())
		})
	}
}
