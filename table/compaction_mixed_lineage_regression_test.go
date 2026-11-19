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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_test

import (
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

type compactionLineage struct {
	rowID int64
	seq   int64
}

func readCompactionLineage(t *testing.T, ctx context.Context, tbl *table.Table) map[int64]compactionLineage {
	t.Helper()

	scan := tbl.Scan(table.WithRowLineage())
	defer scan.Close()
	_, records, err := scan.ToArrowRecords(ctx)
	require.NoError(t, err)

	got := make(map[int64]compactionLineage)
	for rec, err := range records {
		require.NoError(t, err)
		idIndex := rec.Schema().FieldIndices("id")
		rowIDIndex := rec.Schema().FieldIndices(iceberg.RowIDColumnName)
		seqIndex := rec.Schema().FieldIndices(iceberg.LastUpdatedSequenceNumberColumnName)
		require.Len(t, idIndex, 1)
		require.Len(t, rowIDIndex, 1)
		require.Len(t, seqIndex, 1)

		ids := rec.Column(idIndex[0]).(*array.Int64)
		rowIDs := rec.Column(rowIDIndex[0]).(*array.Int64)
		seqs := rec.Column(seqIndex[0]).(*array.Int64)
		for i := 0; i < int(rec.NumRows()); i++ {
			require.False(t, rowIDs.IsNull(i), "row %d has no row ID", ids.Value(i))
			require.False(t, seqs.IsNull(i), "row %d has no update sequence", ids.Value(i))
			got[ids.Value(i)] = compactionLineage{rowID: rowIDs.Value(i), seq: seqs.Value(i)}
		}
		rec.Release()
	}

	return got
}

// Regression: a single task without an inherited first-row-id used to make
// ExecuteCompactionGroup discard lineage from every other task. The rewritten
// snapshot would assign new _row_id values even to rows that already had them.
// A null row ID in the output is valid: it inherits a fresh ID, while explicit
// IDs from the other tasks must be retained (Iceberg v3 Row Lineage).
func TestCompactionMixedLineagePreservesKnownRowIDs(t *testing.T) {
	ctx := context.Background()
	tbl := newV3RowLineageTestTable(t)
	inputSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "data", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	for _, payload := range []string{
		`[{"id":1,"data":"a"},{"id":2,"data":"b"}]`,
		`[{"id":3,"data":"c"},{"id":4,"data":"d"}]`,
	} {
		data, err := array.TableFromJSON(memory.DefaultAllocator, inputSchema, []string{payload})
		require.NoError(t, err)
		t.Cleanup(data.Release)

		tbl, err = tbl.Append(ctx, array.NewTableReader(data, -1), nil)
		require.NoError(t, err)
	}
	before := readCompactionLineage(t, ctx, tbl)
	require.Len(t, before, 4)
	originalNextRowID := tbl.Metadata().NextRowID()

	tasks, err := tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	require.NotNil(t, tasks[0].FirstRowID)
	require.NotNil(t, tasks[1].FirstRowID)

	// Keep the first task's lineage and deliberately unset the second task's
	// inherited first-row-id, as can happen with externally prepared tasks.
	// The physical Parquet data has no materialized lineage columns.
	knownFirstRowID := *tasks[0].FirstRowID
	known := make(map[int64]compactionLineage)
	for id, lineage := range before {
		if lineage.rowID >= knownFirstRowID && lineage.rowID < knownFirstRowID+2 {
			known[id] = lineage
		}
	}
	require.Len(t, known, 2)
	tasks[1].FirstRowID = nil

	var totalBytes int64
	for _, task := range tasks {
		totalBytes += task.File.FileSizeBytes()
	}
	group := table.CompactionTaskGroup{
		PartitionKey: "unpartitioned",
		Tasks: tasks,
		TotalSizeBytes: totalBytes,
	}
	result, err := table.ExecuteCompactionGroup(ctx, tbl, group)
	require.NoError(t, err)
	require.Len(t, result.OldDataFiles, 2)
	require.NotEmpty(t, result.NewDataFiles)

	tx := tbl.NewTransaction()
	rewrite := tx.NewRewrite(nil)
	rewrite.ApplyResult(result)
	require.NoError(t, rewrite.Commit(ctx))
	tbl, err = tx.Commit(ctx)
	require.NoError(t, err)

	after := readCompactionLineage(t, ctx, tbl)
	require.Len(t, after, 4)
	seenIDs := make(map[int64]struct{}, len(after))
	for id, lineage := range after {
		_, duplicate := seenIDs[lineage.rowID]
		require.False(t, duplicate, "duplicate _row_id %d", lineage.rowID)
		seenIDs[lineage.rowID] = struct{}{}
		if old, wasKnown := known[id]; wasKnown {
			require.Equal(t, old.rowID, lineage.rowID, "existing row %d changed its row ID", id)
			require.Equal(t, old.seq, lineage.seq, "existing row %d changed its update sequence", id)
		} else {
			// The two unknown rows get IDs from the new manifest instead of
			// taking the IDs already assigned to the other input task.
			require.GreaterOrEqual(t, lineage.rowID, originalNextRowID)
		}
	}
}
