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
	"fmt"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A shared classic position-delete file can delete rows from more than one
// data file. Each worker sees it through its own scan task and reports it as a
// candidate for automatic removal, even if other data files remain live.
func sharedPositionDeleteRewriteInput(t *testing.T) (*table.Table, []table.FileScanTask) {
	t.Helper()

	tbl := newRewriteTestTable(t)
	sc, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
	require.NoError(t, err)

	var paths [2]string
	for i := range paths {
		paths[i] = tbl.Location() + fmt.Sprintf("/data/shared-%d.parquet", i)
		writeParquetFile(t, paths[i], sc, fmt.Sprintf(
			"[{\"id\":%d,\"data\":\"deleted\"},{\"id\":%d,\"data\":\"kept\"}]",
			2*i+1, 2*i+2))
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{paths[i]}, nil, false))
		tbl, err = tx.Commit(t.Context())
		require.NoError(t, err)
	}

	deletePath := tbl.Location() + "/data/shared-pos-delete.parquet"
	writeParquetFile(t, deletePath, table.PositionalDeleteArrowSchema,
		fmt.Sprintf("[{\"file_path\":%q,\"pos\":0},{\"file_path\":%q,\"pos\":0}]", paths[0], paths[1]))

	// Deliberately omit referenced_data_file and file_path bounds. A v2
	// position-delete file can cover several paths without a single-file
	// bound, so the surviving data file must keep the delete live.
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec,
		iceberg.EntryContentPosDeletes, deletePath, iceberg.ParquetFile,
		nil, nil, nil, 2, 128)
	require.NoError(t, err)
	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRowDelta(nil).AddDeletes(builder.Build()).Commit(t.Context()))
	tbl, err = tx.Commit(t.Context())
	require.NoError(t, err)
	assertRowCount(t, tbl, 2)

	tasks, err := tbl.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	for _, task := range tasks {
		require.Len(t, task.DeleteFiles, 1)
	}

	return tbl, tasks
}

func TestRewriteFiles_SharedPositionDeleteSurvivesPartialRewrite(t *testing.T) {
	tbl, tasks := sharedPositionDeleteRewriteInput(t)

	gr, err := table.ExecuteCompactionGroup(t.Context(), tbl,
		table.CompactionTaskGroup{Tasks: []table.FileScanTask{tasks[0]}})
	require.NoError(t, err)
	require.Len(t, gr.SafePosDeletes, 1)

	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRewrite(nil).ApplyResult(gr).Commit(t.Context()))
	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assertRowCount(t, committed, 2)

	after, err := committed.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	foundSurvivor := false
	for _, task := range after {
		if task.File.FilePath() == tasks[1].File.FilePath() {
			foundSurvivor = true
			assert.Len(t, task.DeleteFiles, 1, "a shared delete must stay live for this data file")
		}
	}
	require.True(t, foundSurvivor)
	assert.Empty(t, committed.CurrentSnapshot().Summary.Properties["removed-position-delete-files"])
}

func TestRewriteFiles_SharedPositionDeleteRemovedOnceWhenAllRewritten(t *testing.T) {
	tbl, tasks := sharedPositionDeleteRewriteInput(t)

	tx := tbl.NewTransaction()
	rewrite := tx.NewRewrite(nil)
	for _, task := range tasks {
		gr, err := table.ExecuteCompactionGroup(t.Context(), tbl,
			table.CompactionTaskGroup{Tasks: []table.FileScanTask{task}})
		require.NoError(t, err)
		require.Len(t, gr.SafePosDeletes, 1)
		rewrite.ApplyResult(gr)
	}
	require.NoError(t, rewrite.Commit(t.Context()), "duplicate worker candidates must not double-remove a delete file")
	committed, err := tx.Commit(t.Context())
	require.NoError(t, err)
	assertRowCount(t, committed, 2)

	after, err := committed.Scan().PlanFiles(t.Context())
	require.NoError(t, err)
	for _, task := range after {
		assert.Empty(t, task.DeleteFiles)
	}
	assert.Equal(t, "1", committed.CurrentSnapshot().Summary.Properties["removed-position-delete-files"])
}

func TestRewriteDataFiles_SharedPositionDeleteMetrics(t *testing.T) {
	t.Run("surviving data file retains delete", func(t *testing.T) {
		tbl, tasks := sharedPositionDeleteRewriteInput(t)
		tx := tbl.NewTransaction()
		result, err := tx.RewriteDataFiles(t.Context(),
			[]table.CompactionTaskGroup{{Tasks: []table.FileScanTask{tasks[0]}}},
			table.RewriteDataFilesOptions{})
		require.NoError(t, err)
		require.Equal(t, 1, result.RewrittenGroups)
		assert.Zero(t, result.RemovedPositionDeleteFiles)

		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assertRowCount(t, committed, 2)
	})

	t.Run("all data files rewritten removes delete once", func(t *testing.T) {
		tbl, tasks := sharedPositionDeleteRewriteInput(t)
		groups := []table.CompactionTaskGroup{
			{Tasks: []table.FileScanTask{tasks[0]}},
			{Tasks: []table.FileScanTask{tasks[1]}},
		}
		tx := tbl.NewTransaction()
		result, err := tx.RewriteDataFiles(t.Context(), groups, table.RewriteDataFilesOptions{})
		require.NoError(t, err)
		assert.Equal(t, 1, result.RemovedPositionDeleteFiles)

		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assertRowCount(t, committed, 2)
	})
}
