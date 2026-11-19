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
	"slices"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

// A legacy position-delete file can reference several data files. Every
// worker sees the same file as a removal candidate, but the coordinator
// must retain it if even one of those data files survives the rewrite.
func TestRewriteFilesApplyResultSharedPositionDelete(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rewriteAll bool
	}{
		{name: "only one data file rewritten"},
		{name: "all data files rewritten by separate workers", rewriteAll: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			tbl := newRewriteTestTable(t)
			arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, false, false)
			require.NoError(t, err)

			var paths []string
			for i := range 2 {
				path := fmt.Sprintf("%s/data/shared-pos-data-%d.parquet", tbl.Location(), i)
				writeParquetFile(t, path, arrowSchema, fmt.Sprintf(
					`[{"id":%d,"data":"deleted"},{"id":%d,"data":"survives"}]`, i*2+1, i*2+2))
				tx := tbl.NewTransaction()
				require.NoError(t, tx.AddDataFilesByPath(ctx, []string{path}, nil, false))
				tbl, err = tx.Commit(ctx)
				require.NoError(t, err)
				paths = append(paths, path)
			}

			// One physical delete file covers position 0 in BOTH data files.
			deletePath := tbl.Location() + "/data/shared-pos-delete.parquet"
			writeParquetFile(t, deletePath, table.PositionalDeleteArrowSchema, fmt.Sprintf(
				`[{"file_path":%q,"pos":0},{"file_path":%q,"pos":0}]`, paths[0], paths[1]))
			builder, err := iceberg.NewDataFileBuilder(
				*iceberg.UnpartitionedSpec, iceberg.EntryContentPosDeletes,
				deletePath, iceberg.ParquetFile, nil, nil, nil, 2, 128)
			require.NoError(t, err)
			tx := tbl.NewTransaction()
			require.NoError(t, tx.NewRowDelta(nil).AddDeletes(builder.Build()).Commit(ctx))
			tbl, err = tx.Commit(ctx)
			require.NoError(t, err)
			assertRowCount(t, tbl, 2)

			tasks, err := tbl.Scan().PlanFiles(ctx)
			require.NoError(t, err)
			require.Len(t, tasks, 2)
			slices.SortFunc(tasks, func(a, b table.FileScanTask) int {
				if a.File.FilePath() < b.File.FilePath() {
					return -1
				}
				if a.File.FilePath() > b.File.FilePath() {
					return 1
				}
				return 0
			})

			workers := 1
			if tc.rewriteAll {
				workers = 2
			}
			tx = tbl.NewTransaction()
			rewrite := tx.NewRewrite(nil)
			for _, task := range tasks[:workers] {
				require.Len(t, task.DeleteFiles, 1)
				result, err := table.ExecuteCompactionGroup(ctx, tbl,
					table.CompactionTaskGroup{Tasks: []table.FileScanTask{task}})
				require.NoError(t, err)
				require.NotEmpty(t, result.NewDataFiles)
				require.Len(t, result.SafePosDeletes, 1)
				rewrite.ApplyResult(result)
			}
			require.NoError(t, rewrite.Commit(ctx))
			committed, err := tx.Commit(ctx)
			require.NoError(t, err)

			// If the coordinator removes the shared delete after rewriting
			// only the first file, the other file's deleted row reappears.
			assertRowCount(t, committed, 2)
			postTasks, err := committed.Scan().PlanFiles(ctx)
			require.NoError(t, err)
			if tc.rewriteAll {
				for _, task := range postTasks {
					require.Empty(t, task.DeleteFiles,
						"shared position delete should be removed exactly once")
				}
			} else {
				kept := false
				for _, task := range postTasks {
					if task.File.FilePath() == paths[1] {
						require.Len(t, task.DeleteFiles, 1,
							"surviving data file must retain its position delete")
						kept = true
					}
				}
				require.True(t, kept, "the other original data file must remain live")
			}
		})
	}
}

// An unexpected DV in a worker result must not be expunged when the
// referenced data file is not part of the rewrite. That would resurrect
// the row the DV deleted even though the worker never touched that file.
func TestRewriteFilesApplyResultKeepsUnrelatedDeletionVector(t *testing.T) {
	ctx := t.Context()
	tbl, dvTarget := seedV3TableWithDV(t)

	tasks, err := tbl.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	var targetDV iceberg.DataFile
	var otherTask *table.FileScanTask
	for i := range tasks {
		if tasks[i].File.FilePath() == dvTarget {
			require.Len(t, tasks[i].DeletionVectorFiles, 1)
			targetDV = tasks[i].DeletionVectorFiles[0]
		} else {
			otherTask = &tasks[i]
		}
	}
	require.NotNil(t, targetDV)
	require.NotNil(t, otherTask)

	result, err := table.ExecuteCompactionGroup(ctx, tbl,
		table.CompactionTaskGroup{Tasks: []table.FileScanTask{*otherTask}})
	require.NoError(t, err)
	require.NotEmpty(t, result.NewDataFiles)
	require.Empty(t, result.SafeDeletionVectors)
	// Simulate a bad or stale worker report that claims another group's
	// DV is safe to remove.
	result.SafeDeletionVectors = []iceberg.DataFile{targetDV}

	tx := tbl.NewTransaction()
	require.NoError(t, tx.NewRewrite(nil).ApplyResult(result).Commit(ctx))
	committed, err := tx.Commit(ctx)
	require.NoError(t, err)
	assertRowCount(t, committed, 3)

	postTasks, err := committed.Scan().PlanFiles(ctx)
	require.NoError(t, err)
	for _, task := range postTasks {
		if task.File.FilePath() == dvTarget {
			require.Len(t, task.DeletionVectorFiles, 1,
				"unrelated live data file must retain its deletion vector")
			return
		}
	}
	t.Fatal("deletion vector target disappeared from the table")
}
