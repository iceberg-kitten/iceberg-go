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

package table

import (
	"testing"
	"testing/synctest"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Write a real Parquet file for the path-based API. The pre-built API uses
// retryCleanupFile, whose metadata is sufficient without opening its file.
func writeConcurrentImportParquet(t *testing.T, fs *memIO, path string) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
	}, nil)
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	defer builder.Release()
	builder.Append(1)
	col := builder.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{col}, 1)
	defer rec.Release()
	tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	out, err := fs.Create(t.Context(), path)
	require.NoError(t, err)
	require.NoError(t, pqarrow.WriteTable(tbl, out, 1, nil, pqarrow.DefaultWriterProps()))
	require.NoError(t, out.Close())
}

type concurrentImportStage struct {
	name  string
	stage func(*testing.T, *Transaction, *memIO, string)
}

var concurrentImportStages = []concurrentImportStage{
	{
		name: "AddDataFiles",
		stage: func(t *testing.T, tx *Transaction, _ *memIO, path string) {
			file := retryCleanupFile(t, "shared")
			require.Equal(t, path, file.FilePath())
			require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{file}, nil))
		},
	},
	{
		name: "AddDataFilesByPath",
		stage: func(t *testing.T, tx *Transaction, fs *memIO, path string) {
			writeConcurrentImportParquet(t, fs, path)
			require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{path}, nil, false))
		},
	},
}

func TestAddDataFilesRejectConcurrentDuplicatePaths(t *testing.T) {
	modes := []struct {
		name  string
		props iceberg.Properties
	}{
		{name: "fast append", props: iceberg.Properties{ManifestMergeEnabledKey: "false"}},
		{name: "merge append", props: iceberg.Properties{
			ManifestMergeEnabledKey: "true",
			ManifestMinMergeCountKey: "2",
		}},
	}
	for _, stage := range concurrentImportStages {
		for _, mode := range modes {
			t.Run(stage.name+"/"+mode.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					fs, cat, tbl := newExpireReplayTable(t, mode.props)
					tbl, _ = appendOnBranch(t, tbl, MainBranch, "base")
					tx := tbl.NewTransaction()
					file := retryCleanupFile(t, "shared")
					stage.stage(t, tx, fs, file.FilePath())

					peerHead := peerAppend(t, fs, cat, MainBranch, "shared")
					attemptsBefore := cat.attempts.Load()
					_, err := tx.Commit(t.Context())
					require.ErrorIs(t, err, ErrTransactionUnusable)
					require.ErrorIs(t, err, ErrDuplicateDataFiles)
					require.NotErrorIs(t, err, ErrCommitFailed)
					assert.Contains(t, err.Error(), file.FilePath())
					assert.Equal(t, attemptsBefore+1, cat.attempts.Load(),
						"the collision must fail before a second catalog attempt")
					assert.Equal(t, peerHead, refHead(t, cat.metadata, MainBranch))
				})
			})
		}
	}
}

func TestAddDataFilesAllowsUnrelatedConcurrentAppend(t *testing.T) {
	for _, stage := range concurrentImportStages {
		t.Run(stage.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fs, cat, tbl := newExpireReplayTable(t, nil)
				tbl, _ = appendOnBranch(t, tbl, MainBranch, "base")
				tx := tbl.NewTransaction()
				stage.stage(t, tx, fs, retryCleanupFile(t, "shared").FilePath())
				peerAppend(t, fs, cat, MainBranch, "other")

				committed, err := tx.Commit(t.Context())
				require.NoError(t, err)
				assert.Equal(t, []string{"base", "other", "shared"},
					branchFiles(t, fs, committed.Metadata(), MainBranch))
			})
		})
	}
}

func TestAddDataFilesAllowsPathRemovedByConcurrentCommit(t *testing.T) {
	for _, stage := range concurrentImportStages {
		t.Run(stage.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fs, cat, tbl := newExpireReplayTable(t, nil)
				tbl, _ = appendOnBranch(t, tbl, MainBranch, "base")
				tx := tbl.NewTransaction()
				file := retryCleanupFile(t, "shared")
				stage.stage(t, tx, fs, file.FilePath())
				peerAppend(t, fs, cat, MainBranch, "shared")

				peerTx := newOCCTable(t, cat.metadata, fs, cat).NewTransaction()
				require.NoError(t, peerTx.ReplaceDataFilesByPath(
					t.Context(), []string{file.FilePath()}, nil, nil))
				_, err := peerTx.Commit(t.Context())
				require.NoError(t, err)

				committed, err := tx.Commit(t.Context())
				require.NoError(t, err)
				assert.Equal(t, []string{"base", "shared"},
					branchFiles(t, fs, committed.Metadata(), MainBranch))
			})
		})
	}
}

func TestAddDataFilesExplicitDuplicateCheckOptOuts(t *testing.T) {
	t.Run("WithoutDuplicateCheck", func(t *testing.T) {
		_, _, tbl := newExpireReplayTable(t, nil)
		tx := tbl.NewTransaction()
		require.NoError(t, tx.AddDataFiles(t.Context(),
			[]iceberg.DataFile{retryCleanupFile(t, "shared")}, nil, WithoutDuplicateCheck()))
		assert.Empty(t, tx.validators)
	})

	t.Run("ignoreDuplicates", func(t *testing.T) {
		fs, _, tbl := newExpireReplayTable(t, nil)
		tx := tbl.NewTransaction()
		path := retryCleanupFile(t, "shared").FilePath()
		writeConcurrentImportParquet(t, fs, path)
		require.NoError(t, tx.AddDataFilesByPath(t.Context(), []string{path}, nil, true))
		assert.Empty(t, tx.validators)
	})
}
