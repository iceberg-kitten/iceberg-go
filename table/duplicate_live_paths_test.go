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

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRowDeltaRejectsAlreadyLiveDataPaths(t *testing.T) {
	t.Run("base snapshot", func(t *testing.T) {
		_, _, tbl := newExpireReplayTable(t, nil)
		tbl, _ = appendOnBranch(t, tbl, MainBranch, "duplicate")

		tx := tbl.NewTransaction()
		err := tx.NewRowDelta(nil).AddRows(retryCleanupFile(t, "duplicate")).Commit(t.Context())

		require.ErrorIs(t, err, ErrDuplicateDataFiles)
		require.ErrorContains(t, err, "already live")
		require.ErrorContains(t, err, retryCleanupFile(t, "duplicate").FilePath())
	})

	t.Run("previously staged snapshot", func(t *testing.T) {
		fs, _, tbl := newExpireReplayTable(t, nil)
		tx := tbl.NewTransaction()
		file := retryCleanupFile(t, "staged")

		require.NoError(t, tx.NewRowDelta(nil).AddRows(file).Commit(t.Context()))
		err := tx.NewRowDelta(nil).AddRows(file).Commit(t.Context())

		require.ErrorIs(t, err, ErrDuplicateDataFiles)
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, []string{"staged"}, branchFiles(t, fs, committed.Metadata(), MainBranch))
	})

	t.Run("path can be reused after removal", func(t *testing.T) {
		fs, _, tbl := newExpireReplayTable(t, nil)
		tbl, _ = appendOnBranch(t, tbl, MainBranch, "reused")
		file := retryCleanupFile(t, "reused")

		remove := tbl.NewTransaction()
		require.NoError(t, remove.ReplaceDataFilesByPath(t.Context(), []string{file.FilePath()}, nil, nil))
		tbl, err := remove.Commit(t.Context())
		require.NoError(t, err)

		tx := tbl.NewTransaction()
		require.NoError(t, tx.NewRowDelta(nil).AddRows(file).Commit(t.Context()))
		committed, err := tx.Commit(t.Context())
		require.NoError(t, err)
		assert.Equal(t, []string{"reused"}, branchFiles(t, fs, committed.Metadata(), MainBranch))
	})
}

func TestAddDataFilesRejectsAlreadyLivePaths(t *testing.T) {
	t.Run("existing snapshot", func(t *testing.T) {
		_, _, tbl := newExpireReplayTable(t, nil)
		tbl, _ = appendOnBranch(t, tbl, MainBranch, "duplicate")

		tx := tbl.NewTransaction()
		err := tx.AddDataFiles(t.Context(), []iceberg.DataFile{retryCleanupFile(t, "duplicate")}, nil)
		require.ErrorIs(t, err, ErrDuplicateDataFiles)
		require.ErrorContains(t, err, "already referenced by table")
	})

	t.Run("repeated in one call", func(t *testing.T) {
		_, _, tbl := newExpireReplayTable(t, nil)
		file := retryCleanupFile(t, "duplicate")
		tx := tbl.NewTransaction()

		err := tx.AddDataFiles(t.Context(), []iceberg.DataFile{file, file}, nil)
		require.ErrorIs(t, err, ErrDuplicateDataFiles)
		require.ErrorContains(t, err, "paths must be unique")
	})
}

func TestAddDataFilesChecksDuplicatePathsOnRetry(t *testing.T) {
	for _, tc := range []struct {
		name               string
		peerName           string
		removePeer         bool
		readdPeer          bool
		skipDuplicateCheck bool
		wantDuplicate      bool
		wantFiles          []string
	}{
		{name: "rejects concurrent live path", peerName: "writer", wantDuplicate: true},
		{name: "allows unrelated concurrent append", peerName: "peer", wantFiles: []string{"base", "peer", "writer"}},
		{name: "allows path after concurrent removal", peerName: "writer", removePeer: true, wantFiles: []string{"base", "writer"}},
		{name: "rejects path after concurrent re-add", peerName: "writer", removePeer: true, readdPeer: true, wantDuplicate: true},
		{name: "preserves explicit opt out", peerName: "writer", skipDuplicateCheck: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fs, cat, tbl := newExpireReplayTable(t, nil)
				tbl, _ = appendOnBranch(t, tbl, MainBranch, "base")

				tx := tbl.NewTransaction()
				var opts []WriteOption
				if tc.skipDuplicateCheck {
					opts = append(opts, WithoutDuplicateCheck())
				}
				file := retryCleanupFile(t, "writer")
				require.NoError(t, tx.AddDataFiles(t.Context(), []iceberg.DataFile{file}, nil, opts...))

				peerHead := peerAppend(t, fs, cat, MainBranch, tc.peerName)
				if tc.removePeer {
					peerTx := newOCCTable(t, cat.metadata, fs, cat).NewTransaction()
					peerFile := retryCleanupFile(t, tc.peerName)
					require.NoError(t, peerTx.ReplaceDataFilesByPath(t.Context(), []string{peerFile.FilePath()}, nil, nil))
					_, err := peerTx.Commit(t.Context())
					require.NoError(t, err)
					peerHead = refHead(t, cat.metadata, MainBranch)
				}
				if tc.readdPeer {
					peerHead = peerAppend(t, fs, cat, MainBranch, tc.peerName)
				}

				attemptsBefore := cat.attempts.Load()
				committed, err := tx.Commit(t.Context())
				if tc.wantDuplicate {
					require.ErrorIs(t, err, ErrTransactionUnusable)
					require.ErrorIs(t, err, ErrDuplicateDataFiles)
					require.NotErrorIs(t, err, ErrCommitFailed)
					assert.Contains(t, err.Error(), file.FilePath())
					assert.Equal(t, attemptsBefore+1, cat.attempts.Load(),
						"retry validator must reject before another catalog commit")
					assert.Equal(t, peerHead, refHead(t, cat.metadata, MainBranch))
					return
				}

				require.NoError(t, err)
				if tc.wantFiles != nil {
					assert.Equal(t, tc.wantFiles, branchFiles(t, fs, committed.Metadata(), MainBranch))
				}
			})
		})
	}
}
