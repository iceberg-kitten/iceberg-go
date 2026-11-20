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

package io_test

import (
	"context"
	"io"
	"io/fs"
	"strings"
	"testing"

	icebergio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestMemIO_ClosedWriterCannotOverwriteNewerFile(t *testing.T) {
	ctx := context.Background()
	memIO := icebergio.NewMemFS()
	const location = "mem://bucket/metadata/v1.metadata.json"

	writer, err := memIO.Create(ctx, location)
	require.NoError(t, err)
	_, err = writer.Write([]byte("old metadata"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	// Another writer publishes an updated version of the same path.
	require.NoError(t, memIO.WriteFile(ctx, location, []byte("new metadata")))

	n, err := writer.Write([]byte(" stale"))
	require.Zero(t, n)
	require.ErrorIs(t, err, fs.ErrClosed)

	n64, err := writer.ReadFrom(strings.NewReader(" stale"))
	require.Zero(t, n64)
	require.ErrorIs(t, err, fs.ErrClosed)

	// Closing a stale writer again must not republish its old buffer.
	require.ErrorIs(t, writer.Close(), fs.ErrClosed)

	file, err := memIO.Open(ctx, location)
	require.NoError(t, err)
	defer file.Close()
	content, err := io.ReadAll(file)
	require.NoError(t, err)
	require.Equal(t, "new metadata", string(content))
}
