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

package sql_test

import (
	"context"
	"net/url"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun/driver/sqliteshim"
)

func TestCatalogLoadUsesSQLScopedFileIORegistry(t *testing.T) {
	const scheme = "sql-loaded-scope"
	filesystem := iceio.NewMemFS()
	registry := &iceio.Registry{}
	require.NoError(t, registry.Register(scheme,
		func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
			return filesystem, nil
		}))

	props := iceberg.Properties{
		"type":           "sql",
		"uri":            "sql://" + filepath.ToSlash(filepath.Join(t.TempDir(), "catalog.db")),
		"warehouse":      scheme + "://bucket/warehouse",
		sqlcat.DriverKey:  sqliteshim.ShimName,
		sqlcat.DialectKey: string(sqlcat.SQLite),
	}
	loaded, err := catalog.Load(t.Context(), "isolated", props, catalog.WithIORegistry(registry))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, loaded.Close()) })

	require.NoError(t, loaded.CreateNamespace(t.Context(), []string{"db"}, nil))
	schema := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true})
	created, err := loaded.CreateTable(t.Context(), []string{"db", "tbl"}, schema)
	require.NoError(t, err)
	fs, err := created.FS(t.Context())
	require.NoError(t, err)
	require.Same(t, filesystem, fs)

	metadata, err := filesystem.Open(t.Context(), created.MetadataLocation())
	require.NoError(t, err)
	require.NoError(t, metadata.Close())
	_, err = iceio.LoadFS(t.Context(), nil, created.MetadataLocation())
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
}
