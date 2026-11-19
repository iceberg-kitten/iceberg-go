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

package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestCatalogLoadPassesScopedFileIORegistryToREST(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/config", serveEmptyConfig)
	server := httptest.NewServer(mux)
	defer server.Close()

	registry := &iceio.Registry{}
	props := iceberg.Properties{"uri": server.URL, "type": "rest"}
	loaded, err := catalog.Load(t.Context(), "scoped", props, catalog.WithIORegistry(registry))
	require.NoError(t, err)
	cat, ok := loaded.(*Catalog)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, cat.Close()) })
	require.Same(t, registry, cat.ioRegistry)

	defaultLoaded, err := catalog.Load(t.Context(), "default", props)
	require.NoError(t, err)
	defaultCat, ok := defaultLoaded.(*Catalog)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, defaultCat.Close()) })
	require.Nil(t, defaultCat.ioRegistry)

	tbl, err := cat.tableFromResponse(t.Context(), []string{"db", "tbl"},
		nil, "file:///warehouse/metadata.json", nil, nil, false, nil, nil)
	require.NoError(t, err)
	_, err = tbl.FS(t.Context())
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
}
