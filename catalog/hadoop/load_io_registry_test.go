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

package hadoop

import (
	"context"
	"net/url"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestCatalogLoadUsesHadoopScopedFileIORegistry(t *testing.T) {
	const scheme = "hadoop-loaded-scope"
	filesystem := &stubHadoopCatalogFS{}
	registry := &iceio.Registry{}
	require.NoError(t, registry.Register(scheme,
		func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
			return filesystem, nil
		}))

	props := iceberg.Properties{
		"type": "hadoop", "warehouse": scheme + "://bucket/warehouse",
		"allow-unsafe-commits": "true",
	}
	loaded, err := catalog.Load(t.Context(), "isolated", props, catalog.WithIORegistry(registry))
	require.NoError(t, err)
	cat, ok := loaded.(*Catalog)
	require.True(t, ok)
	t.Cleanup(func() { require.NoError(t, cat.Close()) })
	require.Same(t, registry, cat.ioRegistry)
	require.Same(t, filesystem, cat.filesystem)

	_, err = catalog.Load(t.Context(), "default", props)
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
	_, err = catalog.Load(t.Context(), "empty", iceberg.Properties{
		"type": "hadoop", "warehouse": t.TempDir(),
	}, catalog.WithIORegistry(&iceio.Registry{}))
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
}
