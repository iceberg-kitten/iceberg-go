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

package catalog_test

import (
	"context"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestLoadFileIORegistryIsScopedToOneCall(t *testing.T) {
	registrars := catalog.NewRegistry()
	var seen []*iceio.Registry
	require.NoError(t, registrars.Register("scoped-io", catalog.RegistrarFunc(
		func(ctx context.Context, _ string, _ iceberg.Properties) (catalog.Catalog, error) {
			seen = append(seen, catalog.IORegistryFromLoadContext(ctx))

			return nil, nil
		},
	)))

	first, second := &iceio.Registry{}, &iceio.Registry{}
	props := iceberg.Properties{"type": "scoped-io"}
	_, err := registrars.Load(t.Context(), "test", props, catalog.WithIORegistry(first))
	require.NoError(t, err)
	_, err = registrars.Load(t.Context(), "test", props, catalog.WithIORegistry(second))
	require.NoError(t, err)
	_, err = registrars.Load(t.Context(), "test", props)
	require.NoError(t, err)
	_, err = registrars.Load(t.Context(), "test", props, catalog.WithIORegistry(nil))
	require.NoError(t, err)

	require.Len(t, seen, 4)
	require.Same(t, first, seen[0])
	require.Same(t, second, seen[1])
	require.Nil(t, seen[2])
	require.Nil(t, seen[3])
	require.Equal(t, iceberg.Properties{"type": "scoped-io"}, props,
		"registry configuration must not become a catalog property")
}

func TestGlobalCatalogLoadAcceptsScopedFileIORegistry(t *testing.T) {
	const name = "test-global-io-load"
	scoped := &iceio.Registry{}
	var seen *iceio.Registry
	catalog.Register(name, catalog.RegistrarFunc(
		func(ctx context.Context, _ string, _ iceberg.Properties) (catalog.Catalog, error) {
			seen = catalog.IORegistryFromLoadContext(ctx)

			return nil, nil
		},
	))
	t.Cleanup(func() { catalog.Unregister(name) })

	_, err := catalog.Load(t.Context(), "test", iceberg.Properties{"type": name},
		catalog.WithIORegistry(scoped))
	require.NoError(t, err)
	require.Same(t, scoped, seen)

	_, err = catalog.Load(t.Context(), "test", iceberg.Properties{"type": name})
	require.NoError(t, err)
	require.Nil(t, seen, "a scoped load must not change the default registry")
}
