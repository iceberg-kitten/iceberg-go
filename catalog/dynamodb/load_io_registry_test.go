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

package dynamodb

import (
	"context"
	"net/url"
	"testing"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func TestDynamoDBFileSystemUsesScopedRegistry(t *testing.T) {
	const scheme = "dynamo-scoped"
	filesystem := iceio.NewMemFS()
	registry := &iceio.Registry{}
	require.NoError(t, registry.Register(scheme,
		func(context.Context, *url.URL, map[string]string) (iceio.IO, error) {
			return filesystem, nil
		}))

	cat := &Catalog{ioRegistry: registry}
	loaded, err := cat.fileSystem(nil, scheme+"://bucket/table")(t.Context())
	require.NoError(t, err)
	require.Same(t, filesystem, loaded)

	_, err = (&Catalog{}).fileSystem(nil, scheme+"://bucket/table")(t.Context())
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
	_, err = (&Catalog{ioRegistry: &iceio.Registry{}}).fileSystem(nil, "file:///tmp/table")(t.Context())
	require.ErrorIs(t, err, iceio.ErrIOSchemeNotFound)
}
