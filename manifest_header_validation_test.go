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

package iceberg

import (
	"bytes"
	"fmt"
	"maps"
	"testing"

	"github.com/apache/iceberg-go/internal"
	"github.com/stretchr/testify/require"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

func manifestWithHeader(t *testing.T, version int, metadata map[string][]byte) []byte {
	t.Helper()

	partition, err := (avro.SchemaNode{Type: "record", Name: "r102"}).Schema()
	require.NoError(t, err)
	entrySchema, err := internal.NewManifestEntrySchema(partition, version)
	require.NoError(t, err)

	var out bytes.Buffer
	writer, err := ocf.NewWriter(&out, entrySchema, ocf.WithMetadata(metadata))
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	return out.Bytes()
}

func TestManifestReaderValidatesRequiredV2V3Header(t *testing.T) {
	for _, version := range []int{2, 3} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			valid := map[string][]byte{
				"format-version":    []byte(fmt.Sprint(version)),
				"content":           []byte("data"),
				"schema":            []byte(`{"type":"struct","fields":[]}`),
				"schema-id":         []byte("1"),
				"partition-spec":    []byte("[]"),
				"partition-spec-id": []byte("7"),
			}
			tests := []struct {
				name    string
				mutate  func(map[string][]byte)
				wantErr string
			}{
				{"valid", func(map[string][]byte) {}, ""},
				{"missing schema", func(m map[string][]byte) { delete(m, "schema") }, "'schema' metadata is required"},
				{"invalid schema", func(m map[string][]byte) { m["schema"] = []byte("broken") }, "'schema' metadata is invalid"},
				{"wrong schema shape", func(m map[string][]byte) { m["schema"] = []byte("[]") }, "'schema' metadata is invalid"},
				{"missing schema id", func(m map[string][]byte) { delete(m, "schema-id") }, "'schema-id' metadata is invalid"},
				{"invalid schema id", func(m map[string][]byte) { m["schema-id"] = []byte("x") }, "'schema-id' metadata is invalid"},
				{"missing partition spec", func(m map[string][]byte) { delete(m, "partition-spec") }, "'partition-spec' metadata is required"},
				{"invalid partition spec", func(m map[string][]byte) { m["partition-spec"] = []byte("broken") }, "'partition-spec' metadata is invalid"},
				{"wrong partition spec shape", func(m map[string][]byte) { m["partition-spec"] = []byte("{}") }, "'partition-spec' metadata is invalid"},
				{"missing partition spec id", func(m map[string][]byte) { delete(m, "partition-spec-id") }, "'partition-spec-id' metadata is invalid"},
				{"invalid partition spec id", func(m map[string][]byte) { m["partition-spec-id"] = []byte("bad") }, "'partition-spec-id' metadata is invalid"},
				{"mismatched partition spec id", func(m map[string][]byte) { m["partition-spec-id"] = []byte("8") }, "manifest list indicates 7"},
			}

			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					header := maps.Clone(valid)
					tc.mutate(header)
					contents := manifestWithHeader(t, version, header)
					file := &manifestFile{version: version, SpecID: 7, Content: ManifestContentData}

					for _, projected := range []bool{false, true} {
						name := "full"
						if projected {
							name = "projected"
						}
						t.Run(name, func(t *testing.T) {
							var (
								reader *ManifestReader
								err    error
							)
							if projected {
								reader, err = NewManifestReaderWithProjection(file, bytes.NewReader(contents), ManifestEntryProjection{})
							} else {
								reader, err = NewManifestReader(file, bytes.NewReader(contents))
							}
							if tc.wantErr != "" {
								require.ErrorContains(t, err, tc.wantErr)
								require.Nil(t, reader)
								return
							}
							require.NoError(t, err)
							require.NoError(t, reader.Close())
						})
					}
				})
			}
		})
	}
}

func TestManifestReaderAllowsV1HeaderInV3ManifestList(t *testing.T) {
	// Old manifests can be reused by later table versions without rewriting
	// them. V1 does not require either the schema ID or the partition spec ID.
	metadata := map[string][]byte{
		"schema":         []byte(`{"type":"struct","fields":[]}`),
		"partition-spec": []byte("[]"),
	}
	contents := manifestWithHeader(t, 1, metadata)
	file := &manifestFile{version: 3, SpecID: 7, Content: ManifestContentData}

	reader, err := NewManifestReader(file, bytes.NewReader(contents))
	require.NoError(t, err)
	require.Equal(t, 1, reader.Version())
	require.NoError(t, reader.Close())
}
