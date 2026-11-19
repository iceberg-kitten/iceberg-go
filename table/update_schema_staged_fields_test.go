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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package table

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

func stagedSchemaUpdate(t *testing.T, caseSensitive bool) *UpdateSchema {
	t.Helper()

	txn := New([]string{"test"}, testMetadata, "", nil, nil).NewTransaction()

	return NewUpdateSchema(txn, caseSensitive, false)
}

func nestedStagedFieldNames(t *testing.T, schema *iceberg.Schema, parent string) []string {
	t.Helper()

	field, ok := schema.FindFieldByName(parent)
	require.True(t, ok)
	structType, ok := field.Type.(*iceberg.StructType)
	require.True(t, ok)

	names := make([]string, 0, structType.NumFields())
	for _, child := range structType.Fields() {
		names = append(names, child.Name)
	}

	return names
}

func TestUpdateSchemaCanUpdateAddedColumns(t *testing.T) {
	t.Run("top-level type, doc and write default across operations", func(t *testing.T) {
		schema, err := stagedSchemaUpdate(t, true).
			AddColumn([]string{"score"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
			UpdateColumn([]string{"score"}, ColumnUpdate{
				FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64},
			}).
			UpdateColumn([]string{"score"}, ColumnUpdate{
				Doc:          iceberg.Optional[string]{Valid: true, Val: "Final score"},
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral(int64(42))},
			}).
			Apply()
		require.NoError(t, err)

		field, ok := schema.FindFieldByName("score")
		require.True(t, ok)
		require.Equal(t, iceberg.PrimitiveTypes.Int64, field.Type)
		require.Equal(t, "Final score", field.Doc)
		require.Equal(t, int64(42), field.WriteDefault)
	})

	t.Run("nested doc and required", func(t *testing.T) {
		update := NewUpdateSchema(New([]string{"test"}, testMetadata, "", nil, nil).NewTransaction(), true, true)
		schema, err := update.
			AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"address", "country"}, ColumnUpdate{
				Doc:      iceberg.Optional[string]{Valid: true, Val: "Country code"},
				Required: iceberg.Optional[bool]{Valid: true, Val: true},
			}).
			Apply()
		require.NoError(t, err)

		field, ok := schema.FindFieldByName("address.country")
		require.True(t, ok)
		require.Equal(t, "Country code", field.Doc)
		require.True(t, field.Required)
	})

	t.Run("case-insensitive staged field lookup", func(t *testing.T) {
		schema, err := stagedSchemaUpdate(t, false).
			AddColumn([]string{"address", "Country"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"ADDRESS", "country"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Valid: true, Val: "Two-letter code"},
			}).
			MoveFirst([]string{"ADDRESS", "COUNTRY"}).
			Apply()
		require.NoError(t, err)

		field, ok := schema.FindFieldByName("address.Country")
		require.True(t, ok)
		require.Equal(t, "Two-letter code", field.Doc)
		require.Equal(t, []string{"Country", "city", "zip"}, nestedStagedFieldNames(t, schema, "address"))
	})

	t.Run("reject invalid promotion", func(t *testing.T) {
		_, err := stagedSchemaUpdate(t, true).
			AddColumn([]string{"score"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
			UpdateColumn([]string{"score"}, ColumnUpdate{
				FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.String},
			}).
			Apply()
		require.ErrorContains(t, err, "cannot promote")
	})

	t.Run("reject invalid write default", func(t *testing.T) {
		_, err := stagedSchemaUpdate(t, true).
			AddColumn([]string{"score"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
			UpdateColumn([]string{"score"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.NewLiteral("wrong type")},
			}).
			Apply()
		require.ErrorContains(t, err, "invalid write-default")
	})

	t.Run("renaming added fields remains unsupported", func(t *testing.T) {
		_, err := stagedSchemaUpdate(t, true).
			AddColumn([]string{"score"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
			RenameColumn([]string{"score"}, "points").
			Apply()
		require.ErrorContains(t, err, "cannot rename field added in the same update")
	})
}

func TestUpdateSchemaMovesNewNestedColumns(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*UpdateSchema) *UpdateSchema
		want   []string
	}{
		{
			name: "move first",
			change: func(u *UpdateSchema) *UpdateSchema {
				return u.MoveFirst([]string{"address", "country"})
			},
			want: []string{"country", "city", "zip"},
		},
		{
			name: "move before existing sibling",
			change: func(u *UpdateSchema) *UpdateSchema {
				return u.MoveBefore([]string{"address", "country"}, []string{"address", "zip"})
			},
			want: []string{"city", "country", "zip"},
		},
		{
			name: "move after existing sibling",
			change: func(u *UpdateSchema) *UpdateSchema {
				return u.MoveAfter([]string{"address", "country"}, []string{"address", "city"})
			},
			want: []string{"city", "country", "zip"},
		},
		{
			name: "move existing sibling after new field",
			change: func(u *UpdateSchema) *UpdateSchema {
				return u.MoveAfter([]string{"address", "city"}, []string{"address", "country"})
			},
			want: []string{"zip", "country", "city"},
		},
		{
			name: "move newly added sibling before another addition",
			change: func(u *UpdateSchema) *UpdateSchema {
				return u.AddColumn([]string{"address", "region"}, iceberg.PrimitiveTypes.String, "", false, nil).
					MoveBefore([]string{"address", "region"}, []string{"address", "country"})
			},
			want: []string{"city", "zip", "region", "country"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema, err := tc.change(stagedSchemaUpdate(t, true).
				AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil)).
				Apply()
			require.NoError(t, err)
			require.Equal(t, tc.want, nestedStagedFieldNames(t, schema, "address"))
		})
	}

	t.Run("cross-parent move is rejected", func(t *testing.T) {
		_, err := stagedSchemaUpdate(t, true).
			AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
			MoveBefore([]string{"address", "country"}, []string{"name"}).
			Apply()
		require.ErrorContains(t, err, "not a child of the parent")
	})
}

func TestUpdateSchemaMovesAndUpdatesUnionAddedNestedField(t *testing.T) {
	current := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "address", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
		)},
	)
	incoming := iceberg.NewSchema(1,
		iceberg.NestedField{ID: 1, Name: "address", Type: iceberg.NewStructType(
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 3, Name: "country", Type: iceberg.PrimitiveTypes.String},
		)},
	)

	schema, err := NewUpdateSchema(unionTxn(t, current), true, false).
		UnionByNameWith(incoming).
		UpdateColumn([]string{"address", "country"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "Country code"},
		}).
		MoveBefore([]string{"address", "country"}, []string{"address", "city"}).
		Apply()
	require.NoError(t, err)
	require.Equal(t, []string{"country", "city"}, nestedStagedFieldNames(t, schema, "address"))
	field, ok := schema.FindFieldByName("address.country")
	require.True(t, ok)
	require.Equal(t, "Country code", field.Doc)
}

func TestUpdateSchemaCommitsUpdatedAndMovedNestedAddition(t *testing.T) {
	txn := New([]string{"test"}, testMetadata, "", nil, nil).NewTransaction()
	err := NewUpdateSchema(txn, true, false).
		AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
		UpdateColumn([]string{"address", "country"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "Country code"},
		}).
		MoveFirst([]string{"address", "country"}).
		Commit()
	require.NoError(t, err)

	meta, err := txn.txnMeta()
	require.NoError(t, err)
	schema := meta.CurrentSchema()
	require.Equal(t, []string{"country", "city", "zip"}, nestedStagedFieldNames(t, schema, "address"))
	field, ok := schema.FindFieldByName("address.country")
	require.True(t, ok)
	require.Equal(t, "Country code", field.Doc)
}
