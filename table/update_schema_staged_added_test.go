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

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

func TestUpdateSchemaUpdatesAddedColumn(t *testing.T) {
	txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

	schema, err := NewUpdateSchema(txn, true, false).
		AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
		UpdateColumn([]string{"fresh"}, ColumnUpdate{
			FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int64},
			Doc:       iceberg.Optional[string]{Valid: true, Val: "first"},
		}).
		UpdateColumn([]string{"fresh"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "final"},
			WriteDefault: iceberg.Optional[iceberg.Literal]{
				Valid: true, Val: iceberg.Int64Literal(7),
			},
		}).
		Apply()
	require.NoError(t, err)

	field, ok := schema.FindFieldByName("fresh")
	require.True(t, ok)
	require.True(t, field.Type.Equals(iceberg.PrimitiveTypes.Int64))
	require.Equal(t, "final", field.Doc)
	require.Equal(t, int64(7), field.WriteDefault)
	require.Nil(t, field.InitialDefault)
}

func TestUpdateSchemaUpdatesAddedNestedColumnAndMoves(t *testing.T) {
	txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

	schema, err := NewUpdateSchema(txn, true, false).
		AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
		UpdateColumn([]string{"address", "country"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "country code"},
		}).
		MoveFirst([]string{"address", "country"}).
		Apply()
	require.NoError(t, err)

	parent, ok := schema.FindFieldByName("address")
	require.True(t, ok)
	structType, ok := parent.Type.(*iceberg.StructType)
	require.True(t, ok)
	require.Equal(t, "country", structType.Field(0).Name)
	require.Equal(t, "country code", structType.Field(0).Doc)
	require.Equal(t, "city", structType.Field(1).Name)
}

func TestUpdateSchemaRenamesAddedColumnThenUpdatesAndMoves(t *testing.T) {
	txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()

	schema, err := NewUpdateSchema(txn, true, false).
		AddColumn([]string{"temporary"}, iceberg.PrimitiveTypes.String, "", false, nil).
		RenameColumn([]string{"temporary"}, "renamed").
		UpdateColumn([]string{"renamed"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "after rename"},
		}).
		MoveFirst([]string{"renamed"}).
		Apply()
	require.NoError(t, err)

	_, exists := schema.FindFieldByName("temporary")
	require.False(t, exists)
	field, exists := schema.FindFieldByName("renamed")
	require.True(t, exists)
	require.Equal(t, "after rename", field.Doc)
	require.Equal(t, "renamed", schema.Field(0).Name)
}

func TestUpdateSchemaRequiresDefaultForNewRequiredColumn(t *testing.T) {
	t.Run("defaulted addition", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		schema, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("unknown")).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Valid: true, Val: true},
			}).
			Apply()
		require.NoError(t, err)
		field, ok := schema.FindFieldByName("fresh")
		require.True(t, ok)
		require.True(t, field.Required)
		require.Equal(t, "unknown", field.InitialDefault)
		require.Equal(t, "unknown", field.WriteDefault)
	})

	t.Run("missing default", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		_, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Valid: true, Val: true},
			}).
			Apply()
		require.ErrorContains(t, err, "optional to required")
	})

	t.Run("cannot clear required default", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		_, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.String, "", true, iceberg.StringLiteral("unknown")).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true},
			}).
			Apply()
		require.ErrorContains(t, err, "required column")
	})

	t.Run("must keep write default when becoming required", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		_, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.String, "", false, iceberg.StringLiteral("unknown")).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true},
			}).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				Required: iceberg.Optional[bool]{Valid: true, Val: true},
			}).
			Apply()
		require.ErrorContains(t, err, "required added column has no write-default")
	})

	t.Run("make optional and clear default together", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		schema, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.String, "", true, iceberg.StringLiteral("unknown")).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				Required:     iceberg.Optional[bool]{Valid: true, Val: false},
				WriteDefault: iceberg.Optional[iceberg.Literal]{Valid: true},
			}).
			Apply()
		require.NoError(t, err)
		field, ok := schema.FindFieldByName("fresh")
		require.True(t, ok)
		require.False(t, field.Required)
		require.Equal(t, "unknown", field.InitialDefault)
		require.Nil(t, field.WriteDefault)
	})
}

func TestUpdateSchemaAddedFieldValidation(t *testing.T) {
	t.Run("illegal type narrowing", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		_, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.Int64, "", false, nil).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				FieldType: iceberg.Optional[iceberg.Type]{Valid: true, Val: iceberg.PrimitiveTypes.Int32},
			}).
			Apply()
		require.ErrorContains(t, err, "cannot promote")
	})

	t.Run("rename collision", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		_, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.String, "", false, nil).
			AddColumn([]string{"other"}, iceberg.PrimitiveTypes.String, "", false, nil).
			RenameColumn([]string{"fresh"}, "other").
			Apply()
		require.ErrorContains(t, err, "cannot rename field to added field")
	})

	t.Run("case insensitive lookup", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		schema, err := NewUpdateSchema(txn, false, false).
			AddColumn([]string{"Fresh"}, iceberg.PrimitiveTypes.String, "", false, nil).
			UpdateColumn([]string{"fresh"}, ColumnUpdate{
				Doc: iceberg.Optional[string]{Valid: true, Val: "case insensitive"},
			}).
			Apply()
		require.NoError(t, err)
		field, ok := schema.FindFieldByName("Fresh")
		require.True(t, ok)
		require.Equal(t, "case insensitive", field.Doc)
	})
}

func TestUpdateSchemaCommittedAddedColumnChange(t *testing.T) {
	txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
	err := NewUpdateSchema(txn, true, false).
		AddColumn([]string{"fresh"}, iceberg.PrimitiveTypes.Int32, "", false, nil).
		UpdateColumn([]string{"fresh"}, ColumnUpdate{
			Doc: iceberg.Optional[string]{Valid: true, Val: "committed"},
		}).
		Commit()
	require.NoError(t, err)

	meta, err := txn.txnMeta()
	require.NoError(t, err)
	field, ok := meta.CurrentSchema().FindFieldByName("fresh")
	require.True(t, ok)
	require.Equal(t, "committed", field.Doc)
}

func TestUpdateSchemaAddedNestedMoveRelativeToSibling(t *testing.T) {
	t.Run("MoveAfter from AddColumn", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		schema, err := NewUpdateSchema(txn, true, false).
			AddColumn([]string{"address", "country"}, iceberg.PrimitiveTypes.String, "", false, nil).
			MoveAfter([]string{"address", "country"}, []string{"address", "city"}).
			Apply()
		require.NoError(t, err)
		parent, ok := schema.FindFieldByName("address")
		require.True(t, ok)
		fields := parent.Type.(*iceberg.StructType).Fields()
		require.Equal(t, []string{"city", "country", "zip"}, []string{fields[0].Name, fields[1].Name, fields[2].Name})
	})

	t.Run("MoveBefore from UnionByNameWith", func(t *testing.T) {
		txn := New([]string{"id"}, testMetadata, "", nil, nil).NewTransaction()
		incoming := iceberg.NewSchema(0, iceberg.NestedField{
			ID: 4, Name: "address", Type: iceberg.NewStructType(
				iceberg.NestedField{ID: 5, Name: "city", Type: iceberg.PrimitiveTypes.String},
				iceberg.NestedField{ID: 6, Name: "zip", Type: iceberg.PrimitiveTypes.String},
				iceberg.NestedField{ID: 7, Name: "country", Type: iceberg.PrimitiveTypes.String},
			),
		})
		schema, err := NewUpdateSchema(txn, true, false).
			UnionByNameWith(incoming).
			MoveBefore([]string{"address", "country"}, []string{"address", "zip"}).
			Apply()
		require.NoError(t, err)
		parent, ok := schema.FindFieldByName("address")
		require.True(t, ok)
		fields := parent.Type.(*iceberg.StructType).Fields()
		require.Equal(t, []string{"city", "country", "zip"}, []string{fields[0].Name, fields[1].Name, fields[2].Name})
	})
}
