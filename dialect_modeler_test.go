// Copyright 2018 Eryx <evorui аt gmail dοt cοm>, All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pgsqlgo

import (
	"database/sql/driver"
	"testing"

	"github.com/lynkdb/lynkapi/go/lynktable/modeler"
)

const (
	auditCompositeIdx = "ci_t__user_id_created_at_idx"

	// what pg_indexes reports for an index created by TableSync
	auditCompositeDef = "CREATE INDEX " + auditCompositeIdx +
		" ON public.ci_t USING btree (user_id, created_at)"
)

// catalog answers for a database already holding ci_t with the composite index
func auditCatalogCiT() []fakeRows {
	return []fakeRows{
		{match: "table_type = 'BASE TABLE'", cols: []string{"table_name"}, vals: [][]driver.Value{{"ci_t"}}},
		{match: "table_constraints", cols: []string{"column_name"}},
		{match: "pg_indexes", cols: []string{"indexname", "indexdef"}, vals: [][]driver.Value{
			{auditCompositeIdx, auditCompositeDef},
		}},
		{match: "INFORMATION_SCHEMA.columns", cols: []string{
			"column_name", "is_nullable", "column_default", "udt_name",
			"character_maximum_length", "numeric_precision", "numeric_scale",
		}, vals: [][]driver.Value{
			{"user_id", "YES", nil, "int8", nil, int64(64), int64(0)},
			{"created_at", "YES", nil, "int8", nil, int64(64), int64(0)},
		}},
	}
}

func auditTableCiT() *modeler.Table {
	tbl := modeler.NewTable("ci_t", "", "UTF8")
	tbl.AddColumn(modeler.NewColumn("user_id", "int64", "", ""))
	tbl.AddColumn(modeler.NewColumn("created_at", "int64", "", ""))
	tbl.AddIndex(modeler.NewIndex(modeler.IndexTypeIndex, []string{"user_id", "created_at"}))
	return tbl
}

func TestIndexListKeepsColumnOrder(t *testing.T) {

	_, dc := newFakeConnector(auditCatalogCiT()...)

	idxs, err := dc.Modeler().IndexList("ci_t")
	if err != nil {
		t.Fatal(err)
	}

	if len(idxs) != 1 {
		t.Fatalf("indexes: got %d, want 1", len(idxs))
	}

	// the name key must match what TableSync created from the declared order
	if got := idxs[0].NameKey("ci_t"); got != auditCompositeIdx {
		t.Errorf("name key: got %s, want %s (cols %v)", got, auditCompositeIdx, idxs[0].Columns)
	}
}

// An unchanged schema must not trigger any index DDL on the second sync.
func TestSchemaSyncKeepsCompositeIndex(t *testing.T) {

	db, dc := newFakeConnector(auditCatalogCiT()...)

	if err := dc.Modeler().SchemaSync(&modeler.Schema{Tables: []*modeler.Table{auditTableCiT()}}); err != nil {
		t.Fatal(err)
	}

	for _, stmt := range []string{"DROP INDEX", "CREATE INDEX", "ALTER TABLE", "CREATE TABLE"} {
		if db.has(stmt) {
			t.Errorf("unchanged schema issued %q: %v", stmt, db.stmts)
		}
	}
}
