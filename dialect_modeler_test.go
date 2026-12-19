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
	"errors"
	"strings"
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
		{
			match: "table_type = 'BASE TABLE'",
			cols:  []string{"table_name"},
			vals:  [][]driver.Value{{"ci_t"}},
		},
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

	if err := dc.Modeler().
		SchemaSync(&modeler.Schema{Tables: []*modeler.Table{auditTableCiT()}}); err != nil {
		t.Fatal(err)
	}

	for _, stmt := range []string{"DROP INDEX", "CREATE INDEX", "ALTER TABLE", "CREATE TABLE"} {
		if db.has(stmt) {
			t.Errorf("unchanged schema issued %q: %v", stmt, db.stmts)
		}
	}
}

func TestIndexDel(t *testing.T) {

	tests := []struct {
		index *modeler.Index
		sql   string
	}{
		{
			// TableSync creates unique indexes as table constraints
			index: modeler.NewIndex(modeler.IndexTypeUnique, []string{"email"}),
			sql:   `ALTER TABLE "uq_t" DROP CONSTRAINT IF EXISTS "uq_t__email_uni"; DROP INDEX IF EXISTS "uq_t__email_uni"`,
		},
		{
			index: modeler.NewIndex(modeler.IndexTypeIndex, []string{"email"}),
			sql:   `ALTER TABLE "uq_t" DROP CONSTRAINT IF EXISTS "uq_t__email_idx"; DROP INDEX IF EXISTS "uq_t__email_idx"`,
		},
		{
			// a primary key is never dropped
			index: modeler.NewIndex(modeler.IndexTypePrimaryKey, []string{"id"}),
		},
	}

	for _, test := range tests {

		db, dc := newFakeConnector()

		if err := dc.Modeler().IndexDel("uq_t", test.index); err != nil {
			t.Errorf("IndexDel %s: %v", test.index.Type, err)
		}

		if got := db.last(); got != test.sql {
			t.Errorf("IndexDel %s: got %s, want %s", test.index.Type, got, test.sql)
		}
	}
}

func TestIndexSet(t *testing.T) {

	db, dc := newFakeConnector()

	index := modeler.NewIndex(modeler.IndexTypeUnique, []string{"email"})
	if err := dc.Modeler().IndexSet("uq_t", index); err != nil {
		t.Fatal(err)
	}

	want := `ALTER TABLE "uq_t" DROP CONSTRAINT IF EXISTS "uq_t__email_uni"; DROP INDEX IF EXISTS "uq_t__email_uni"; CREATE UNIQUE INDEX "uq_t__email_uni" ON "uq_t" ("email")`
	if got := db.last(); got != want {
		t.Errorf("IndexSet: got %s, want %s", got, want)
	}
}

func TestColumnDefaultSql(t *testing.T) {

	tests := []struct {
		col *modeler.Column
		out string
	}{
		{&modeler.Column{Type: "int64", Default: "0"}, "0"},
		{&modeler.Column{Type: "int64", Default: "-1"}, "-1"},
		{&modeler.Column{Type: "decimal", Default: "-12.34"}, "-12.34"},
		{&modeler.Column{Type: "bool", Default: "false"}, "false"},
		{&modeler.Column{Type: "bool", Default: "TRUE"}, "true"},
		{&modeler.Column{Type: "datetime", Default: "now()"}, "now()"},
		{&modeler.Column{Type: "datetime", Default: "CURRENT_TIMESTAMP"}, "CURRENT_TIMESTAMP"},
		{&modeler.Column{Type: "varchar", Default: "it's"}, "'it''s'"},
		{&modeler.Column{Type: "varchar", Default: ""}, ""},
		{&modeler.Column{Type: "varchar", Default: "null"}, ""},
		{&modeler.Column{Type: "varchar", Default: "NULL"}, ""},
		// an unknown call is data, not SQL
		{&modeler.Column{Type: "varchar", Default: "pg_sleep(10)"}, "'pg_sleep(10)'"},
		// injection payloads must be quoted as string literals
		{
			&modeler.Column{Type: "datetime", Default: "now(); DROP TABLE users; --"},
			"'now(); DROP TABLE users; --'",
		},
		{
			&modeler.Column{Type: "int64", Default: "0; DROP TABLE users; --"},
			"'0; DROP TABLE users; --'",
		},
		{
			&modeler.Column{Type: "bool", Default: "true; DROP TABLE users"},
			"'true; DROP TABLE users'",
		},
		{&modeler.Column{Type: "float64", Default: "NaN"}, "'NaN'"},
	}

	for _, test := range tests {
		if out := columnDefaultSql(test.col); out != test.out {
			t.Errorf(
				"default %q on %s: got %s, want %s",
				test.col.Default,
				test.col.Type,
				out,
				test.out,
			)
		}
	}
}

func TestColumnDefaultsInDDL(t *testing.T) {

	db, dc := newFakeConnector()

	tbl := modeler.NewTable("ts_t", "", "UTF8")
	tbl.AddColumn(modeler.NewColumn("id", "int64", "", ""))
	tbl.AddColumn(modeler.NewColumn("ts", "datetime", "", "now()"))

	if err := dc.Modeler().TableSync(tbl); err != nil {
		t.Fatal(err)
	}

	if !db.has(`"ts" timestamp with time zone DEFAULT now()`) {
		t.Errorf("TableSync: got %v", db.stmts)
	}

	// a cleared default is dropped so the column converges
	if err := dc.Modeler().
		ColumnSet("ts_t", modeler.NewColumn("ts", "datetime", "", "")); err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(db.last(), `ALTER COLUMN "ts" DROP DEFAULT;`) {
		t.Errorf("ColumnSet: got %s", db.last())
	}
}

var auditColumnFields = []string{
	"column_name", "is_nullable", "column_default", "udt_name",
	"character_maximum_length", "numeric_precision", "numeric_scale",
}

// what INFORMATION_SCHEMA.columns reports for a table created from auditTableRtT
func auditColumnsRtT() [][]driver.Value {
	return [][]driver.Value{
		{"id", "NO", "nextval('rt_t__id_seq'::regclass)", "int8", nil, int64(64), int64(0)},
		{"n", "NO", "0", "int8", nil, int64(64), int64(0)},
		{"flag", "YES", "true", "bool", nil, nil, nil},
		{"ts", "YES", "now()", "timestamptz", nil, nil, nil},
		{"email", "YES", nil, "varchar", int64(128), nil, nil},
		{"amt", "YES", nil, "numeric", nil, int64(12), int64(4)},
		{"u", "YES", nil, "int8", nil, int64(64), int64(0)},
		{"legacy", "YES", nil, "varchar", int64(64), nil, nil},
	}
}

func auditCatalogRtT() []fakeRows {
	return []fakeRows{
		{
			match: "table_type = 'BASE TABLE'",
			cols:  []string{"table_name"},
			vals:  [][]driver.Value{{"rt_t"}},
		},
		{match: "table_constraints", cols: []string{"column_name"}, vals: [][]driver.Value{{"id"}}},
		{match: "pg_indexes", cols: []string{"indexname", "indexdef"}},
		{match: "INFORMATION_SCHEMA.columns", cols: auditColumnFields, vals: auditColumnsRtT()},
	}
}

// auditTableRtT mixes NOT NULL numbers, bool and function defaults, type
// aliases and the legacy "string" type, all created by TableSync.
func auditTableRtT() *modeler.Table {

	tbl := modeler.NewTable("rt_t", "", "UTF8")

	id := modeler.NewColumn("id", "int64", "", "")
	id.IncrAble = true
	tbl.AddColumn(id)

	n := modeler.NewColumn("n", "int64", "", "0")
	n.NotNullAble = true
	tbl.AddColumn(n)

	tbl.AddColumn(modeler.NewColumn("flag", "bool", "", "true"))
	tbl.AddColumn(modeler.NewColumn("ts", "datetime", "", "now()"))
	tbl.AddColumn(modeler.NewColumn("email", modeler.ColumnType_Varchar, "128", ""))
	tbl.AddColumn(modeler.NewColumn("amt", "decimal", "12,4", ""))
	tbl.AddColumn(modeler.NewColumn("u", "uint32", "", ""))
	tbl.AddColumn(modeler.NewColumn("legacy", "string", "64", ""))

	tbl.AddIndex(modeler.NewIndex(modeler.IndexTypePrimaryKey, []string{"id"}))

	return tbl
}

func TestColumnList(t *testing.T) {

	_, dc := newFakeConnector(fakeRows{
		match: "INFORMATION_SCHEMA.columns", cols: auditColumnFields, vals: auditColumnsRtT(),
	})

	cols, err := dc.Modeler().ColumnList("rt_t")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name     string
		typ      string
		length   string
		notNull  bool
		incr     bool
		default_ string
	}{
		{"id", "int64", "", true, true, ""},
		{"n", "int64", "", true, false, "0"},
		{"flag", "bool", "", false, false, "true"},
		{"ts", "datetime", "", false, false, "now()"},
		{"email", "varchar", "128", false, false, ""},
		{"amt", "decimal", "12,4", false, false, ""},
		{"u", "int64", "", false, false, ""},
		{"legacy", "varchar", "64", false, false, ""},
	}

	if len(cols) != len(tests) {
		t.Fatalf("columns: got %d, want %d", len(cols), len(tests))
	}

	for i, test := range tests {
		c := cols[i]
		if c.Name != test.name || c.Type != test.typ || c.Length != test.length ||
			c.NotNullAble != test.notNull || c.IncrAble != test.incr || c.Default != test.default_ {
			t.Errorf("column %d: got %+v, want %+v", i, *c, test)
		}
	}
}

// A table already matching the schema, with every column flavor that used
// to churn, must sync without any DDL.
func TestSchemaSyncUnchangedSchemaIsNoop(t *testing.T) {

	db, dc := newFakeConnector(auditCatalogRtT()...)

	if err := dc.Modeler().
		SchemaSync(&modeler.Schema{Tables: []*modeler.Table{auditTableRtT()}}); err != nil {
		t.Fatal(err)
	}

	for _, stmt := range []string{"ALTER TABLE", "CREATE TABLE", "CREATE INDEX", "DROP INDEX", "CREATE SEQUENCE"} {
		if db.has(stmt) {
			t.Errorf("unchanged schema issued %q: %v", stmt, db.stmts)
		}
	}
}

// A real difference must still be detected and written out.
func TestSchemaSyncDetectsChanges(t *testing.T) {

	db, dc := newFakeConnector(auditCatalogRtT()...)

	tbl := auditTableRtT()

	for _, c := range tbl.Columns {
		switch c.Name {
		case "n":
			c.Default = "1" // default changed
		case "email":
			c.Length = "255" // length changed
		}
	}

	if err := dc.Modeler().SchemaSync(&modeler.Schema{Tables: []*modeler.Table{tbl}}); err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{
		`ALTER TABLE "rt_t" ALTER COLUMN "n" TYPE bigint;ALTER TABLE "rt_t" ALTER COLUMN "n" SET NOT NULL;ALTER TABLE "rt_t" ALTER COLUMN "n" SET DEFAULT 1;`,
		`ALTER TABLE "rt_t" ALTER COLUMN "email" TYPE varchar(255);`,
	} {
		if !db.has(want) {
			t.Errorf("missing %s in %v", want, db.stmts)
		}
	}

	if db.has(`ALTER TABLE "rt_t" ALTER COLUMN "flag"`) ||
		db.has(`ALTER TABLE "rt_t" ALTER COLUMN "ts"`) {
		t.Errorf("unchanged columns were altered: %v", db.stmts)
	}
}

func TestColumnChangedBlobMatchesBytes(t *testing.T) {
	schemaCol := modeler.NewColumn("payload", modeler.ColumnType_Blob, "", "")
	catalogCol := modeler.NewColumn("payload", "bytes", "", "")

	if columnChanged(schemaCol, catalogCol, nil) {
		t.Errorf("expected blob schema column to match bytes catalog column")
	}
}

func TestTableListPropagatesErrors(t *testing.T) {

	tests := []struct {
		name      string
		failMatch string
	}{
		{name: "primary key query fails", failMatch: "table_constraints"},
		{name: "pg_indexes query fails", failMatch: "pg_indexes"},
		{name: "columns query fails", failMatch: "INFORMATION_SCHEMA.columns"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			wantErr := errors.New("boom: " + test.failMatch)
			catalog := auditCatalogCiT()
			for i := range catalog {
				if catalog[i].match == test.failMatch {
					catalog[i].err = wantErr
				}
			}

			db, dc := newFakeConnector(catalog...)

			if _, err := dc.Modeler().TableList(); !errors.Is(err, wantErr) {
				t.Fatalf("TableList error: got %v, want %v", err, wantErr)
			}

			if err := dc.Modeler().
				SchemaSync(&modeler.Schema{Tables: []*modeler.Table{auditTableCiT()}}); !errors.Is(
				err,
				wantErr,
			) {
				t.Fatalf("SchemaSync error: got %v, want %v", err, wantErr)
			}

			for _, stmt := range []string{"CREATE ", "ALTER ", "DROP "} {
				if db.has(stmt) {
					t.Errorf("SchemaSync issued DDL after metadata error: %v", db.stmts)
				}
			}
		})
	}
}

func TestIndexListUnquotesAndIgnoresTrailingClauses(t *testing.T) {

	tests := []struct {
		name      string
		table     string
		indexName string
		indexDef  string
		wantType  modeler.IndexType
		wantCols  []string
	}{
		{
			name:      "reserved keyword columns",
			table:     "t",
			indexName: "t__user_order_idx",
			indexDef:  `CREATE INDEX t__user_order_idx ON public.t USING btree ("user", "order")`,
			wantType:  modeler.IndexTypeIndex,
			wantCols:  []string{"user", "order"},
		},
		{
			name:      "mixed case columns",
			table:     "t",
			indexName: "t__userid_createdat_uni",
			indexDef:  `CREATE UNIQUE INDEX t__userid_createdat_uni ON public.t USING btree ("userId", "createdAt")`,
			wantType:  modeler.IndexTypeUnique,
			wantCols:  []string{"userId", "createdAt"},
		},
		{
			name:      "embedded double quote",
			table:     "t",
			indexName: `t__a"b_idx`,
			indexDef:  `CREATE INDEX "t__a""b_idx" ON public.t USING btree ("a""b")`,
			wantType:  modeler.IndexTypeIndex,
			wantCols:  []string{`a"b`},
		},
		{
			name:      "partial index ignores where clause",
			table:     "t",
			indexName: "t__email_idx",
			indexDef:  `CREATE INDEX t__email_idx ON public.t USING btree (email) WHERE (active = true)`,
			wantType:  modeler.IndexTypeIndex,
			wantCols:  []string{"email"},
		},
		{
			name:      "quoted table name with paren",
			table:     "t(1)",
			indexName: "t(1)__email_idx",
			indexDef:  `CREATE INDEX "t(1)__email_idx" ON public."t(1)" USING btree ("email")`,
			wantType:  modeler.IndexTypeIndex,
			wantCols:  []string{"email"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			colRows := make([][]driver.Value, len(test.wantCols))
			tbl := modeler.NewTable(test.table, "", "UTF8")
			for i, c := range test.wantCols {
				colRows[i] = []driver.Value{c, "YES", nil, "varchar", int64(64), nil, nil}
				tbl.AddColumn(modeler.NewColumn(c, "varchar", "64", ""))
			}
			tbl.AddIndex(modeler.NewIndex(test.wantType, test.wantCols))

			db, dc := newFakeConnector(
				fakeRows{
					match: "table_type = 'BASE TABLE'",
					cols:  []string{"table_name"},
					vals:  [][]driver.Value{{test.table}},
				},
				fakeRows{match: "table_constraints", cols: []string{"column_name"}},
				fakeRows{
					match: "pg_indexes",
					cols:  []string{"indexname", "indexdef"},
					vals: [][]driver.Value{
						{test.indexName, test.indexDef},
					},
				},
				fakeRows{
					match: "INFORMATION_SCHEMA.columns",
					cols:  auditColumnFields,
					vals:  colRows,
				},
			)

			idxs, err := dc.Modeler().IndexList(test.table)
			if err != nil {
				t.Fatal(err)
			}
			if len(idxs) != 1 {
				t.Fatalf("indexes: got %d, want 1", len(idxs))
			}
			if idxs[0].Type != test.wantType {
				t.Errorf("type: got %s, want %s", idxs[0].Type, test.wantType)
			}
			if len(idxs[0].Columns) != len(test.wantCols) {
				t.Fatalf("cols: got %v, want %v", idxs[0].Columns, test.wantCols)
			}
			for i := range test.wantCols {
				if idxs[0].Columns[i] != test.wantCols[i] {
					t.Errorf("col %d: got %q, want %q", i, idxs[0].Columns[i], test.wantCols[i])
				}
			}

			if err := dc.Modeler().
				SchemaSync(&modeler.Schema{Tables: []*modeler.Table{tbl}}); err != nil {
				t.Fatal(err)
			}
			for _, stmt := range []string{"CREATE ", "ALTER ", "DROP "} {
				if db.has(stmt) {
					t.Errorf("unchanged schema issued %q: %v", stmt, db.stmts)
				}
			}
		})
	}
}

func TestSchemaSyncKeepsTruncatedIndexName(t *testing.T) {
	cols := []string{
		"tenant_identifier_column",
		"organization_identifier_column",
		"created_at_timestamp",
	}
	tbl := modeler.NewTable("events", "", "UTF8")
	colRows := make([][]driver.Value, len(cols))
	for i, c := range cols {
		tbl.AddColumn(modeler.NewColumn(c, "int64", "", ""))
		colRows[i] = []driver.Value{c, "YES", nil, "int8", nil, int64(64), int64(0)}
	}
	idx := modeler.NewIndex(modeler.IndexTypeUnique, cols)
	tbl.AddIndex(idx)

	fullName := idx.NameKey("events")
	if len(fullName) <= pgIdentMaxBytes {
		t.Fatalf("test setup error: index name length %d <= %d", len(fullName), pgIdentMaxBytes)
	}
	truncName := pgIdentTruncate(fullName)
	indexDef := "CREATE UNIQUE INDEX " + truncName + " ON public.events USING btree (" + strings.Join(
		cols,
		", ",
	) + ")"

	db, dc := newFakeConnector(
		fakeRows{
			match: "table_type = 'BASE TABLE'",
			cols:  []string{"table_name"},
			vals:  [][]driver.Value{{"events"}},
		},
		fakeRows{match: "table_constraints", cols: []string{"column_name"}},
		fakeRows{
			match: "pg_indexes",
			cols:  []string{"indexname", "indexdef"},
			vals: [][]driver.Value{
				{truncName, indexDef},
			},
		},
		fakeRows{match: "INFORMATION_SCHEMA.columns", cols: auditColumnFields, vals: colRows},
	)

	if err := dc.Modeler().SchemaSync(&modeler.Schema{Tables: []*modeler.Table{tbl}}); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{"CREATE ", "ALTER ", "DROP "} {
		if db.has(stmt) {
			t.Errorf("unchanged truncated index issued %q: %v", stmt, db.stmts)
		}
	}
}

func TestModelerQuotesSpecialIdentifiersInDDL(t *testing.T) {
	db, dc := newFakeConnector()

	tbl := modeler.NewTable("my-table", "", "UTF8")
	id := modeler.NewColumn("id", "int64", "", "")
	id.IncrAble = true
	tbl.AddColumn(id)
	tbl.AddColumn(modeler.NewColumn(`a"b`, "varchar", "64", ""))
	tbl.AddIndex(modeler.NewIndex(modeler.IndexTypeIndex, []string{`a"b`}))
	tbl.AddIndex(modeler.NewIndex(modeler.IndexTypeUnique, []string{"id"}))

	if err := dc.Modeler().TableSync(tbl); err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{
		`CREATE SEQUENCE IF NOT EXISTS "my-table__id_seq" START 1 INCREMENT BY 1;`,
		`DEFAULT nextval('"my-table__id_seq"')`,
		`CONSTRAINT "my-table__id_uni" UNIQUE ("id")`,
		`CREATE INDEX IF NOT EXISTS "my-table__a""b_idx" ON "my-table" ("a""b");`,
	} {
		if !db.has(want) {
			t.Errorf("missing %s in %v", want, db.stmts)
		}
	}
}

func TestColumnSetDropsDefaultBeforeTypeAndDropsNotNull(t *testing.T) {
	db, dc := newFakeConnector()

	col := modeler.NewColumn("count", "int64", "", "0")
	if err := dc.Modeler().ColumnSet("t", col); err != nil {
		t.Fatal(err)
	}

	got := db.last()
	dropIdx := strings.Index(got, `ALTER COLUMN "count" DROP DEFAULT;`)
	typeIdx := strings.Index(got, `ALTER COLUMN "count" TYPE bigint;`)
	if dropIdx < 0 || typeIdx < 0 || dropIdx >= typeIdx {
		t.Fatalf("DROP DEFAULT must precede TYPE: got %s", got)
	}
	if !strings.Contains(got, `ALTER COLUMN "count" DROP NOT NULL;`) {
		t.Errorf("expected DROP NOT NULL for nullable column: got %s", got)
	}
}

func TestSchemaSyncNotNullHandling(t *testing.T) {
	db, dc := newFakeConnector(auditCatalogRtT()...)

	tbl := auditTableRtT()
	for _, c := range tbl.Columns {
		switch c.Name {
		case "n":
			// non-PK column changed from NOT NULL to nullable
			c.NotNullAble = false
		case "id":
			// PK column changed type/incr with NotNullAble=false must not drop NOT NULL
			c.NotNullAble = false
			c.IncrAble = false
		}
	}

	if err := dc.Modeler().SchemaSync(&modeler.Schema{Tables: []*modeler.Table{tbl}}); err != nil {
		t.Fatal(err)
	}

	if !db.has(`ALTER TABLE "rt_t" ALTER COLUMN "n" DROP NOT NULL;`) {
		t.Errorf("expected DROP NOT NULL on non-PK column n: %v", db.stmts)
	}
	if db.has(`ALTER TABLE "rt_t" ALTER COLUMN "id" DROP NOT NULL;`) {
		t.Errorf("must not DROP NOT NULL on primary key column id: %v", db.stmts)
	}
}
