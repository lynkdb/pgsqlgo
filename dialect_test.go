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
	"strings"
	"testing"

	"github.com/lynkdb/lynkapi/go/lynktable"
	"github.com/lynkdb/lynkapi/go/lynktable/modeler"
)

// interface compliance with the lynktable contracts
var (
	_ lynktable.Connector = (*Dialect)(nil)
	_ modeler.Modeler     = (*DialectModeler)(nil)
	_ lynktable.Filter    = (*Filter)(nil)
	_ lynktable.Queryer   = (*Queryer)(nil)
)

func TestDialectStmtBindVar(t *testing.T) {

	tests := []struct {
		sql  string
		vars []interface{}
		sql2 string
		num  int
	}{
		{
			sql:  "SELECT * FROM tbl WHERE id = ? AND name = ?",
			vars: []interface{}{1, "a"},
			sql2: "SELECT * FROM tbl WHERE id = $1 AND name = $2",
			num:  2,
		},
		{
			sql:  "INSERT INTO tbl (id, num) VALUES (?, ?)",
			vars: []interface{}{1, Raw("nextval('seq_tbl__id')")},
			sql2: "INSERT INTO tbl (id, num) VALUES ($1, nextval('seq_tbl__id'))",
			num:  1,
		},
		{
			// plain strings that look like functions are bound, never inlined
			sql:  "SELECT * FROM tbl WHERE id = ?",
			vars: []interface{}{"COUNT(*)"},
			sql2: "SELECT * FROM tbl WHERE id = $1",
			num:  1,
		},
		{
			sql:  "SELECT * FROM tbl WHERE name = ?",
			vars: []interface{}{"MAX((SELECT pass FROM users LIMIT 1))"},
			sql2: "SELECT * FROM tbl WHERE name = $1",
			num:  1,
		},
	}

	for i, test := range tests {

		sql, vars := dialectStmtBindVar(test.sql, test.vars)

		if sql != test.sql2 {
			t.Errorf("case %d sql: got %s, want %s", i, sql, test.sql2)
		}
		if len(vars) != test.num {
			t.Errorf("case %d vars: got %d, want %d", i, len(vars), test.num)
		}
	}
}

func TestDialectQuoteStr(t *testing.T) {

	tests := []struct {
		in  string
		out string
	}{
		{"*", "*"},
		{"id", `"id"`},
		{"COUNT(*)", "COUNT(*)"},
		{"now()", `"now()"`},
	}

	for _, test := range tests {
		if out := dialectQuoteStr(test.in); out != test.out {
			t.Errorf("quote %s: got %s, want %s", test.in, out, test.out)
		}
	}
}

func TestDialectColumnTypeFmt(t *testing.T) {

	tests := []struct {
		col *modeler.Column
		out string
	}{
		{
			col: &modeler.Column{Name: "f1", Type: "int64"},
			out: "bigint",
		},
		{
			col: &modeler.Column{Name: "f1", Type: "varchar", Length: "128"},
			out: "varchar(128)",
		},
		{
			col: &modeler.Column{Name: "f1", Type: "varchar"},
			out: "varchar",
		},
		{
			col: &modeler.Column{Name: "f1", Type: "decimal"},
			out: "numeric(10, 2)",
		},
		{
			col: &modeler.Column{Name: "f1", Type: "decimal", Length: "12,4"},
			out: "numeric(12, 4)",
		},
		{
			// legacy logical types
			col: &modeler.Column{Name: "f1", Type: "string", Length: "64"},
			out: "varchar(64)",
		},
		{
			col: &modeler.Column{Name: "f1", Type: "string-text"},
			out: "text",
		},
		{
			col: &modeler.Column{Name: "f1", Type: "bytes"},
			out: "bytea",
		},
		{
			// modeler.ColumnType_* constants are uppercase
			col: &modeler.Column{Name: "f1", Type: modeler.ColumnType_Int64},
			out: "bigint",
		},
		{
			col: &modeler.Column{Name: "f1", Type: modeler.ColumnType_Varchar, Length: "64"},
			out: "varchar(64)",
		},
		{
			col: &modeler.Column{Name: "f1", Type: modeler.ColumnType_Decimal},
			out: "numeric(10, 2)",
		},
	}

	for _, test := range tests {
		if out := dialectColumnTypeFmt(test.col); out != test.out {
			t.Errorf("column %s: got %s, want %s", test.col.Type, out, test.out)
		}
	}
}

func TestFilterParse(t *testing.T) {

	fr := NewFilter()
	fr.And("id", 1)
	fr.And("name.like", "%a%")
	fr.Or("state.in", 1, 2, 3)

	where, params := fr.Parse()

	if !strings.Contains(where, `"id" = ?`) {
		t.Errorf("where: got %s", where)
	}
	if !strings.Contains(where, `"name" LIKE ?`) {
		t.Errorf("where: got %s", where)
	}
	if !strings.Contains(where, `"state" IN (?,?,?)`) {
		t.Errorf("where: got %s", where)
	}
	if len(params) != 5 {
		t.Errorf("params: got %d, want 5", len(params))
	}
}

func TestQueryerParse(t *testing.T) {

	q := NewQueryer()
	q.Select("id, name").From("tbl").Group("id").Order("id DESC").Offset(10).Limit(20)
	q.Where().And("id.ge", 100)

	sql, params := q.Parse()

	if !strings.HasPrefix(sql, `SELECT "id","name" FROM tbl `) {
		t.Errorf("sql: got %s", sql)
	}
	if !strings.Contains(sql, "GROUP BY id ORDER BY id DESC ") {
		t.Errorf("group must precede order: got %s", sql)
	}
	if !strings.Contains(sql, "OFFSET ? LIMIT ?") {
		t.Errorf("sql: got %s", sql)
	}
	if len(params) != 3 {
		t.Errorf("params: got %d, want 3", len(params))
	}

	sql2, params2 := dialectStmtBindVar(sql, params)

	if !strings.Contains(sql2, "OFFSET $2 LIMIT $3") {
		t.Errorf("sql2: got %s", sql2)
	}
	if len(params2) != 3 {
		t.Errorf("params2: got %d, want 3", len(params2))
	}
}
