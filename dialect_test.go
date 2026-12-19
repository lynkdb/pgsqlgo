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
	"reflect"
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
		{
			sql:  "SELECT * FROM tbl WHERE url = 'https://a.com?x=1' AND note = 'it''s?' AND id = ?",
			vars: []interface{}{1},
			sql2: "SELECT * FROM tbl WHERE url = 'https://a.com?x=1' AND note = 'it''s?' AND id = $1",
			num:  1,
		},
		{
			sql:  "SELECT * FROM tbl WHERE note = E'a\\'?b' AND id = ?",
			vars: []interface{}{1},
			sql2: "SELECT * FROM tbl WHERE note = E'a\\'?b' AND id = $1",
			num:  1,
		},
		{
			sql:  `SELECT "is_ok?" FROM tbl WHERE "a""?" = ?`,
			vars: []interface{}{true},
			sql2: `SELECT "is_ok?" FROM tbl WHERE "a""?" = $1`,
			num:  1,
		},
		{
			sql:  "SELECT * FROM tbl WHERE doc ?| ? AND doc ?& ? AND doc ?? 'k' AND id = ?",
			vars: []interface{}{[]string{"a"}, []string{"b"}, 1},
			sql2: "SELECT * FROM tbl WHERE doc ?| $1 AND doc ?& $2 AND doc ? 'k' AND id = $3",
			num:  3,
		},
		{
			// inlined Raw expressions must not be rescanned for later placeholders
			sql:  "SELECT * FROM tbl WHERE ? AND id = ?",
			vars: []interface{}{Raw("doc ? 'k'"), 7},
			sql2: "SELECT * FROM tbl WHERE doc ? 'k' AND id = $1",
			num:  1,
		},
		{
			// empty Raw is inlined as empty, not bound
			sql:  "SELECT * FROM tbl WHERE 1=1 ? AND id = ?",
			vars: []interface{}{Raw(""), 7},
			sql2: "SELECT * FROM tbl WHERE 1=1  AND id = $1",
			num:  1,
		},
		{
			sql:  "SELECT * FROM tbl -- what?\n/* nested /* ? */ comment ? */ WHERE body = $$dollar?quote$$ AND id = ?",
			vars: []interface{}{9},
			sql2: "SELECT * FROM tbl -- what?\n/* nested /* ? */ comment ? */ WHERE body = $$dollar?quote$$ AND id = $1",
			num:  1,
		},
		{
			sql:  "SELECT * FROM tbl WHERE id = $1",
			vars: []interface{}{42},
			sql2: "SELECT * FROM tbl WHERE id = $1",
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
		{"COUNT(id)", "COUNT(id)"},
		{"LENGTH(name)", "LENGTH(name)"},
		{"LASTVAL()", "LASTVAL()"},
		{"NEXTVAL('t__id_seq')", "NEXTVAL('t__id_seq')"},
		{"MAX(t.score)", "MAX(t.score)"},
		{"MOD(id, 10)", "MOD(id, 10)"},
		{"now()", `"now()"`},
		{`a"b`, `"a""b"`},
		// injection payloads must be quoted as identifiers
		{"COUNT(*); DROP TABLE users; --", `"COUNT(*); DROP TABLE users; --"`},
		{"MAX((SELECT pass FROM users))", `"MAX((SELECT pass FROM users))"`},
		{"MAX(1)=1 OR 1=1 --", `"MAX(1)=1 OR 1=1 --"`},
		{"COUNT(*) FROM users", `"COUNT(*) FROM users"`},
		{"MAX(a) UNION SELECT 1 -- )", `"MAX(a) UNION SELECT 1 -- )"`},
		{"NEXTVAL('a''b')", `"NEXTVAL('a''b')"`},
		{"MAX(a..b)", `"MAX(a..b)"`},
		{"MAX(a, )", `"MAX(a, )"`},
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
			col: &modeler.Column{Name: "f1", Type: modeler.ColumnType_Blob},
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

	tests := []struct {
		name   string
		build  func() lynktable.Filter
		where  string
		params []interface{}
	}{
		{
			name: "and only",
			build: func() lynktable.Filter {
				return NewFilter().And("id", 1).And("name", "a")
			},
			where:  `"id" = ? AND "name" = ? `,
			params: []interface{}{1, "a"},
		},
		{
			name: "or chain keeps the and conditions",
			build: func() lynktable.Filter {
				return NewFilter().And("a", 1).Or("b", 2).And("c", 3)
			},
			where:  `("a" = ? OR "b" = ?) AND "c" = ? `,
			params: []interface{}{1, 2, 3},
		},
		{
			name: "long or chain",
			build: func() lynktable.Filter {
				return NewFilter().And("a", 1).And("b", 2).Or("c", 3).Or("d", 4).And("e", 5)
			},
			where:  `"a" = ? AND ("b" = ? OR "c" = ? OR "d" = ?) AND "e" = ? `,
			params: []interface{}{1, 2, 3, 4, 5},
		},
		{
			name: "operators",
			build: func() lynktable.Filter {
				return NewFilter().And("id", 1).And("name.like", "%a%").Or("state.in", 1, 2, 3)
			},
			where:  `"id" = ? AND ("name" LIKE ? OR "state" IN (?,?,?)) `,
			params: []interface{}{1, "%a%", 1, 2, 3},
		},
		{
			name: "empty in chained first does not panic",
			build: func() lynktable.Filter {
				return NewFilter().And("id.in").And("status", 1)
			},
			where:  `1 = ? AND "status" = ? `,
			params: []interface{}{0, 1},
		},
		{
			name: "empty in after tenant condition fails closed",
			build: func() lynktable.Filter {
				return NewFilter().And("tenant_id", 1).And("id.in")
			},
			where:  `"tenant_id" = ? AND 1 = ? `,
			params: []interface{}{1, 0},
		},
		{
			name: "empty in in or branch",
			build: func() lynktable.Filter {
				return NewFilter().And("a", 1).Or("id.in")
			},
			where:  `("a" = ? OR 1 = ?) `,
			params: []interface{}{1, 0},
		},
		{
			name: "empty expression does not return nil",
			build: func() lynktable.Filter {
				return NewFilter().And("", 1)
			},
			where:  `1 = ? `,
			params: []interface{}{0},
		},
		{
			name: "unknown operator fails closed",
			build: func() lynktable.Filter {
				return NewFilter().And("role.neq", "admin")
			},
			where:  `1 = ? `,
			params: []interface{}{0},
		},
		{
			name: "single arg in",
			build: func() lynktable.Filter {
				return NewFilter().And("id.in", 42)
			},
			where:  `"id" IN (?) `,
			params: []interface{}{42},
		},
	}

	for _, test := range tests {

		where, params := test.build().Parse()

		if where != test.where {
			t.Errorf("%s: got %q, want %q", test.name, where, test.where)
		}

		if !reflect.DeepEqual(params, test.params) {
			t.Errorf("%s: params: got %v, want %v", test.name, params, test.params)
		}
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
