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
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/lynkdb/lynkapi/go/lynktable"
)

// fakeRows is a scripted answer for queries containing match.
type fakeRows struct {
	match string

	cols []string
	vals [][]driver.Value
	err  error
}

// fakeDB records every statement the driver is asked to prepare and answers
// queries from a script, so generated SQL can be asserted without a server.
type fakeDB struct {
	script []fakeRows

	stmts []string
}

func newFakeConnector(script ...fakeRows) (*fakeDB, lynktable.Connector) {
	rec := &fakeDB{script: script}
	return rec, newDialect(sql.OpenDB(&fakeConnector{db: rec}), "fakedb")
}

// last returns the most recent statement.
func (db *fakeDB) last() string {
	if len(db.stmts) == 0 {
		return ""
	}
	return db.stmts[len(db.stmts)-1]
}

func (db *fakeDB) has(substr string) bool {
	for _, s := range db.stmts {
		if strings.Contains(s, substr) {
			return true
		}
	}
	return false
}

type fakeConnector struct {
	db *fakeDB
}

func (c *fakeConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakeConn{db: c.db}, nil
}

func (c *fakeConnector) Driver() driver.Driver { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("fakeDB: open the pool with sql.OpenDB")
}

type fakeConn struct {
	db *fakeDB
}

func (c *fakeConn) Prepare(q string) (driver.Stmt, error) {
	c.db.stmts = append(c.db.stmts, q)
	return &fakeStmt{db: c.db, q: q}, nil
}

func (c *fakeConn) Close() error { return nil }

func (c *fakeConn) Begin() (driver.Tx, error) {
	return nil, errors.New("fakeDB: transactions not supported")
}

type fakeStmt struct {
	db *fakeDB
	q  string
}

func (s *fakeStmt) Close() error  { return nil }
func (s *fakeStmt) NumInput() int { return -1 }

func (s *fakeStmt) Exec([]driver.Value) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}

func (s *fakeStmt) Query([]driver.Value) (driver.Rows, error) {
	for _, r := range s.db.script {
		if strings.Contains(s.q, r.match) {
			if r.err != nil {
				return nil, r.err
			}
			return &fakeResult{cols: r.cols, vals: r.vals}, nil
		}
	}
	return nil, fmt.Errorf("fakeDB: no scripted answer for %q", s.q)
}

type fakeResult struct {
	cols []string
	vals [][]driver.Value
	pos  int
}

func (r *fakeResult) Columns() []string { return r.cols }

func (r *fakeResult) Close() error { return nil }

func (r *fakeResult) Next(dest []driver.Value) error {
	if r.pos >= len(r.vals) {
		return io.EOF
	}
	copy(dest, r.vals[r.pos])
	r.pos += 1
	return nil
}

func TestFakeDB(t *testing.T) {

	db, dc := newFakeConnector(fakeRows{
		match: "INFORMATION_SCHEMA.tables",
		cols:  []string{"table_name"},
		vals:  [][]driver.Value{{"tbl"}},
	})

	if !dc.Modeler().TableExist("tbl") {
		t.Error("TableExist: scripted table not found")
	}

	if want := `SELECT table_name FROM INFORMATION_SCHEMA.tables WHERE table_schema = 'public' AND table_name = $1`; db.last() != want {
		t.Errorf("prepared sql: got %s, want %s", db.last(), want)
	}
}
