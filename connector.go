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
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/lynkdb/lynkapi/go/lynktable"
)

// dialectConnectTimeout bounds the dial attempt unless "connect_timeout" is set.
const dialectConnectTimeout = 5 * time.Second

// NewConnector opens a PostgreSQL connection pool and verifies it is
// reachable, so a configuration mistake fails here instead of at the first query.
//
// Supported option keys:
//   - "host", "port", "user", "pass", "dbname" for a TCP connection
//   - "socket", "user", "pass", "dbname" for a unix domain socket connection
//   - "sslmode" (lib/pq mode, default "disable") and "connect_timeout" (seconds), both optional
func NewConnector(opts map[string]string) (lynktable.Connector, error) {

	cfg, err := newConfig(opts)
	if err != nil {
		return nil, err
	}

	conn, err := pq.NewConnectorConfig(cfg)
	if err != nil {
		return nil, err
	}

	db := sql.OpenDB(conn)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}

	return newDialect(db, cfg.Database), nil
}

// newConfig maps the option keys onto a typed lib/pq configuration, which
// unlike a text DSN cannot be corrupted by empty or special-character values.
func newConfig(opts map[string]string) (pq.Config, error) {

	host, socket := opts["host"], opts["socket"]
	if host == "" && socket == "" {
		return pq.Config{}, errors.New("Incorrect configuration")
	}

	if host == "" {
		host = socket
	}

	cfg := pq.Config{
		Host:           host,
		Port:           5432,
		User:           opts["user"],
		Password:       opts["pass"],
		Database:       opts["dbname"],
		SSLMode:        pq.SSLModeDisable,
		ConnectTimeout: dialectConnectTimeout,
	}

	if v := opts["port"]; v != "" {
		port, err := strconv.ParseUint(v, 10, 16)
		if err != nil {
			return pq.Config{}, fmt.Errorf("Incorrect port %q: %w", v, err)
		}
		cfg.Port = uint16(port)
	}

	if v := opts["sslmode"]; v != "" {
		cfg.SSLMode = pq.SSLMode(v)
	}

	if v := opts["connect_timeout"]; v != "" {
		sec, err := strconv.Atoi(v)
		if err != nil || sec <= 0 {
			return pq.Config{}, fmt.Errorf("Incorrect connect_timeout %q", v)
		}
		cfg.ConnectTimeout = time.Duration(sec) * time.Second
	}

	return cfg, nil
}

// newDialect wraps a *sql.DB with the PostgreSQL dialect hooks.
func newDialect(db *sql.DB, dbName string) *Dialect {

	base, _ := lynktable.NewBase(db) // never fails
	base.BindVar = dialectStmtBindVar
	base.QuoteStr = dialectQuoteStr

	for k, v := range dialectStmts {
		base.StmtSet(k, v)
	}

	return &Dialect{
		Base:   base,
		dbName: dbName,
	}
}

// Upsert inserts a row, or on conflict of the given keys updates the
// row columns from the EXCLUDED row (INSERT ... ON CONFLICT DO UPDATE).
// A key that is already part of the row is bound once.
func (dc *Dialect) Upsert(tableName string, item map[string]any, keys map[string]any) lynktable.Result {

	if len(item) == 0 || len(keys) == 0 {
		return lynktable.NewResult(nil, errors.New("invalid args"))
	}

	var (
		cols, vars, vals, sets, pkeys = []string{}, []string{}, []any{}, []string{}, []string{}
	)

	// sorted keys keep the statement text stable across calls, so the
	// prepared statement plan can be reused
	for _, key := range slices.Sorted(maps.Keys(item)) {
		cols = append(cols, dialectQuoteStr(key))
		vars = append(vars, "?")
		vals = append(vals, item[key])
		sets = append(sets, fmt.Sprintf("%s = EXCLUDED.%s", dialectQuoteStr(key), dialectQuoteStr(key)))
	}

	for _, key := range slices.Sorted(maps.Keys(keys)) {
		if _, ok := item[key]; !ok {
			cols = append(cols, dialectQuoteStr(key))
			vars = append(vars, "?")
			vals = append(vals, keys[key])
		}
		pkeys = append(pkeys, dialectQuoteStr(key))
	}

	q := fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO UPDATE SET %s",
		dialectQuoteStr(tableName),
		strings.Join(cols, ","),
		strings.Join(vars, ","),
		strings.Join(pkeys, ","),
		strings.Join(sets, ","))

	if dc.BindVar != nil {
		q, vals = dc.BindVar(q, vals)
	}

	stmt, err := dc.DB().Prepare(q)
	if err != nil {
		return lynktable.NewResult(nil, err)
	}
	defer stmt.Close()

	res, err := stmt.Exec(vals...)
	if err != nil {
		return lynktable.NewResult(nil, err)
	}

	return lynktable.NewResult(res, nil)
}
