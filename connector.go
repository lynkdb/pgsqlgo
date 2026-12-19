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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/lynkdb/lynkapi/go/lynktable"
)

// dialectConnectTimeout bounds the connection attempt unless "connect_timeout" is set.
const dialectConnectTimeout = 5 * time.Second

// connConfig is a validated connection configuration. pgx only builds its own
// configuration by parsing a connection string, so dsn renders this into one.
type connConfig struct {

	// Host is a hostname, or the directory of a unix domain socket,
	// Port a TCP port, or the suffix of the socket file name

	Host string
	Port uint16

	// User, Password and Database are sent in the startup message

	User     string
	Password string
	Database string

	// SSLMode is a libpq sslmode, e.g. "disable" or "require";
	// pgx.ParseConfig derives the TLS settings from it

	SSLMode string

	// ConnectTimeout bounds the dial and the startup handshake

	ConnectTimeout time.Duration
}

// NewConnector opens a PostgreSQL connection pool and verifies it is
// reachable, so a configuration mistake fails here instead of at the first query.
//
// Supported option keys:
//   - "host", "port", "user", "pass", "dbname" for a TCP connection
//   - "socket", "user", "pass", "dbname" for a unix domain socket connection
//   - "sslmode" (libpq mode, default "disable") and "connect_timeout" (seconds), both optional
//
// An empty user or password falls back to PGUSER / the OS user and the pgpass
// file as libpq does, and other PG* variables such as PGAPPNAME apply as well.
func NewConnector(opts map[string]string) (lynktable.Connector, error) {

	cfg, err := newConfig(opts)
	if err != nil {
		return nil, err
	}

	pgxCfg, err := pgx.ParseConfig(cfg.dsn())
	if err != nil {
		// pgx prints the connection string in this error, and its password
		// redaction stops at the first quote, so keep only message and cause
		if pgErr, ok := errors.AsType[*pgconn.ParseConfigError](err); ok {
			pgErr.ConnString = ""
		}
		return nil, err
	}

	db := stdlib.OpenDB(*pgxCfg)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}

	return newDialect(db, cfg.Database), nil
}

// newConfig validates the option keys and maps them onto a connection
// configuration, so a bad value fails here with its key named.
func newConfig(opts map[string]string) (connConfig, error) {

	host, socket := opts["host"], opts["socket"]
	if host == "" && socket == "" {
		return connConfig{}, errors.New("Incorrect configuration")
	}

	if host == "" {
		host = socket
	}

	cfg := connConfig{
		Host:           host,
		Port:           5432,
		User:           opts["user"],
		Password:       opts["pass"],
		Database:       opts["dbname"],
		SSLMode:        "disable",
		ConnectTimeout: dialectConnectTimeout,
	}

	if v := opts["port"]; v != "" {
		port, err := strconv.ParseUint(v, 10, 16)
		if err != nil {
			return connConfig{}, fmt.Errorf("Incorrect port %q: %w", v, err)
		}
		cfg.Port = uint16(port)
	}

	if v := opts["sslmode"]; v != "" {
		switch v {
		case "disable", "allow", "prefer", "require", "verify-ca", "verify-full":
		default:
			return connConfig{}, fmt.Errorf("Incorrect sslmode %q", v)
		}
		cfg.SSLMode = v
	}

	if v := opts["connect_timeout"]; v != "" {
		sec, err := strconv.Atoi(v)
		if err != nil || sec <= 0 {
			return connConfig{}, fmt.Errorf("Incorrect connect_timeout %q", v)
		}
		cfg.ConnectTimeout = time.Duration(sec) * time.Second
	}

	return cfg, nil
}

// dsn renders the configuration as a PostgreSQL keyword/value connection
// string, the only input pgx.ParseConfig accepts.
func (cfg connConfig) dsn() string {

	return fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=%s connect_timeout=%d",
		dsnQuote(cfg.Host), cfg.Port,
		dsnQuote(cfg.User), dsnQuote(cfg.Password), dsnQuote(cfg.Database),
		cfg.SSLMode, int(cfg.ConnectTimeout/time.Second))
}

// dsnQuote writes value as a single-quoted keyword/value literal, in which a
// backslash escapes the next character. Quoting every value is what keeps an
// empty or special-character value from corrupting the neighboring keys.
func dsnQuote(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	return `'` + strings.ReplaceAll(value, `'`, `\'`) + `'`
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
