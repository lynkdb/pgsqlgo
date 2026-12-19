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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestNewConfig(t *testing.T) {

	tests := []struct {
		name string
		opts map[string]string

		want connConfig

		wantErr bool
	}{
		{
			name: "tcp without port",
			opts: map[string]string{
				"host":   "db.local",
				"user":   "u",
				"pass":   "secret",
				"dbname": "d",
			},
			want: connConfig{
				Host:           "db.local",
				Port:           5432,
				User:           "u",
				Password:       "secret",
				Database:       "d",
				SSLMode:        "disable",
				ConnectTimeout: dialectConnectTimeout,
			},
		},
		{
			// an empty password used to swallow the dbname token in the DSN
			name: "empty password",
			opts: map[string]string{"host": "db.local", "user": "u", "dbname": "d"},
			want: connConfig{Host: "db.local", Port: 5432, User: "u", Database: "d",
				SSLMode: "disable", ConnectTimeout: dialectConnectTimeout},
		},
		{
			name: "password with spaces",
			opts: map[string]string{
				"host":   "db.local",
				"user":   "u",
				"pass":   "two words",
				"dbname": "d",
			},
			want: connConfig{
				Host:           "db.local",
				Port:           5432,
				User:           "u",
				Password:       "two words",
				Database:       "d",
				SSLMode:        "disable",
				ConnectTimeout: dialectConnectTimeout,
			},
		},
		{
			name: "socket with port",
			opts: map[string]string{"socket": "/tmp", "port": "54329", "user": "u", "dbname": "d"},
			want: connConfig{Host: "/tmp", Port: 54329, User: "u", Database: "d",
				SSLMode: "disable", ConnectTimeout: dialectConnectTimeout},
		},
		{
			name: "sslmode and connect_timeout",
			opts: map[string]string{
				"host":            "db.local",
				"user":            "u",
				"sslmode":         "require",
				"connect_timeout": "2",
			},
			want: connConfig{
				Host:           "db.local",
				Port:           5432,
				User:           "u",
				SSLMode:        "require",
				ConnectTimeout: 2 * time.Second,
			},
		},
		{
			name:    "no host",
			opts:    map[string]string{"user": "u"},
			wantErr: true,
		},
		{
			name:    "bad port",
			opts:    map[string]string{"host": "db.local", "port": "five"},
			wantErr: true,
		},
		{
			name:    "bad sslmode",
			opts:    map[string]string{"host": "db.local", "sslmode": "whatever"},
			wantErr: true,
		},
		{
			name:    "bad connect_timeout",
			opts:    map[string]string{"host": "db.local", "connect_timeout": "0"},
			wantErr: true,
		},
	}

	for _, test := range tests {

		cfg, err := newConfig(test.opts)

		if test.wantErr {
			if err == nil {
				t.Errorf("%s: expected an error, got %+v", test.name, cfg)
			}
			continue
		}

		if err != nil {
			t.Errorf("%s: %v", test.name, err)
			continue
		}

		if cfg != test.want {
			t.Errorf("%s: got %+v, want %+v", test.name, cfg, test.want)
		}
	}
}

func TestConnConfigDSN(t *testing.T) {

	// pgx consults a passfile for an empty password, which must not happen here
	t.Setenv("PGPASSFILE", filepath.Join(t.TempDir(), "pgpass"))

	tests := []struct {
		name string
		opts map[string]string

		dsn string
	}{
		{
			name: "defaults",
			opts: map[string]string{
				"host":   "db.local",
				"user":   "u",
				"pass":   "secret",
				"dbname": "d",
			},
			dsn: `host='db.local' port=5432 user='u' password='secret' dbname='d' sslmode=disable connect_timeout=5`,
		},
		{
			name: "empty password",
			opts: map[string]string{"host": "db.local", "user": "u", "dbname": "d"},
			dsn:  `host='db.local' port=5432 user='u' password='' dbname='d' sslmode=disable connect_timeout=5`,
		},
		{
			// quotes, backslashes, spaces and the key separator are all literal
			// inside the quotes
			name: "special characters",
			opts: map[string]string{
				"host": "db.local", "user": `u's=e\ r`,
				"pass": `p'w\o rd`, "dbname": "d b", "sslmode": "require", "connect_timeout": "2",
			},
			dsn: `host='db.local' port=5432 user='u\'s=e\\ r' password='p\'w\\o rd' dbname='d b' sslmode=require connect_timeout=2`,
		},
	}

	for _, test := range tests {

		cfg, err := newConfig(test.opts)
		if err != nil {
			t.Errorf("%s: %v", test.name, err)
			continue
		}

		dsn := cfg.dsn()
		if dsn != test.dsn {
			t.Errorf("%s: got %s, want %s", test.name, dsn, test.dsn)
		}

		// the driver must read back exactly what was configured
		pgxCfg, err := pgx.ParseConfig(dsn)
		if err != nil {
			t.Errorf("%s: %v", test.name, err)
			continue
		}

		// TLS follows the sslmode: none for "disable", configured for the other modes here
		if pgxCfg.Host != cfg.Host || pgxCfg.Port != cfg.Port ||
			pgxCfg.User != cfg.User || pgxCfg.Password != cfg.Password ||
			pgxCfg.Database != cfg.Database || pgxCfg.ConnectTimeout != cfg.ConnectTimeout ||
			(pgxCfg.TLSConfig == nil) != (cfg.SSLMode == "disable") {
			t.Errorf(
				"%s: parsed as host=%q port=%d user=%q dbname=%q timeout=%s tls=%v",
				test.name,
				pgxCfg.Host,
				pgxCfg.Port,
				pgxCfg.User,
				pgxCfg.Database,
				pgxCfg.ConnectTimeout,
				pgxCfg.TLSConfig != nil,
			)
		}
	}
}

// A connection string pgx rejects must fail before any network access, and the
// error must carry neither the string nor the password.
func TestNewConnectorParseError(t *testing.T) {

	// pgx refuses a NUL byte in any value
	_, err := NewConnector(
		map[string]string{"host": "db\x00local", "user": "u", "pass": "p'w", "dbname": "d"},
	)
	if err == nil {
		t.Fatal("expected an error")
	}

	if !strings.Contains(err.Error(), "NUL byte") {
		t.Errorf("expected the pgx cause, got %v", err)
	}

	if strings.Contains(err.Error(), "db\x00local") || strings.Contains(err.Error(), "p'w") {
		t.Errorf("error leaks the connection string: %v", err)
	}
}

func TestUpsert(t *testing.T) {

	tests := []struct {
		name  string
		table string
		item  map[string]any
		keys  map[string]any

		sql string
		num int
	}{
		{
			// the key is part of the row, as in the common call shape
			name:  "key in row",
			table: "up_t",
			item:  map[string]any{"id": int64(1), "name": "a"},
			keys:  map[string]any{"id": int64(1)},
			sql:   `INSERT INTO "up_t" ("id","name") VALUES ($1,$2) ON CONFLICT ("id") DO UPDATE SET "id" = EXCLUDED."id","name" = EXCLUDED."name"`,
			num:   2,
		},
		{
			name:  "composite keys outside the row",
			table: "up_t",
			item:  map[string]any{"name": "a"},
			keys:  map[string]any{"tenant": int64(1), "id": int64(2)},
			sql:   `INSERT INTO "up_t" ("name","id","tenant") VALUES ($1,$2,$3) ON CONFLICT ("id","tenant") DO UPDATE SET "name" = EXCLUDED."name"`,
			num:   3,
		},
		{
			// identifiers that look like allowlisted functions must still be quoted
			name:  "function-like identifiers are quoted",
			table: "COUNT(t)",
			item:  map[string]any{"COUNT(x)": int64(1)},
			keys:  map[string]any{"COUNT(x)": int64(1)},
			sql:   `INSERT INTO "COUNT(t)" ("COUNT(x)") VALUES ($1) ON CONFLICT ("COUNT(x)") DO UPDATE SET "COUNT(x)" = EXCLUDED."COUNT(x)"`,
			num:   1,
		},
	}

	for _, test := range tests {

		db, dc := newFakeConnector()

		if rs := dc.Upsert(test.table, test.item, test.keys); rs.Err() != nil {
			t.Errorf("%s: %v", test.name, rs.Err())
			continue
		}

		if got := db.last(); got != test.sql {
			t.Errorf("%s: got %s, want %s", test.name, got, test.sql)
		}

		if n := strings.Count(db.last(), "$"); n != test.num {
			t.Errorf("%s: got %d bound vars, want %d", test.name, n, test.num)
		}
	}
}
