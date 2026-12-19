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
	"time"

	"github.com/lib/pq"
)

func TestNewConfig(t *testing.T) {

	tests := []struct {
		name string
		opts map[string]string

		host     string
		port     uint16
		user     string
		password string
		database string
		sslMode  pq.SSLMode
		timeout  time.Duration

		wantErr bool
	}{
		{
			name:     "tcp without port",
			opts:     map[string]string{"host": "db.local", "user": "u", "pass": "secret", "dbname": "d"},
			host:     "db.local",
			port:     5432,
			user:     "u",
			password: "secret",
			database: "d",
			sslMode:  pq.SSLModeDisable,
			timeout:  dialectConnectTimeout,
		},
		{
			// an empty password used to swallow the dbname token in the DSN
			name:     "empty password",
			opts:     map[string]string{"host": "db.local", "user": "u", "dbname": "d"},
			host:     "db.local",
			port:     5432,
			user:     "u",
			database: "d",
			sslMode:  pq.SSLModeDisable,
			timeout:  dialectConnectTimeout,
		},
		{
			name:     "password with spaces",
			opts:     map[string]string{"host": "db.local", "user": "u", "pass": "two words", "dbname": "d"},
			host:     "db.local",
			port:     5432,
			user:     "u",
			password: "two words",
			database: "d",
			sslMode:  pq.SSLModeDisable,
			timeout:  dialectConnectTimeout,
		},
		{
			name:     "socket with port",
			opts:     map[string]string{"socket": "/tmp", "port": "54329", "user": "u", "dbname": "d"},
			host:     "/tmp",
			port:     54329,
			user:     "u",
			database: "d",
			sslMode:  pq.SSLModeDisable,
			timeout:  dialectConnectTimeout,
		},
		{
			name:    "sslmode and connect_timeout",
			opts:    map[string]string{"host": "db.local", "user": "u", "sslmode": "require", "connect_timeout": "2"},
			host:    "db.local",
			port:    5432,
			user:    "u",
			sslMode: pq.SSLModeRequire,
			timeout: 2 * time.Second,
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

		if cfg.Host != test.host || cfg.Port != test.port ||
			cfg.User != test.user || cfg.Password != test.password ||
			cfg.Database != test.database || cfg.SSLMode != test.sslMode ||
			cfg.ConnectTimeout != test.timeout {
			t.Errorf("%s: got %+v", test.name, cfg)
		}
	}
}

func TestUpsert(t *testing.T) {

	tests := []struct {
		name string
		item map[string]any
		keys map[string]any

		sql string
		num int
	}{
		{
			// the key is part of the row, as in the common call shape
			name: "key in row",
			item: map[string]any{"id": int64(1), "name": "a"},
			keys: map[string]any{"id": int64(1)},
			sql:  `INSERT INTO "up_t" ("id","name") VALUES ($1,$2) ON CONFLICT ("id") DO UPDATE SET "id" = EXCLUDED."id","name" = EXCLUDED."name"`,
			num:  2,
		},
		{
			name: "composite keys outside the row",
			item: map[string]any{"name": "a"},
			keys: map[string]any{"tenant": int64(1), "id": int64(2)},
			sql:  `INSERT INTO "up_t" ("name","id","tenant") VALUES ($1,$2,$3) ON CONFLICT ("id","tenant") DO UPDATE SET "name" = EXCLUDED."name"`,
			num:  3,
		},
	}

	for _, test := range tests {

		db, dc := newFakeConnector()

		if rs := dc.Upsert("up_t", test.item, test.keys); rs.Err() != nil {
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
