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
	"fmt"
	"strconv"
	"strings"

	"github.com/lynkdb/lynkapi/go/lynktable"
	"github.com/lynkdb/lynkapi/go/lynktable/modeler"
)

const (
	dialectQuote = `"`
)

// Numeric Types
// Name Storage Size Description Range
// smallint    2 bytes   small-range integer -32768 to +32767
// integer     4 bytes   typical choice for integer -2147483648 to +2147483647
// bigint      8 bytes   large-range integer -9223372036854775808 to +9223372036854775807
// decimal     variable  user-specified precision, exact up to 131072 digits before the decimal point; up to 16383 digits after the decimal point
// numeric     variable  user-specified precision, exact up to 131072 digits before the decimal point; up to 16383 digits after the decimal point
// real        4 bytes   variable-precision, inexact 6 decimal digits precision
// double      precision 8 bytes variable-precision, inexact 15 decimal digits precision
// smallserial 2 bytes   small autoincrementing integer 1 to 32767
// serial      4 bytes   autoincrementing integer 1 to 2147483647
// bigserial   8 bytes   large autoincrementing integer 1 to 9223372036854775807

// Character Types
// Name	Description
// character varying(n), varchar(n)	variable-length with limit
// character(n), char(n)	fixed-length, blank padded
// text	variable unlimited length

var dialectColumnTypes = map[string]string{
	"bool": "boolean",

	"varchar":   "varchar",
	"varchar[]": "varchar[]",
	"text":      "text",
	"text[]":    "text[]",
	"json":      "jsonb",
	"bytes":     "bytea",
	"blob":      "bytea",

	"date":     "date",
	"datetime": "timestamp with time zone",

	"int8":    "smallint",
	"int16":   "smallint",
	"int32":   "integer",
	"int64":   "bigint",
	"int16[]": "smallint[]",
	"int32[]": "integer[]",
	"int64[]": "bigint[]",

	"uint8":    "smallint",
	"uint16":   "integer",
	"uint32":   "bigint",
	"uint64":   "bigint",
	"uint16[]": "integer[]",
	"uint32[]": "bigint[]",

	"float32":   "real",
	"float64":   "double precision",
	"float32[]": "real[]",
	"float64[]": "double precision[]",

	"decimal": "numeric",

	// legacy logical types kept for schemas authored before lynktable
	"string":          "varchar",
	"string-text":     "text",
	"float64-decimal": "numeric",
}

func dialectColumnTypeFmt(col *modeler.Column) string {

	// lynktable matches column types case-insensitively, e.g. "INT64"
	col.Type = strings.ToLower(strings.TrimSpace(col.Type))

	sql, ok := dialectColumnTypes[col.Type]
	if !ok {
		return col.Type
	}

	col.Fix()

	switch col.Type {

	case "varchar", "string":
		if col.Length != "" {
			sql = fmt.Sprintf("%s(%s)", sql, col.Length)
		}

	case "decimal", "float64-decimal":
		lens := strings.Split(col.Length, ",")
		if lens[0] == "" {
			lens[0] = "10"
		}
		if len(lens) < 2 {
			lens = append(lens, "2")
		}
		sql = fmt.Sprintf("%s(%s, %s)", sql, lens[0], lens[1])
	}

	return sql
}

var dialectStmts = map[string]string{
	"igsert": "INSERT INTO %s (%s) VALUES (%s) ON CONFLICT DO NOTHING", // >= v9.5
}

var dialectAllowFuncs = map[string]bool{
	"COUNT":   true,
	"SUM":     true,
	"LENGTH":  true,
	"MIN":     true,
	"MAX":     true,
	"MOD":     true,
	"NEXTVAL": true,
	"CURRVAL": true,
	"SETVAL":  true,
	"LASTVAL": true,
}

// Raw is a SQL expression written verbatim into the statement instead of being
// bound as a parameter, e.g. Raw("nextval('t__id_seq')"). Only wrap trusted,
// developer-authored expressions: a Raw value is never escaped.
type Raw string

func dialectStmtBindVar(sql string, vars []interface{}) (string, []interface{}) {
	var (
		num = 0
		rs  []interface{}
	)
	for _, v := range vars {
		if vf := dialectStmtBindVarFunc(v); vf != "" {
			sql = strings.Replace(sql, "?", vf, 1)
		} else {
			num += 1
			sql = strings.Replace(sql, "?", "$"+strconv.Itoa(num), 1)
			rs = append(rs, v)
		}
	}
	return sql, rs
}

// dialectStmtBindVarFunc inlines Raw values only. Plain strings are always
// bound, so user input can never turn into SQL.
func dialectStmtBindVarFunc(val interface{}) string {
	if v, ok := val.(Raw); ok {
		return string(v)
	}
	return ""
}

func dialectQuoteStr(name string) string {

	if name == "*" {
		return name
	}

	if strings.HasSuffix(name, ")") {
		if n := strings.IndexByte(name, '('); n > 0 {
			upName := strings.ToUpper(name[:n])
			if dialectAllowFuncs[upName] && isSafeFuncArgs(name[n+1:len(name)-1]) {
				return name
			}
		}
	}

	return quoteIdent(name)
}

// isSafeFuncArgs validates the argument list of an allowlisted SQL function
// call. Only empty, "*", simple or table-qualified identifiers, unsigned
// integers, and single-quoted simple identifiers are accepted.
func isSafeFuncArgs(args string) bool {
	args = strings.TrimSpace(args)
	if args == "" || args == "*" {
		return true
	}

	for _, part := range strings.Split(args, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			return false
		}
		if len(p) >= 2 && p[0] == '\'' && p[len(p)-1] == '\'' {
			if !isSimpleIdent(p[1 : len(p)-1]) {
				return false
			}
			continue
		}
		if isUnsignedInt(p) || isQualifiedIdent(p) {
			continue
		}
		return false
	}

	return true
}

func isQualifiedIdent(s string) bool {
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		return isSimpleIdent(s[:dot]) && isSimpleIdent(s[dot+1:])
	}
	return isSimpleIdent(s)
}

func isSimpleIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func isUnsignedInt(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// quoteIdent quotes an identifier, doubling any embedded quote character.
func quoteIdent(name string) string {
	return dialectQuote + strings.ReplaceAll(name, dialectQuote, dialectQuote+dialectQuote) + dialectQuote
}

type Dialect struct {
	*lynktable.Base
	dbName string
}

func (dc *Dialect) DBName() string {
	return dc.dbName
}

func (dc *Dialect) Modeler() modeler.Modeler {
	return &DialectModeler{
		base: dc,
	}
}

func (dc *Dialect) QuoteStr(str string) string {
	return quoteIdent(str)
}

func (dc *Dialect) NewFilter() lynktable.Filter {
	return NewFilter()
}

func (dc *Dialect) NewQueryer() lynktable.Queryer {
	return NewQueryer()
}
