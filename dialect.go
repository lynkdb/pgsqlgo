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
	if len(vars) == 0 {
		return sql, nil
	}

	var (
		b      strings.Builder
		num    = 0
		varIdx = 0
		rs     = make([]interface{}, 0, len(vars))
	)
	b.Grow(len(sql) + len(vars))

	for i := 0; i < len(sql); {
		c := sql[i]

		switch c {
		case '\'':
			isEscape := isEscapeStringPrefix(sql, i)
			b.WriteByte(c)
			i++
			for i < len(sql) {
				ch := sql[i]
				b.WriteByte(ch)
				i++
				if isEscape && ch == '\\' && i < len(sql) {
					b.WriteByte(sql[i])
					i++
					continue
				}
				if ch == '\'' {
					if i < len(sql) && sql[i] == '\'' {
						b.WriteByte(sql[i])
						i++
						continue
					}
					break
				}
			}

		case '"':
			b.WriteByte(c)
			i++
			for i < len(sql) {
				ch := sql[i]
				b.WriteByte(ch)
				i++
				if ch == '"' {
					if i < len(sql) && sql[i] == '"' {
						b.WriteByte(sql[i])
						i++
						continue
					}
					break
				}
			}

		case '-':
			if i+1 < len(sql) && sql[i+1] == '-' {
				end := strings.IndexByte(sql[i+2:], '\n')
				if end < 0 {
					b.WriteString(sql[i:])
					i = len(sql)
				} else {
					next := i + 2 + end + 1
					b.WriteString(sql[i:next])
					i = next
				}
			} else {
				b.WriteByte(c)
				i++
			}

		case '/':
			if i+1 < len(sql) && sql[i+1] == '*' {
				b.WriteString("/*")
				i += 2
				depth := 1
				for i < len(sql) && depth > 0 {
					if i+1 < len(sql) && sql[i] == '/' && sql[i+1] == '*' {
						b.WriteString("/*")
						i += 2
						depth++
					} else if i+1 < len(sql) && sql[i] == '*' && sql[i+1] == '/' {
						b.WriteString("*/")
						i += 2
						depth--
					} else {
						b.WriteByte(sql[i])
						i++
					}
				}
			} else {
				b.WriteByte(c)
				i++
			}

		case '$':
			if tag, ok := matchDollarQuoteTag(sql[i:]); ok {
				b.WriteString(tag)
				i += len(tag)
				end := strings.Index(sql[i:], tag)
				if end < 0 {
					b.WriteString(sql[i:])
					i = len(sql)
				} else {
					next := i + end + len(tag)
					b.WriteString(sql[i:next])
					i = next
				}
			} else {
				b.WriteByte(c)
				i++
			}

		case '?':
			if i+1 < len(sql) && (sql[i+1] == '|' || sql[i+1] == '&') {
				b.WriteString(sql[i : i+2])
				i += 2
			} else if i+1 < len(sql) && sql[i+1] == '?' {
				// unescape doubled question mark for the JSONB key-exists operator
				b.WriteByte('?')
				i += 2
			} else if varIdx < len(vars) {
				v := vars[varIdx]
				varIdx++
				if raw, ok := v.(Raw); ok {
					b.WriteString(string(raw))
				} else {
					num++
					b.WriteByte('$')
					b.WriteString(strconv.Itoa(num))
					rs = append(rs, v)
				}
				i++
			} else {
				b.WriteByte(c)
				i++
			}

		default:
			b.WriteByte(c)
			i++
		}
	}

	// preserve compatibility with queries that already use native $1 placeholders
	for _, v := range vars[varIdx:] {
		if _, ok := v.(Raw); !ok {
			rs = append(rs, v)
		}
	}

	return b.String(), rs
}

func isEscapeStringPrefix(sql string, quoteIdx int) bool {
	if quoteIdx == 0 {
		return false
	}
	prev := sql[quoteIdx-1]
	if prev != 'e' && prev != 'E' {
		return false
	}
	if quoteIdx == 1 {
		return true
	}
	p := sql[quoteIdx-2]
	isIdentChar := (p >= 'a' && p <= 'z') || (p >= 'A' && p <= 'Z') || (p >= '0' && p <= '9') ||
		p == '_' ||
		p == '$'
	return !isIdentChar
}

func matchDollarQuoteTag(s string) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	if s[1] == '$' {
		return "$$", true
	}
	c := s[1]
	if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_') {
		return "", false
	}
	for i := 2; i < len(s); i++ {
		ch := s[i]
		if ch == '$' {
			return s[:i+1], true
		}
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_') {
			return "", false
		}
	}
	return "", false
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
	return dialectQuote + strings.ReplaceAll(
		name,
		dialectQuote,
		dialectQuote+dialectQuote,
	) + dialectQuote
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
