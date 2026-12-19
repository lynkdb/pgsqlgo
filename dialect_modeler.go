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
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lynkdb/lynkapi/go/lynktable"
	"github.com/lynkdb/lynkapi/go/lynktable/modeler"
)

type DialectModeler struct {
	base lynktable.Connector
}

func (dc *DialectModeler) IndexSync(tableName string, index *modeler.Index) error {

	action := ""
	switch index.Type {

	case modeler.IndexTypeIndex:
		action = "INDEX"

	case modeler.IndexTypeUnique:
		action = "UNIQUE INDEX"

	case modeler.IndexTypePrimaryKey:

	default:
		return errors.New("Invalid Index Type Add")
	}

	idxName := index.NameKey(tableName)

	// CREATE UNIQUE INDEX "user__uid_uni" ON "user" ("uid")
	var q string
	if index.Type == modeler.IndexTypePrimaryKey {
		q = fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s PRIMARY KEY (%s)",
			dc.QuoteStr(tableName), dc.QuoteStr(idxName), quoteColumns(index.Columns))
	} else {
		q = fmt.Sprintf("CREATE %s %s ON %s (%s)",
			action, dc.QuoteStr(idxName), dc.QuoteStr(tableName), quoteColumns(index.Columns))
	}

	return dc.base.Exec(q).Err()
}

// indexDropSQL removes an index whether it was created as a plain index or as
// a UNIQUE constraint, whose backing index DROP INDEX alone refuses to drop.
func (dc *DialectModeler) indexDropSQL(tableName, idxName string) string {
	quotedIdx := dc.QuoteStr(idxName)
	return fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s; DROP INDEX IF EXISTS %s",
		dc.QuoteStr(tableName), quotedIdx, quotedIdx)
}

func (dc *DialectModeler) IndexDel(tableName string, index *modeler.Index) error {

	// PRIMARY KEY can be modified, can not be deleted
	if index.Type == modeler.IndexTypePrimaryKey {
		return nil
	}

	return dc.base.Exec(dc.indexDropSQL(tableName, index.NameKey(tableName))).Err()
}

func (dc *DialectModeler) IndexSet(tableName string, index *modeler.Index) error {

	var q string

	idxName := index.NameKey(tableName)
	quotedIdx := dc.QuoteStr(idxName)

	switch index.Type {
	case modeler.IndexTypePrimaryKey:

	case modeler.IndexTypeIndex:
		q = dc.indexDropSQL(tableName, idxName) +
			fmt.Sprintf("; CREATE INDEX %s ON %s (%s)",
				quotedIdx, dc.QuoteStr(tableName), quoteColumns(index.Columns))

	case modeler.IndexTypeUnique:
		q = dc.indexDropSQL(tableName, idxName) +
			fmt.Sprintf("; CREATE UNIQUE INDEX %s ON %s (%s)",
				quotedIdx, dc.QuoteStr(tableName), quoteColumns(index.Columns))

	default:
		return errors.New("Invalid Index Type Set")
	}

	return dc.base.Exec(q).Err()
}

func (dc *DialectModeler) IndexList(tableName string) ([]*modeler.Index, error) {

	var indexes = []*modeler.Index{}

	// PRIMARY KEY from the table constraints
	{
		q := "SELECT kcu.column_name "
		q += "FROM INFORMATION_SCHEMA.table_constraints tc "
		q += "JOIN INFORMATION_SCHEMA.key_column_usage kcu "
		q += "ON tc.constraint_name = kcu.constraint_name "
		q += "AND tc.constraint_schema = kcu.constraint_schema "
		q += "WHERE tc.constraint_type = 'PRIMARY KEY' "
		q += "AND tc.table_schema = 'public' AND tc.table_name = ? "
		q += "ORDER BY kcu.ordinal_position"

		rs := dc.base.QueryRaw(q, tableName)
		if rs.Err() != nil {
			return indexes, rs.Err()
		}

		priCols := []string{}
		for ; rs.Valid(); rs.Next() {
			priCols = append(priCols, rs.Field("column_name").String())
		}

		if len(priCols) > 0 {
			indexes = append(indexes, &modeler.Index{
				Type:    modeler.IndexTypePrimaryKey,
				Columns: priCols,
			})
		}
	}

	q := "SELECT indexname, indexdef "
	q += "FROM pg_indexes "
	q += "WHERE schemaname = 'public' AND tablename = ?"

	rs := dc.base.QueryRaw(q, tableName)
	if rs.Err() != nil {
		return indexes, rs.Err()
	}

	for ; rs.Valid(); rs.Next() {

		var (
			indexName = rs.Field("indexname").String()
			indexDef  = rs.Field("indexdef").String()

			cols  = parseIndexDefColumns(indexDef)
			exist = false

			indexType modeler.IndexType
		)

		// indexes named by Index.NameKey(), e.g. "<table>__<cols>_idx"
		if strings.HasSuffix(indexName, "_idx") {
			indexType = modeler.IndexTypeIndex
		} else if strings.HasSuffix(indexName, "_uni") {
			indexType = modeler.IndexTypeUnique

		} else if strings.HasPrefix(indexName, "idx_") {
			indexType = modeler.IndexTypeIndex
		} else if strings.HasPrefix(indexName, "uni_") {
			indexType = modeler.IndexTypeUnique

		} else if len(indexName) == pgIdentMaxBytes &&
			strings.HasPrefix(indexName, strings.ToLower(tableName)+"__") {
			// PostgreSQL silently truncates identifiers longer than 63 bytes,
			// which can drop the trailing "_idx" or "_uni" suffix.
			if strings.HasPrefix(
				strings.ToUpper(strings.TrimSpace(indexDef)),
				"CREATE UNIQUE INDEX ",
			) {
				indexType = modeler.IndexTypeUnique
			} else {
				indexType = modeler.IndexTypeIndex
			}

		} else {
			continue
		}

		for _, v := range indexes {
			if pgIdentTruncate(v.NameKey(tableName)) == indexName {
				exist = true
				break
			}
		}

		if !exist {
			indexes = append(indexes, modeler.NewIndex(indexType, cols))
		}
	}

	return indexes, nil
}

const pgIdentMaxBytes = 63

func quoteColumns(cols []string) string {
	quoted := make([]string, len(cols))
	for i, col := range cols {
		quoted[i] = quoteIdent(col)
	}
	return strings.Join(quoted, ",")
}

func regclassLiteral(name string) string {
	return "'" + strings.ReplaceAll(quoteIdent(name), "'", "''") + "'"
}

func pgIdentTruncate(name string) string {
	if len(name) <= pgIdentMaxBytes {
		return name
	}
	n := pgIdentMaxBytes
	for n > 0 && !utf8.RuneStart(name[n]) {
		n--
	}
	return name[:n]
}

// parseIndexDefColumns extracts the ordered column names from the first
// parenthesized column list of pg_indexes.indexdef, ignoring trailing clauses
// such as INCLUDE (...) or WHERE (...), and unquoting double-quoted identifiers.
func parseIndexDefColumns(indexDef string) []string {
	var cols []string

	inQuote := false
	start := -1
	for i := 0; i < len(indexDef); i++ {
		c := indexDef[i]
		if c == '"' {
			if inQuote && i+1 < len(indexDef) && indexDef[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if !inQuote && c == '(' {
			start = i + 1
			break
		}
	}
	if start < 0 {
		return cols
	}

	depth := 1
	inQuote = false
	itemStart := start
	addItem := func(raw string) {
		v := strings.TrimSpace(raw)
		if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
			v = strings.ReplaceAll(v[1:len(v)-1], `""`, `"`)
		}
		if v != "" {
			cols = append(cols, v)
		}
	}

	for i := start; i < len(indexDef); i++ {
		c := indexDef[i]
		if c == '"' {
			if inQuote && i+1 < len(indexDef) && indexDef[i+1] == '"' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		switch c {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				addItem(indexDef[itemStart:i])
				return cols
			}
		case ',':
			if depth == 1 {
				addItem(indexDef[itemStart:i])
				itemStart = i + 1
			}
		}
	}

	return cols
}

func (dc *DialectModeler) columnTypeSql(col *modeler.Column) string {

	q := dialectColumnTypeFmt(col)

	if col.NotNullAble {
		q += " NOT NULL"
	}

	if !col.IncrAble {
		if d := columnDefaultSql(col); d != "" {
			q += " DEFAULT " + d
		}
	}

	return fmt.Sprintf(`%s %s`, dc.QuoteStr(col.Name), q)
}

// dialectDefaultFuncs are exact niladic function expressions accepted as a
// column DEFAULT without quoting.
var dialectDefaultFuncs = map[string]bool{
	"now()":             true,
	"current_timestamp": true,
	"current_date":      true,
	"current_time":      true,
	"localtimestamp":    true,
	"gen_random_uuid()": true,
}

// columnDefaultSql renders the value of a DEFAULT clause for col: validated
// numbers, booleans and exact niladic functions are written as is, anything
// else as a string literal. It returns "" when col has no default.
func columnDefaultSql(col *modeler.Column) string {

	v := strings.TrimSpace(col.Default)

	if v == "" || strings.EqualFold(v, "null") {
		return ""
	}

	if dialectDefaultFuncs[strings.ToLower(v)] {
		return v
	}

	if col.IsBool() {
		if strings.EqualFold(v, "true") || strings.EqualFold(v, "false") {
			return strings.ToLower(v)
		}
	} else if col.IsInt() {
		if isIntLiteral(v) {
			return v
		}
	} else if col.IsNumber() {
		if isNumericLiteral(v) {
			return v
		}
	}

	return "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

func isIntLiteral(s string) bool {
	digits := s
	if strings.HasPrefix(digits, "-") {
		digits = digits[1:]
	}
	if !isUnsignedInt(digits) {
		return false
	}
	if _, err := strconv.ParseInt(s, 10, 64); err == nil {
		return true
	}
	_, err := strconv.ParseUint(s, 10, 64)
	return err == nil
}

func isNumericLiteral(s string) bool {
	if strings.HasPrefix(s, "-") {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		return isUnsignedInt(s[:dot]) && isUnsignedInt(s[dot+1:])
	}
	return isUnsignedInt(s)
}

func (dc *DialectModeler) ColumnSync(tableName string, col *modeler.Column) error {

	col.Fix()

	seqName := tableName + "__" + col.Name + "_seq"

	if col.IncrAble {
		q := "CREATE SEQUENCE IF NOT EXISTS " + dc.QuoteStr(seqName) + " START 1 INCREMENT BY 1"
		if err := dc.base.Exec(q).Err(); err != nil {
			return err
		}
	}

	q := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s`,
		dc.QuoteStr(tableName), dc.columnTypeSql(col))

	if col.IncrAble {
		q += fmt.Sprintf(` DEFAULT nextval(%s)`, regclassLiteral(seqName))
	}

	return dc.base.Exec(q).Err()
}

func (dc *DialectModeler) ColumnDel(tableName string, col *modeler.Column) error {

	q := fmt.Sprintf(`ALTER TABLE %s DROP COLUMN IF EXISTS %s`,
		dc.QuoteStr(tableName), dc.QuoteStr(col.Name))

	return dc.base.Exec(q).Err()
}

// ColumnSet alters an existing column to match col. It drops any existing
// default before changing the column type, so PostgreSQL never fails trying to
// cast an incompatible default to the new type.
func (dc *DialectModeler) ColumnSet(tableName string, col *modeler.Column) error {
	return dc.columnSet(tableName, col, false)
}

// columnSet alters an existing column to match col. When isPrimaryKey is true,
// NOT NULL is never dropped because PostgreSQL forbids nullable primary keys.
func (dc *DialectModeler) columnSet(
	tableName string,
	col *modeler.Column,
	isPrimaryKey bool,
) error {

	c := *col
	c.Fix()

	tbl := dc.QuoteStr(tableName)
	colName := dc.QuoteStr(c.Name)

	// drop the old default first so ALTER TYPE cannot fail casting it
	q := fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT;`, tbl, colName)
	q += fmt.Sprintf(
		`ALTER TABLE %s ALTER COLUMN %s TYPE %s;`,
		tbl,
		colName,
		dialectColumnTypeFmt(&c),
	)

	if c.NotNullAble {
		q += fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s SET NOT NULL;`, tbl, colName)
	} else if !isPrimaryKey {
		q += fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL;`, tbl, colName)
	}

	if c.IncrAble {

		seqName := tableName + "__" + c.Name + "_seq"

		q0 := "CREATE SEQUENCE IF NOT EXISTS " + dc.QuoteStr(seqName) + " START 1 INCREMENT BY 1"
		if err := dc.base.Exec(q0).Err(); err != nil {
			return err
		}

		q += fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s SET DEFAULT nextval(%s);`,
			tbl, colName, regclassLiteral(seqName))

	} else if d := columnDefaultSql(&c); d != "" {
		q += fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s;`, tbl, colName, d)
	}

	return dc.base.Exec(q).Err()
}

func (dc *DialectModeler) ColumnList(tableName string) ([]*modeler.Column, error) {

	var (
		cols = []*modeler.Column{}

		selects = []string{
			"column_name",
			"is_nullable",
			"column_default",
			"udt_name",
			"character_maximum_length",
			"numeric_precision",
			"numeric_scale",
		}
	)

	q := "SELECT " + strings.Join(selects, ",")
	q += " FROM INFORMATION_SCHEMA.columns "
	q += "WHERE table_schema = 'public' AND table_name = ? "
	q += "ORDER BY ordinal_position"

	rs := dc.base.QueryRaw(q, tableName)
	if rs.Err() != nil {
		return cols, rs.Err()
	}

	for ; rs.Valid(); rs.Next() {
		cols = append(cols, parseColumn(rs))
	}

	return cols, nil
}

func parseColumn(rs lynktable.Result) *modeler.Column {

	var (
		col = &modeler.Column{}

		columnName    = rs.Field("column_name").String()
		isNullable    = rs.Field("is_nullable").String()
		columnDefault = strings.TrimSpace(rs.Field("column_default").String())
		udtName       = rs.Field("udt_name").String()

		varLength = rs.Field("character_maximum_length").Int()
		numeric_p = rs.Field("numeric_precision").Int()
		numeric_s = rs.Field("numeric_scale").Int()
	)

	col.Name = columnName
	col.NotNullAble = (isNullable != "YES")

	if strings.HasPrefix(columnDefault, "nextval(") {
		col.IncrAble = true
	} else if columnDefault != "" {
		col.Default = columnDefault
	}

	switch udtName {

	case "int8":
		col.Type = "int64"
	case "int4":
		col.Type = "int32"
	case "int2":
		col.Type = "int16"
	case "float8":
		col.Type = "float64"
	case "float4":
		col.Type = "float32"
	case "numeric":
		col.Type = "decimal"
	case "varchar", "bpchar":
		col.Type = "varchar"
	case "text":
		col.Type = "text"
	case "date":
		col.Type = "date"
	case "timestamptz", "timestamp":
		col.Type = "datetime"
	case "bool":
		col.Type = "bool"
	case "bytea":
		col.Type = "bytes"
	case "json", "jsonb":
		col.Type = "json"

	case "_int2":
		col.Type = "int16[]"
	case "_int4":
		col.Type = "int32[]"
	case "_int8":
		col.Type = "int64[]"
	case "_varchar", "_bpchar":
		col.Type = "varchar[]"
	case "_text":
		col.Type = "text[]"
	case "_float4":
		col.Type = "float32[]"
	case "_float8":
		col.Type = "float64[]"
	}

	if col.Type == "varchar" && varLength > 0 {
		col.Length = strconv.Itoa(varLength)
	}

	if col.Type == "decimal" {
		col.Length = fmt.Sprintf("%d,%d", numeric_p, numeric_s)
	}

	if col.Default != "" {

		if n := strings.Index(col.Default, "::"); n > 0 {
			col.Default = strings.Trim(col.Default[:n], "'")
		}

		if col.IsNumber() {
			if col.IsInt() {
				if _, err := strconv.Atoi(col.Default); err != nil {
					col.Default = ""
				}
			}
			if col.IsFloat() {
				if _, err := strconv.ParseFloat(col.Default, 64); err != nil {
					col.Default = ""
				}
			}
		} else if col.IsChar() || col.IsBool() ||
			col.Type == "json" || col.Type == "bytes" ||
			col.Type == "date" || col.Type == "datetime" {

		} else {
			col.Default = ""
		}
	}

	col.Fix()

	return col
}

// primaryKeyColumns returns the columns of the table primary key, if any.
func primaryKeyColumns(table *modeler.Table) []string {
	for _, idx := range table.Indexes {
		if idx.Type == modeler.IndexTypePrimaryKey {
			return idx.Columns
		}
	}
	return nil
}

// columnChanged reports whether the catalog column cur must be altered to
// match col. Both sides are compared as normalized copies, so type aliases
// such as uint32 and int64 (both bigint) or "VARCHAR" and varchar are equal,
// and a primary key column counts as NOT NULL whatever the schema declares.
func columnChanged(col, cur *modeler.Column, pkey []string) bool {

	col, cur = columnNorm(col, pkey), columnNorm(cur, pkey)

	if dialectColumnTypeFmt(col) != dialectColumnTypeFmt(cur) ||
		col.NotNullAble != cur.NotNullAble ||
		col.IncrAble != cur.IncrAble {
		return true
	}

	// an auto-increment column carries its sequence default implicitly
	return !col.IncrAble && columnDefaultSql(col) != columnDefaultSql(cur)
}

// columnNorm returns a normalized copy of col, the original is left untouched.
func columnNorm(col *modeler.Column, pkey []string) *modeler.Column {

	c := *col
	c.Fix()

	if slices.Contains(pkey, c.Name) {
		c.NotNullAble = true
	}

	return &c
}

func (dc *DialectModeler) TableSync(table *modeler.Table) error {

	var (
		pq = "" // sequence DDL, must run before the table DDL
		nq = "" // standalone index DDL, must run after the table DDL
	)

	q := "CREATE TABLE IF NOT EXISTS " + dc.QuoteStr(table.Name) + "("

	// Column
	for _, col := range table.Columns {

		col.Fix()

		seqName := table.Name + "__" + col.Name + "_seq"

		if col.IncrAble {
			pq += fmt.Sprintf(
				"CREATE SEQUENCE IF NOT EXISTS %s START 1 INCREMENT BY 1;\n",
				dc.QuoteStr(seqName),
			)
		}

		q += fmt.Sprintf("\n%s", dc.columnTypeSql(col))

		if col.IncrAble {
			q += fmt.Sprintf(` DEFAULT nextval(%s)`, regclassLiteral(seqName))
		}

		q += ","
	}

	// Index
	for _, index := range table.Indexes {

		idxName := index.NameKey(table.Name)

		switch index.Type {

		case modeler.IndexTypePrimaryKey:
			q += fmt.Sprintf("\nPRIMARY KEY (%s),", quoteColumns(index.Columns))

		case modeler.IndexTypeIndex:
			nq += fmt.Sprintf("\nCREATE INDEX IF NOT EXISTS %s ON %s (%s);",
				dc.QuoteStr(idxName), dc.QuoteStr(table.Name), quoteColumns(index.Columns))

		case modeler.IndexTypeUnique:
			q += fmt.Sprintf("\nCONSTRAINT %s UNIQUE (%s),",
				dc.QuoteStr(idxName), quoteColumns(index.Columns))

		default:
			return errors.New("Invalid Index Type Add")
		}
	}

	q = strings.TrimRight(q, ",")
	q += ");"

	if pq != "" {
		if err := dc.base.Exec(pq).Err(); err != nil {
			return err
		}
	}

	if err := dc.base.Exec(q).Err(); err != nil {
		return err
	}

	if nq != "" {
		return dc.base.Exec(nq).Err()
	}

	return nil
}

func (dc *DialectModeler) TableList() ([]*modeler.Table, error) {

	var tables = []*modeler.Table{}

	q := "SELECT table_name "
	q += "FROM INFORMATION_SCHEMA.tables "
	q += "WHERE table_schema = 'public' AND table_type = 'BASE TABLE' "
	q += "ORDER BY table_name"

	rs := dc.base.QueryRaw(q)
	if rs.Err() != nil {
		return nil, rs.Err()
	}

	for ; rs.Valid(); rs.Next() {

		name := rs.Field("table_name").String()

		idxs, err := dc.IndexList(name)
		if err != nil {
			return nil, err
		}

		cols, err := dc.ColumnList(name)
		if err != nil {
			return nil, err
		}

		tables = append(tables, &modeler.Table{
			Name:    name,
			Engine:  "",
			Charset: "UTF8",
			Columns: cols,
			Indexes: idxs,
			Comment: "",
		})
	}

	return tables, nil
}

func (dc *DialectModeler) TableExist(tableName string) bool {

	q := "SELECT table_name FROM INFORMATION_SCHEMA.tables "
	q += "WHERE table_schema = 'public' AND table_name = ?"

	rs := dc.base.QueryRaw(q, tableName)

	return rs.Valid()
}

func (dc *DialectModeler) SchemaSync(newds *modeler.Schema) error {

	curds, err := dc.Schema()
	if err != nil {
		return err
	}

	for _, newTable := range newds.Tables {

		var (
			exist    = false
			curTable *modeler.Table
		)

		for _, curTable = range curds.Tables {

			if newTable.Name == curTable.Name {
				exist = true
				break
			}
		}

		if !exist {
			if err := dc.TableSync(newTable); err != nil {
				return err
			}
			continue
		}

		// Column
		pkey := primaryKeyColumns(curTable)

		for _, newcol := range newTable.Columns {

			var (
				colExist  = false
				colChange = false
			)

			for _, curcol := range curTable.Columns {

				if newcol.Name != curcol.Name {
					continue
				}

				colExist = true
				colChange = columnChanged(newcol, curcol, pkey)

				break
			}

			if !colExist {
				if err := dc.ColumnSync(newTable.Name, newcol); err != nil {
					return err
				}
			}

			if colChange {
				if err := dc.columnSet(
					newTable.Name,
					newcol,
					slices.Contains(pkey, newcol.Name),
				); err != nil {
					return err
				}
			}
		}

		// Delete Unused Indexes
		for _, curidx := range curTable.Indexes {

			curExist := false

			for _, newidx := range newTable.Indexes {

				if newidx.NameKey(curTable.Name) == curidx.NameKey(curTable.Name) {
					curExist = true
					break
				}
			}

			if !curExist {
				if err := dc.IndexDel(newTable.Name, curidx); err != nil {
					return err
				}
			}
		}

		// Delete Unused Columns
		for _, curcol := range curTable.Columns {

			colExist := false

			for _, newcol := range newTable.Columns {

				if newcol.Name == curcol.Name {
					colExist = true
					break
				}
			}

			if !colExist {
				if err := dc.ColumnDel(newTable.Name, curcol); err != nil {
					return err
				}
			}
		}

		// Add New, or Update Changed Indexes
		for _, newidx := range newTable.Indexes {

			var (
				newIdxExist  = false
				newIdxChange = false
			)

			for _, curidx := range curTable.Indexes {

				if newidx.NameKey(newTable.Name) != curidx.NameKey(newTable.Name) {
					continue
				}

				newIdxExist = true

				if newidx.Type != curidx.Type ||
					!slices.Equal(newidx.Columns, curidx.Columns) {

					newIdxChange = true
				}

				break
			}

			if newIdxChange {
				if err := dc.IndexSet(newTable.Name, newidx); err != nil {
					return err
				}

			} else if !newIdxExist {
				if err := dc.IndexSync(newTable.Name, newidx); err != nil {
					return err
				}
			}
		}
	}

	return nil
}

func (dc *DialectModeler) Schema() (*modeler.Schema, error) {

	var (
		ds = &modeler.Schema{
			Charset: "UTF8",
		}
		err error
	)

	ds.Tables, err = dc.TableList()

	return ds, err
}

func (dc *DialectModeler) QuoteStr(str string) string {
	return quoteIdent(str)
}
