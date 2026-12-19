// Copyright 2018 Eryx <evorui аt gmail dοt com>, All rights reserved.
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
	"strings"

	"github.com/lynkdb/lynkapi/go/lynktable"
)

const (
	filterExprSep = "."
)

var filterOperators = map[string]string{
	"eq":   "= ?",
	"ne":   "<> ?",
	"gt":   "> ?",
	"ge":   ">= ?",
	"lt":   "< ?",
	"le":   "<= ?",
	"like": "LIKE ?",
	"in":   "IN (?)",
}

type filterItem struct {
	exprs   []string
	args    []interface{}
	isOr    bool
	invalid bool
}

type Filter struct {
	params []filterItem
}

func NewFilter() lynktable.Filter {
	return &Filter{}
}

func (fr *Filter) Reset() lynktable.Filter {
	fr.params = []filterItem{}
	return fr
}

func (fr *Filter) And(expr string, args ...interface{}) lynktable.Filter {

	if fr == nil {
		return nil
	}

	if expr == "" || len(args) == 0 {
		fr.params = append(fr.params, filterItem{invalid: true})
		return fr
	}

	fr.params = append(fr.params, filterItem{
		exprs: strings.Split(expr, filterExprSep),
		args:  args,
	})

	return fr
}

func (fr *Filter) Or(expr string, args ...interface{}) lynktable.Filter {

	if fr == nil {
		return nil
	}

	if expr == "" || len(args) == 0 {
		fr.params = append(fr.params, filterItem{isOr: true, invalid: true})
		return fr
	}

	fr.params = append(fr.params, filterItem{
		exprs: strings.Split(expr, filterExprSep),
		args:  args,
		isOr:  true,
	})

	return fr
}

func (fr *Filter) Parse() (where string, params []interface{}) {

	if fr == nil || len(fr.params) == 0 {
		return
	}

	conds := make([]string, len(fr.params))

	for i, p := range fr.params {

		if p.invalid {
			conds[i] = "1 = ?"
			params = append(params, 0)
			continue
		}

		if len(p.exprs) == 1 {
			conds[i] = fmt.Sprintf("%s = ?", dialectQuoteStr(p.exprs[0]))
			params = append(params, p.args[0])
			continue
		}

		operator, ok := filterOperators[p.exprs[1]]
		if !ok {
			// fail closed on unknown operators instead of silently matching with "="
			conds[i] = "1 = ?"
			params = append(params, 0)
			continue
		}

		if p.exprs[1] == "in" {

			res := make([]string, len(p.args))
			for j := range p.args {
				res[j] = "?"
			}

			conds[i] = fmt.Sprintf(
				"%s IN (%s)",
				dialectQuoteStr(p.exprs[0]),
				strings.Join(res, ","),
			)
			params = append(params, p.args...)

		} else {

			conds[i] = fmt.Sprintf("%s %s", dialectQuoteStr(p.exprs[0]), operator)
			params = append(params, p.args[0])
		}
	}

	// parenthesize every OR chain, so a AND b OR c AND d keeps the AND
	// conditions around the alternatives instead of losing them to the
	// SQL precedence of AND over OR
	open := false
	for i := 1; i < len(conds); i++ {
		if fr.params[i].isOr {
			if !open {
				conds[i-1] = "(" + conds[i-1]
				open = true
			}
		} else if open {
			conds[i-1] += ")"
			open = false
		}
	}
	if open {
		conds[len(conds)-1] += ")"
	}

	for i, c := range conds {
		if i > 0 {
			if fr.params[i].isOr {
				where += "OR "
			} else {
				where += "AND "
			}
		}
		where += c + " "
	}

	return
}
