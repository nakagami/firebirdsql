/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2026 Hajime Nakagami

Permission is hereby granted, free of charge, to any person obtaining a copy of
this software and associated documentation files (the "Software"), to deal in
the Software without restriction, including without limitation the rights to
use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
the Software, and to permit persons to whom the Software is furnished to do so,
subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*******************************************************************************/

package firebirdsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodePlan(t *testing.T) {
	tests := []struct {
		name      string
		buf       []byte
		plan      string
		truncated bool
		err       bool
	}{
		{"plan", []byte{isc_info_sql_get_plan, 6, 0, '\n', 'P', 'L', 'A', 'N', ' ', isc_info_end}, "PLAN ", false, false},
		{"no plan", []byte{isc_info_end}, "", false, false},
		{"truncated", []byte{isc_info_truncated}, "", true, false},
		{"cut by server", []byte{isc_info_sql_get_plan, 2, 0, '\n', 'P', isc_info_truncated}, "P", true, false},
		{"cut length", []byte{isc_info_sql_get_plan, 50, 0, '\n', 'P'}, "P", true, false},
		{"other item", []byte{isc_info_sql_stmt_type, 1, 0, 1}, "", false, true},
		{"empty", nil, "", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan, truncated, err := decodePlan(tt.buf, isc_info_sql_get_plan)
			assert.Equal(t, tt.plan, plan)
			assert.Equal(t, tt.truncated, truncated)
			assert.Equal(t, tt.err, err != nil)
		})
	}
}

type planner interface {
	Plan(ctx context.Context, query string, detailed bool) (string, error)
}

func connPlan(t *testing.T, conn *sql.Conn, query string, detailed bool) (string, error) {
	t.Helper()
	var plan string
	err := conn.Raw(func(dc any) error {
		p, ok := dc.(planner)
		if !ok {
			return errors.New("Plan not available")
		}
		var e error
		plan, e = p.Plan(context.Background(), query, detailed)
		return e
	})
	return plan, err
}

func TestPlanLive(t *testing.T) {
	_, dsn, err := CreateTestDatabase("test_plan_")
	require.NoError(t, err)
	db, err := sql.Open("firebirdsql", dsn)
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err = db.ExecContext(ctx, "create table plan_t (id integer not null, name varchar(20))")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "create index plan_ix on plan_t (id)")
	require.NoError(t, err)

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	plan, err := connPlan(t, conn, "select name from plan_t where id = ?", false)
	require.NoError(t, err)
	assert.Equal(t, "PLAN (PLAN_T INDEX (PLAN_IX))", plan)

	// DML has a plan too, and nothing is executed.
	plan, err = connPlan(t, conn, "delete from plan_t where id = 1", false)
	require.NoError(t, err)
	assert.Contains(t, plan, "PLAN_IX")

	plan, err = connPlan(t, conn, "create table x (a int)", false)
	require.NoError(t, err)
	assert.Empty(t, plan)

	_, err = connPlan(t, conn, "select nosuch from plan_t", false)
	var fbErr *FbError
	require.ErrorAs(t, err, &fbErr)

	if get_firebird_major_version(t) >= 3 {
		plan, err = connPlan(t, conn, "select name from plan_t where id = 1", true)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(plan, "Select Expression"), plan)
		assert.Contains(t, plan, `Index "PLAN_IX" Range Scan`)
	}

	// Long plans. Firebird 2.5 allows 31-character names and 256 contexts,
	// which is about 100 union branches, so the length comes from long names
	// and from an OR over many indexes.
	const table = "PLAN_LONG_TABLE_NAME_XXXXXXXXXX"
	cols := make([]string, 20)
	for i := range cols {
		cols[i] = fmt.Sprintf("C%02d", i+1)
	}
	_, err = db.ExecContext(ctx, "create table "+table+" ("+strings.Join(cols, " integer, ")+" integer)")
	require.NoError(t, err)
	for _, c := range cols {
		_, err = db.ExecContext(ctx, "create index PLAN_LONG_INDEX_NAME_XXXXXXX_"+c[1:]+" on "+table+" ("+c+")")
		require.NoError(t, err)
	}
	union := func(where string) string {
		parts := make([]string, 100)
		for i := range parts {
			parts[i] = "select c01 from " + table + " where " + where
		}
		return strings.Join(parts, " union all ")
	}

	// A plan longer than the first info buffer is fetched in full.
	plan, err = connPlan(t, conn, union("c01 = 1"), false)
	require.NoError(t, err)
	assert.Equal(t, 100, strings.Count(plan, "PLAN_LONG_INDEX_NAME_XXXXXXX_01"))
	assert.Greater(t, len(plan), 4*BUFFER_LEN)

	// A plan over 64 KB comes back cut, with ErrPlanTruncated.
	// Firebird 2.5 sends no plan at all for it.
	plan, err = connPlan(t, conn, union(strings.Join(cols, " = 1 or ")+" = 1"), false)
	if get_firebird_major_version(t) >= 3 {
		require.ErrorIs(t, err, ErrPlanTruncated)
		assert.True(t, strings.HasPrefix(plan, "PLAN "), plan[:min(len(plan), 40)])
		assert.Greater(t, len(plan), 60000)
	} else {
		require.NoError(t, err)
		assert.Empty(t, plan)
	}

	// The connection keeps working, inside an explicit transaction too.
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "insert into plan_t values (1, 'a')")
	require.NoError(t, err)
	plan, err = connPlan(t, conn, "select count(*) from plan_t", false)
	require.NoError(t, err)
	assert.Equal(t, "PLAN (PLAN_T NATURAL)", plan)
	var n int
	require.NoError(t, tx.QueryRowContext(ctx, "select count(*) from plan_t").Scan(&n))
	assert.Equal(t, 1, n)
	require.NoError(t, tx.Rollback())
}
