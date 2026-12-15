/*
******************************************************************************
The MIT License (MIT)

# Copyright (c) 2026 Hajime Nakagami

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
******************************************************************************
*/
package firebirdsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestToStoredInt(t *testing.T) {
	numeric92 := xSQLVAR{sqltype: SQL_TYPE_LONG, sqlscale: -2}
	bigint := xSQLVAR{sqltype: SQL_TYPE_INT64}
	numeric184 := xSQLVAR{sqltype: SQL_TYPE_INT64, sqlscale: -4}
	smallint := xSQLVAR{sqltype: SQL_TYPE_SHORT}
	cases := []struct {
		x       xSQLVAR
		in      driver.Value
		want    int64
		wantErr bool
	}{
		{numeric92, "12.34", 1234, false},
		{numeric92, []byte("12.34"), 1234, false},
		{numeric92, " -0.05 ", -5, false},
		{numeric92, ".5", 50, false},
		{numeric92, "5.", 500, false},
		{numeric92, "+1.5e1", 1500, false},
		{numeric92, "1234e-4", 12, false},
		{numeric92, "1.005", 101, false},
		{numeric92, "-1.005", -101, false},
		{numeric92, "0.004", 0, false},
		{numeric92, "1e-9999", 0, false},
		{numeric92, "0e9999", 0, false},
		{numeric92, int64(12), 1200, false},
		{numeric92, 12, 1200, false},
		{numeric92, uint64(12), 1200, false},
		{numeric92, 12.34, 1234, false},
		{numeric92, float32(0.5), 50, false},
		{numeric92, "21474836.47", math.MaxInt32, false},
		{numeric92, "21474836.48", 0, true},
		{numeric92, "1e9999", 0, true},
		{numeric92, "1e9223372036854775807", 0, true},
		{numeric92, math.NaN(), 0, true},
		{numeric92, math.Inf(1), 0, true},
		{numeric92, "", 0, true},
		{numeric92, ".", 0, true},
		{numeric92, "--1", 0, true},
		{numeric92, "1.2.3", 0, true},
		{numeric92, "1/2", 0, true},
		{numeric92, "0x10", 0, true},
		{numeric184, "922337203685477.5807", math.MaxInt64, false},
		{numeric184, "-922337203685477.5808", math.MinInt64, false},
		{numeric184, "922337203685477.5808", 0, true},
		{numeric184, int64(math.MaxInt64), 0, true},
		{bigint, int64(math.MinInt64), math.MinInt64, false},
		{bigint, uint64(math.MaxUint64), 0, true},
		{bigint, float64(1 << 63), 0, true},
		{bigint, 1.5, 2, false},
		{smallint, int64(math.MaxInt16), math.MaxInt16, false},
		{smallint, int64(math.MaxInt16 + 1), 0, true},
		{xSQLVAR{sqltype: SQL_TYPE_INT64, sqlscale: 2}, int64(1250), 13, false},
		{xSQLVAR{sqltype: SQL_TYPE_INT64, sqlscale: 2}, "-1249", -12, false},
		{xSQLVAR{sqltype: SQL_TYPE_INT64, sqlscale: -100}, int64(1), 0, true},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%d,%d/%T(%v)", c.x.sqltype, c.x.sqlscale, c.in, c.in), func(t *testing.T) {
			got, err := toStoredInt(c.in, c.x)
			require.Equal(t, c.wantErr, err != nil, "err = %v", err)
			require.Equal(t, c.want, got)
		})
	}
}

// The number a batch stores must be the number db.Exec stores, or both must refuse it.
func TestBatchNumericLikeExec(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_numeric_")
	requireBatchSupport(t, db)
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	viaBatch := func(query string, args ...driver.Value) error {
		return conn.Raw(func(dc any) error {
			b, err := dc.(*firebirdsqlConn).PrepareBatch(ctx, query, BatchOptions{})
			if err != nil {
				return err
			}
			defer b.Close()
			if err := b.Add(args...); err != nil {
				return err
			}
			_, err = b.Exec(ctx)
			return err
		})
	}

	columns := map[string][]driver.Value{
		"NUMERIC(4,2)": {"12.34", "-12.345", int64(12), 12.34, "327.67", "327.68", int64(400)},
		"NUMERIC(9,2)": {"12.34", "5.5", "-0.05", "1.005", "-1.005", "1.5e3", " 7.1 ", int64(550), int64(-12),
			12.34, -12.34, 0.1, 1.115, 12.345, 2.675, "21474836.47", "21474836.48", 1e10, "abc", ""},
		"DECIMAL(18,4)": {"12345678901234.5678", "-12345678901234.5678", int64(550), 0.00005, "922337203685477.5807",
			"922337203685477.5808"},
		"SMALLINT": {int64(32767), int64(-32768), int64(32768), "5", "5.5", 2.5, -2.5, 1.4},
		"INTEGER":  {int64(math.MaxInt32), int64(math.MaxInt32 + 1), "42", 1.5},
		"BIGINT":   {int64(math.MaxInt64), int64(math.MinInt64), "9223372036854775807", "9223372036854775808", 1e15},
	}
	i := 0
	for column, values := range columns {
		i++
		table := fmt.Sprintf("t_num_%d", i)
		mustExec(t, ctx, conn, "CREATE TABLE "+table+" (src VARCHAR(5), v "+column+")")
		query := "INSERT INTO " + table + " (src, v) VALUES (?, ?)"
		for _, v := range append(values, nil) {
			t.Run(fmt.Sprintf("%s/%T(%v)", column, v, v), func(t *testing.T) {
				mustExec(t, ctx, conn, "DELETE FROM "+table)
				_, execErr := conn.ExecContext(ctx, query, "exec", v)
				batchErr := viaBatch(query, "batch", v)
				require.Equal(t, execErr != nil, batchErr != nil, "Exec: %v, batch: %v", execErr, batchErr)
				if execErr != nil {
					return
				}
				read := func(src string) (s sql.NullString) {
					require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST(v AS VARCHAR(40)) FROM "+table+" WHERE src = ?", src).Scan(&s))
					return
				}
				require.Equal(t, read("exec"), read("batch"))
			})
		}
	}
}
