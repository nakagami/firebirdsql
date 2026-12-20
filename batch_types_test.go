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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// batchInsert runs one row through a PreparedBatch on conn.
func batchInsert(ctx context.Context, conn *sql.Conn, query string, args ...driver.Value) error {
	return conn.Raw(func(dc any) error {
		b, err := dc.(*firebirdsqlConn).PrepareBatch(ctx, query, BatchOptions{})
		if err != nil {
			return err
		}
		defer b.Close()
		if err := b.Add(args...); err != nil {
			return err
		}
		res, err := b.Exec(ctx)
		if err != nil {
			return err
		}
		if res.Affected != 1 {
			return fmt.Errorf("affected %d, want 1", res.Affected)
		}
		return nil
	})
}

// A value added to a batch must be stored as db.Exec stores it, or be refused when Exec
// refuses it. Every row also has a column after the tested one: a field of the wrong size
// shifts it.
func TestBatchStoresLikeExec(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_types_")
	requireBatchSupport(t, db)
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	at := time.Date(2024, 7, 1, 12, 30, 15, 123400000, time.UTC)
	const maxInt128 = "170141183460469231731687303715884105727"
	code := batchCode(7)

	cases := []struct {
		column string
		value  driver.Value
		fails  bool
	}{
		{"INT128", "1", false},
		{"INT128", int64(-42), false},
		{"INT128", float64(1 << 60), false},
		{"INT128", float32(1 << 60), false},
		{"INT128", 1e300, true},
		{"INT128", maxInt128, false},
		{"INT128", "-170141183460469231731687303715884105728", false},
		{"INT128", maxInt128 + "0", true},
		{"INT128", "abc", true},
		{"INT128", nil, false},
		{"NUMERIC(38,2)", "123456789012345678901234567890123456.78", false},
		{"NUMERIC(38,2)", "-0.05", false},
		{"NUMERIC(38,2)", int64(12), false},
		{"NUMERIC(38,2)", 12.5, false},
		{"NUMERIC(38,12)", float32(0.1), false},
		{"DECFLOAT(16)", "1234567890.123456", false},
		{"DECFLOAT(16)", "-1.5E+300", false},
		{"DECFLOAT(34)", "1.234567890123456789012345678901234", false},
		{"DECFLOAT(34)", int64(7), false},
		{"DECFLOAT(34)", nil, false},
		{"TIMESTAMP WITH TIME ZONE", at, false},
		{"TIMESTAMP WITH TIME ZONE", at.In(berlin), false},
		{"TIMESTAMP WITH TIME ZONE", at.In(time.FixedZone("+05:30", 5*3600+1800)), false},
		{"TIMESTAMP WITH TIME ZONE", nil, false},
		{"TIME WITH TIME ZONE", at, false},
		{"TIME WITH TIME ZONE", at.In(berlin), false},
		{"VARCHAR(2) CHARACTER SET UTF8", "😀😀", false},
		{"VARCHAR(2) CHARACTER SET UTF8", "😀😀😀", true},
		{"VARCHAR(2) CHARACTER SET UTF8", "abc", true},
		{"VARCHAR(2) CHARACTER SET UTF8", "ab" + strings.Repeat(" ", 20), false},
		{"CHAR(3) CHARACTER SET NONE", "ab", false},
		{"CHAR(3) CHARACTER SET NONE", "abcd", true},
		{"VARCHAR(3) CHARACTER SET NONE", "abcd", true},
		{"VARCHAR(3) CHARACTER SET NONE", "abc  ", false},
		{"CHAR(4) CHARACTER SET OCTETS", []byte{1, 2}, false},
		{"CHAR(4) CHARACTER SET OCTETS", []byte{1, 2, 3, 4, 5}, true},
		{"VARCHAR(2) CHARACTER SET OCTETS", []byte{1, 2, 3}, true},
		{"CHAR(4) CHARACTER SET OCTETS", net.IP{1, 2, 3, 4}, false},
		{"CHAR(4) CHARACTER SET OCTETS", [4]byte{1, 2, 3, 4}, false},
		{"VARCHAR(30)", 1500 * time.Millisecond, false},
		{"VARCHAR(30)", &code, false},
	}
	for i, c := range cases {
		name := fmt.Sprintf("%s/%v", c.column, c.value)
		if len(name) > 60 {
			name = fmt.Sprintf("%s...", name[:60])
		}
		t.Run(name, func(t *testing.T) {
			table := fmt.Sprintf("t_batch_%d", i)
			mustExec(t, ctx, conn, "CREATE TABLE "+table+" (src VARCHAR(5), v "+c.column+", tail INTEGER)")
			query := "INSERT INTO " + table + " (src, v, tail) VALUES (?, ?, ?)"

			_, execErr := conn.ExecContext(ctx, query, "exec", c.value, 77)
			batchErr := batchInsert(ctx, conn, query, "batch", c.value, int64(77))
			if c.fails {
				require.Error(t, execErr, "Exec")
				require.Error(t, batchErr, "batch")
				return
			}
			require.NoError(t, execErr, "Exec")
			require.NoError(t, batchErr, "batch")

			read := func(src string) (text sql.NullString, octets sql.NullInt64, tail int) {
				require.NoError(t, conn.QueryRowContext(ctx,
					"SELECT CAST(v AS VARCHAR(100) CHARACTER SET OCTETS), OCTET_LENGTH(v), tail FROM "+table+" WHERE src = ?", src).
					Scan(&text, &octets, &tail))
				return
			}
			execText, execOctets, _ := read("exec")
			batchText, batchOctets, tail := read("batch")
			require.Equal(t, execText, batchText)
			require.Equal(t, execOctets, batchOctets)
			require.Equal(t, 77, tail)
		})
	}
}

// Several rows of one batch, with values of different Go types and NULL in one column.
func TestBatchMixedRows(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_mixed_")
	requireBatchSupport(t, db)
	db.SetMaxOpenConns(1)
	mustExec(t, ctx, db, "CREATE TABLE t_mixed (id INTEGER, i INT128, d DECFLOAT(34), n NUMERIC(38,3))")
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	require.NoError(t, conn.Raw(func(dc any) error {
		b, err := dc.(*firebirdsqlConn).PrepareBatch(ctx, "INSERT INTO t_mixed VALUES (?, ?, ?, ?)", BatchOptions{})
		if err != nil {
			return err
		}
		defer b.Close()
		for _, row := range [][]driver.Value{
			{int64(1), int64(5), "0.1", 1.5},
			{int64(2), nil, nil, nil},
			{int64(3), "-6", 0.25, "2.125"},
			{int64(4), big.NewInt(7), int64(3), int64(4)},
		} {
			if err := b.Add(row...); err != nil {
				return err
			}
		}
		_, err = b.Exec(ctx)
		return err
	}))

	rows, err := conn.QueryContext(ctx, "SELECT i, d, n FROM t_mixed ORDER BY id")
	require.NoError(t, err)
	defer rows.Close()
	var got []string
	for rows.Next() {
		var i, d, n sql.NullString
		require.NoError(t, rows.Scan(&i, &d, &n))
		got = append(got, i.String+"|"+d.String+"|"+n.String)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"5|0.1|1.500", "||", "-6|0.25|2.125", "7|3|4.000"}, got)
}

// batchCode has a String method on the pointer: Exec stores the number.
type batchCode int

func (*batchCode) String() string { return "code" }

// Bytes go as they are, also when the connection charset would convert the same text.
func TestBatchBytesAsIs(t *testing.T) {
	ctx := context.Background()
	_, dsn, _ := createTestDatabaseWithDDL(t, "test_batch_bytes_",
		"CREATE TABLE t_bytes (src VARCHAR(5), b VARCHAR(4) CHARACTER SET OCTETS, s VARCHAR(4) CHARACTER SET WIN1252)")
	db := openTestDatabase(t, dsn+"?charset=WIN1252")
	requireBatchSupport(t, db)
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	raw := []byte{0xc3, 0xa9} // "é" in UTF-8, 0xe9 in WIN1252
	const query = "INSERT INTO t_bytes (src, b, s) VALUES (?, ?, ?)"
	_, err = conn.ExecContext(ctx, query, "exec", raw, "é")
	require.NoError(t, err)
	require.NoError(t, batchInsert(ctx, conn, query, "batch", raw, "é"))

	for _, src := range []string{"exec", "batch"} {
		var b []byte
		var s string
		require.NoError(t, conn.QueryRowContext(ctx, "SELECT b, s FROM t_bytes WHERE src = ?", src).Scan(&b, &s))
		require.Equal(t, raw, b, src)
		require.Equal(t, "é", s, src)
	}
}

// Text longer than the column is refused by Add, and the batch keeps its other rows.
func TestBatchAddRefusesLongText(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_long_",
		"CREATE TABLE t_long (id INTEGER, s VARCHAR(3) CHARACTER SET NONE)")
	requireBatchSupport(t, db)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	require.NoError(t, conn.Raw(func(dc any) error {
		b, err := dc.(*firebirdsqlConn).PrepareBatch(ctx, "INSERT INTO t_long VALUES (?, ?)", BatchOptions{})
		if err != nil {
			return err
		}
		defer b.Close()
		if err := b.Add(int64(1), "abc"); err != nil {
			return err
		}
		pending := b.PendingBytes()
		err = b.Add(int64(2), "abcd")
		if err == nil || !strings.Contains(err.Error(), "parameter 2: text of 4 bytes is too long") {
			return fmt.Errorf("Add: %v", err)
		}
		if b.PendingBytes() != pending {
			return fmt.Errorf("pending bytes %d, want %d", b.PendingBytes(), pending)
		}
		_, err = b.Exec(ctx)
		return err
	}))
	var n int
	var s string
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*), MAX(s) FROM t_long").Scan(&n, &s))
	require.Equal(t, 1, n)
	require.Equal(t, "abc", s)
}

func TestBatchArgSelfPointer(t *testing.T) {
	var a any
	a = &a
	p := &wireProtocol{}
	_, err := p.encodeBatchRow([]xSQLVAR{{sqltype: SQL_TYPE_VARYING, sqllen: 10}}, []driver.Value{a})
	require.ErrorContains(t, err, "parameter 1: cannot resolve")
}

// batchValuer has both methods: Exec stores the result of Value.
type batchValuer struct{}

func (batchValuer) Value() (driver.Value, error) { return "value", nil }
func (batchValuer) String() string               { return "string" }

// batchValuerOf returns v, which may be a type that Exec converts further.
type batchValuerOf struct{ v any }

func (b batchValuerOf) Value() (driver.Value, error) { return b.v, nil }

type batchStringer struct{}

func (batchStringer) String() string { return "string" }

type (
	batchUint16 uint16
	batchByte   uint8
)

type batchFailingValuer struct{}

func (batchFailingValuer) Value() (driver.Value, error) { return nil, errBatchValuer }

var errBatchValuer = errors.New("no value")

func TestBatchValuerError(t *testing.T) {
	p := &wireProtocol{}
	_, err := p.encodeBatchRow([]xSQLVAR{{sqltype: SQL_TYPE_VARYING, sqllen: 10}}, []driver.Value{batchFailingValuer{}})
	require.ErrorIs(t, err, errBatchValuer)
	require.ErrorContains(t, err, "parameter 1")
}

// A time.Time in a text column must be text the server can cast back to the same instant. The
// batch used to store time.Time.String, with the monotonic clock of time.Now.
func TestBatchTimeAsText(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_time_text_")
	requireBatchSupport(t, db)
	db.SetMaxOpenConns(1)
	mustExec(t, ctx, db, "CREATE TABLE t_time_text (s VARCHAR(80))")
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	at := time.Date(2024, 7, 1, 12, 30, 15, 123400000, time.UTC)
	now := time.Now()
	cases := []struct {
		name string
		in   time.Time
		want string // "" is not checked
	}{
		{"UTC", at, "2024-07-01 12:30:15.1234 UTC"},
		{"region", at.In(berlin), "2024-07-01 14:30:15.1234 +02:00"},
		{"offset", at.In(time.FixedZone("", -(3*3600 + 1800))), "2024-07-01 09:00:15.1234 -03:30"},
		{"abbreviation with another offset", at.In(time.FixedZone("EST", 0)), "2024-07-01 12:30:15.1234 +00:00"},
		{"offset with seconds", at.In(time.FixedZone("LMT", 3208)), "2024-07-01 12:30:15.1234 UTC"},
		{"offset out of range", at.In(time.FixedZone("", 15*3600)), "2024-07-01 12:30:15.1234 UTC"},
		{"time.Now", now, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mustExec(t, ctx, conn, "DELETE FROM t_time_text")
			require.NoError(t, batchInsert(ctx, conn, "INSERT INTO t_time_text VALUES (?)", c.in))
			var text string
			var back time.Time
			require.NoError(t, conn.QueryRowContext(ctx,
				"SELECT s, CAST(s AS TIMESTAMP WITH TIME ZONE) FROM t_time_text").Scan(&text, &back))
			if c.want != "" {
				require.Equal(t, c.want, text)
			}
			require.WithinDuration(t, c.in, back, 100*time.Microsecond)
		})
	}

	t.Run("time of day", func(t *testing.T) {
		mustExec(t, ctx, conn, "DELETE FROM t_time_text")
		clock, err := time.Parse("15:04:05", "12:30:15")
		require.NoError(t, err)
		require.NoError(t, batchInsert(ctx, conn, "INSERT INTO t_time_text VALUES (?)", clock))
		var text, back string
		require.NoError(t, conn.QueryRowContext(ctx,
			"SELECT s, CAST(CAST(CAST(s AS TIME WITH TIME ZONE) AT TIME ZONE 'UTC' AS TIME) AS VARCHAR(20)) FROM t_time_text").Scan(&text, &back))
		require.Equal(t, "12:30:15.0000 UTC", text)
		require.Equal(t, "12:30:15.0000", back)
	})
}

// A pointer is stored as the value it points to, and a value without a text form is refused.
// The batch used to store the address or the Go representation.
func TestBatchPointersAndUnsupportedTypes(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_ptr_")
	requireBatchSupport(t, db)
	db.SetMaxOpenConns(1)
	mustExec(t, ctx, db, "CREATE TABLE t_ptr (s VARCHAR(80), i INTEGER, ts TIMESTAMP, n INT128, d DECFLOAT(34), f DOUBLE PRECISION)")
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	text, number, at := "hi", int64(42), time.Date(2024, 7, 1, 12, 30, 15, 0, time.UTC)
	textPtr := &text
	unsigned := uint32(42)
	var nilText *string
	var nilBig *big.Int
	float, _, err := big.ParseFloat("1.23456789012345678901234567890123", 10, 128, big.ToNearestEven)
	require.NoError(t, err)
	cases := []struct {
		name, column string
		value        driver.Value
		want         string // "" is NULL
		fails        bool
	}{
		{"*string", "s", &text, "hi", false},
		{"**string", "s", &textPtr, "hi", false},
		{"nil *string", "s", nilText, "", false},
		{"*int64", "i", &number, "42", false},
		{"*time.Time", "ts", &at, "2024-07-01 12:30:15.0000", false},
		{"*big.Int", "n", big.NewInt(7), "7", false},
		{"nil *big.Int", "n", nilBig, "", false},
		{"*int64 as text", "n", &number, "42", false},
		{"named bytes", "s", json.RawMessage("{}"), "{}", false},
		{"bool", "s", true, "TRUE", false},
		{"*bool", "s", new(bool), "FALSE", false},
		{"NullString", "s", sql.NullString{String: "hi", Valid: true}, "hi", false},
		{"*NullString", "s", &sql.NullString{String: "hi", Valid: true}, "hi", false},
		{"NULL NullString", "s", sql.NullString{}, "", false},
		{"nil *NullString", "s", (*sql.NullString)(nil), "", false},
		{"NullInt64", "i", sql.NullInt64{Int64: 42, Valid: true}, "42", false},
		{"NullInt64 into INT128", "n", sql.NullInt64{Int64: 42, Valid: true}, "42", false},
		{"NullTime", "ts", sql.NullTime{Time: at, Valid: true}, "2024-07-01 12:30:15.0000", false},
		{"NullBool as text", "s", sql.NullBool{Bool: true, Valid: true}, "TRUE", false},
		{"Valuer before Stringer", "s", batchValuer{}, "value", false},
		{"Valuer with net.IP", "s", batchValuerOf{net.IP("ABCD")}, "ABCD", false},
		{"Valuer with nil *big.Int", "s", batchValuerOf{nilBig}, "", false},
		{"Valuer with nil Stringer", "s", batchValuerOf{(*batchStringer)(nil)}, "", false},
		{"Valuer with named integer", "i", batchValuerOf{batchUint16(42)}, "42", false},
		{"Valuer with uint32 into DOUBLE", "f", batchValuerOf{uint32(42)}, "42.00000000000000", false},
		{"*uint32 into DOUBLE", "f", &unsigned, "42.00000000000000", false},
		{"uint64 over int64 into INT128", "n", uint64(math.MaxUint64), "18446744073709551615", false},
		{"[]namedByte", "s", []batchByte("ABCD"), "ABCD", false},
		{"[4]namedByte", "s", [4]batchByte{'A', 'B', 'C', 'D'}, "ABCD", false},
		{"integral *big.Float into INT128", "n", big.NewFloat(1 << 60), "1152921504606846976", false},
		{"*big.Float", "d", float, "1.23456789012345678901234567890123", false},
		{"[]int", "s", []int{1, 2}, "", true},
		{"map", "s", map[string]int{"a": 1}, "", true},
		{"struct", "s", struct{ A int }{1}, "", true},
		{"*struct", "s", &struct{ A int }{1}, "", true},
		{"[]int into INT128", "n", []int{1, 2}, "", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mustExec(t, ctx, conn, "DELETE FROM t_ptr")
			err := batchInsert(ctx, conn, "INSERT INTO t_ptr ("+c.column+") VALUES (?)", c.value)
			if c.fails {
				require.ErrorContains(t, err, "parameter 1: cannot convert")
				return
			}
			require.NoError(t, err)
			var got sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST("+c.column+" AS VARCHAR(80)) FROM t_ptr").Scan(&got))
			require.Equal(t, sql.NullString{String: c.want, Valid: c.want != ""}, got)
		})
	}
}

// "? IS NULL" describes a parameter of type SQL_NULL: only its NULL flag is sent.
func TestBatchIsNullParameter(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_is_null_", "CREATE TABLE t_is_null (v INTEGER)")
	requireBatchSupport(t, db)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	mustExec(t, ctx, conn, "INSERT INTO t_is_null VALUES (0)")

	require.NoError(t, conn.Raw(func(dc any) error {
		b, err := dc.(*firebirdsqlConn).PrepareBatch(ctx, "UPDATE t_is_null SET v = v + 1 WHERE ? IS NULL", BatchOptions{})
		if err != nil {
			return err
		}
		defer b.Close()
		for _, arg := range []driver.Value{"x", int64(1), nil} {
			if err := b.Add(arg); err != nil {
				return err
			}
		}
		_, err = b.Exec(ctx)
		return err
	}))
	var v int
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT v FROM t_is_null").Scan(&v))
	require.Equal(t, 1, v, "only the NULL row updates")
}

// A failed batch in autocommit mode stores none of its rows, and the batch can be used again.
func TestBatchErrorRollsBackAutocommit(t *testing.T) {
	ctx := context.Background()
	db, _, _ := createTestDatabaseWithDDL(t, "test_batch_rollback_")
	requireBatchSupport(t, db)
	mustExec(t, ctx, db, "CREATE TABLE t_rollback (id INTEGER NOT NULL PRIMARY KEY, n INT128)")

	for _, c := range []struct {
		name string
		bad  []driver.Value
		opts BatchOptions
	}{
		{"value the server cannot convert", []driver.Value{int64(2), "not_an_int128"}, BatchOptions{}},
		{"value the server cannot convert, ContinueOnError", []driver.Value{int64(2), "not_an_int128"},
			BatchOptions{ContinueOnError: true}},
		{"row error", []driver.Value{int64(1), "2"}, BatchOptions{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			mustExec(t, ctx, db, "DELETE FROM t_rollback")
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()

			var batchErr error
			require.NoError(t, conn.Raw(func(dc any) error {
				b, err := dc.(*firebirdsqlConn).PrepareBatch(ctx, "INSERT INTO t_rollback VALUES (?, ?)", c.opts)
				if err != nil {
					return err
				}
				defer b.Close()
				for _, row := range [][]driver.Value{{int64(1), "1"}, c.bad, {int64(3), "3"}} {
					if err := b.Add(row...); err != nil {
						return err
					}
				}
				_, batchErr = b.Exec(ctx)

				if err := b.Add(int64(4), "4"); err != nil {
					return err
				}
				if _, err := b.Exec(ctx); err != nil {
					return fmt.Errorf("second Exec: %w", err)
				}
				return nil
			}))
			require.Error(t, batchErr)

			var n, id int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*), MIN(id) FROM t_rollback").Scan(&n, &id))
			require.Equal(t, 1, n)
			require.Equal(t, 4, id)
		})
	}
}
