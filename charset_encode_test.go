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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEncodeCharset(t *testing.T) {
	cases := []struct {
		name, charset, in, want string
		wantOK, wantErr         bool
	}{
		{"representable", "WIN1251", "Привет", "\xcf\xf0\xe8\xe2\xe5\xf2", true, false},
		{"empty", "WIN1251", "", "", true, false},
		{"not in a single-byte charset", "WIN1251", "чай ☕", "", true, true},
		{"not in a multi-byte charset", "SJIS_0208", "☕", "", true, true},
		{"not UTF-8", "WIN1251", "\xcf\xf0", "", true, true},
		{"UTF8 has no converter", "UTF8", "☕", "", false, false},
		{"NONE has no converter", "NONE", "\xcf\xf0", "", false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok, err := encodeCharset(c.in, c.charset)
			if c.wantErr {
				require.ErrorContains(t, err, c.charset)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, c.wantOK, ok)
			require.Equal(t, c.want, got)
		})
	}
}

// Text the connection charset cannot represent must fail the statement. It used to reach
// the server as an empty string, and the INSERT succeeded. Nothing is sent, so the same
// connection keeps working.
func TestUnencodableTextFails(t *testing.T) {
	const good, bad = "чай", "чай ☕"
	ctx := context.Background()
	_, dsn, _ := createTestDatabaseWithDDL(t, "test_unencodable_",
		"CREATE TABLE t_enc (id INTEGER, s VARCHAR(100) CHARACTER SET WIN1251, b BLOB SUB_TYPE TEXT CHARACTER SET WIN1251)",
		"CREATE TABLE t_enc_arr (a VARCHAR(20) [1:2] CHARACTER SET WIN1251)")
	db := openTestDatabase(t, dsn+"?charset=WIN1251")
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	var protocol int
	require.NoError(t, conn.Raw(func(dc any) error {
		protocol = dc.(*firebirdsqlConn).ProtocolVersion()
		return nil
	}))

	exec := func(query string, args ...any) func() error {
		return func() error {
			_, err := conn.ExecContext(ctx, query, args...)
			return err
		}
	}
	raw := func(f func(fc *firebirdsqlConn) error) func() error {
		return func() error {
			return conn.Raw(func(dc any) error { return f(dc.(*firebirdsqlConn)) })
		}
	}
	const insert = "INSERT INTO t_enc (id, s) VALUES (?, ?)"
	cases := []struct {
		name string
		run  func() error
	}{
		{"varchar", exec(insert, 1, bad)},
		{"blob", exec("INSERT INTO t_enc (id, b) VALUES (?, ?)", 1, bad)},
		{"blob over 32 KB", exec("INSERT INTO t_enc (id, b) VALUES (?, ?)", 1, strings.Repeat(good, 20000)+"☕")},
		{"array", exec("INSERT INTO t_enc_arr (a) VALUES (?)", []string{good, bad})},
		{"literal", exec("INSERT INTO t_enc (id, s) VALUES (1, '" + bad + "')")},
		{"query parameter", func() error {
			var id int
			return conn.QueryRowContext(ctx, "SELECT id FROM t_enc WHERE s = ?", bad).Scan(&id)
		}},
		{"ExecImmediate", raw(func(fc *firebirdsqlConn) error {
			return fc.ExecImmediate(ctx, "INSERT INTO t_enc (id, s) VALUES (1, '"+bad+"')")
		})},
		{"batch", raw(func(fc *firebirdsqlConn) error {
			b, err := fc.PrepareBatch(ctx, insert, BatchOptions{})
			require.NoError(t, err)
			defer b.Close()
			return b.Add(int64(1), bad)
		})},
	}
	for _, c := range cases {
		if c.name == "batch" && protocol < PROTOCOL_VERSION16 {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			require.ErrorContains(t, c.run(), "cannot encode text in charset WIN1251")

			var one int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT 1 FROM rdb$database").Scan(&one))
			require.Equal(t, 1, one)
		})
	}

	var n int
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT (SELECT COUNT(*) FROM t_enc) + (SELECT COUNT(*) FROM t_enc_arr) FROM rdb$database").Scan(&n))
	require.Zero(t, n, "a refused value was stored")

	_, err = conn.ExecContext(ctx, insert, 1, good)
	require.NoError(t, err)
	var got sql.NullString
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT s FROM t_enc WHERE id = 1").Scan(&got))
	require.Equal(t, good, got.String)
}
