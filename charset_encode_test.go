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
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEncodeCharset(t *testing.T) {
	cases := []struct {
		name, charset, in, want string
		wantErr                 error
		wantErrText             string
	}{
		{name: "representable", charset: "WIN1251", in: "Привет", want: "\xcf\xf0\xe8\xe2\xe5\xf2"},
		{name: "empty", charset: "WIN1251", in: "", want: ""},
		{name: "not in a single-byte charset", charset: "WIN1251", in: "чай ☕", wantErrText: "cannot encode text in charset WIN1251"},
		{name: "not in a multi-byte charset", charset: "SJIS_0208", in: "☕", wantErrText: "cannot encode text in charset SJIS_0208"},
		{name: "not UTF-8", charset: "WIN1251", in: "\xcf\xf0", wantErrText: "cannot encode text in charset WIN1251"},
		{name: "UTF8 has no converter", charset: "UTF8", in: "☕", wantErr: errUnsupportedCharset},
		{name: "NONE has no converter", charset: "NONE", in: "\xcf\xf0", wantErr: errUnsupportedCharset},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := encodeCharset(c.in, c.charset)
			switch {
			case c.wantErr != nil:
				require.ErrorIs(t, err, c.wantErr)
				require.Nil(t, got)
			case c.wantErrText != "":
				require.ErrorContains(t, err, c.wantErrText)
				require.NotErrorIs(t, err, errUnsupportedCharset)
				require.Nil(t, got)
			default:
				require.NoError(t, err)
				require.Equal(t, []byte(c.want), got)
			}
		})
	}
}

func TestEncodeStringWithoutConverter(t *testing.T) {
	for _, charset := range []string{"UTF8", "NONE", "OCTETS"} {
		p := &wireProtocol{charset: charset}
		got, err := p.encodeString("\xcf\xf0 ☕")
		require.NoError(t, err, charset)
		require.Equal(t, []byte("\xcf\xf0 ☕"), got, charset)
	}
}

// []byte is sent as is everywhere, as in paramsToBlr: raw bytes that are not
// UTF-8 must not be refused, and UTF-8 bytes must not be converted.
func TestTextBytesSentAsIs(t *testing.T) {
	for _, c := range []struct {
		charset string
		raw     []byte
	}{
		{"WIN1251", []byte{0xcf, 0xf0, 0xff, 0x00}}, // not UTF-8
		{"WIN1252", []byte{0xc3, 0xa9}},             // UTF-8 "é", would become 0xe9
	} {
		p := &wireProtocol{charset: c.charset}

		for _, sqltype := range []int{SQL_TYPE_TEXT, SQL_TYPE_VARYING} {
			got, err := p.encodeBatchField(xSQLVAR{sqltype: sqltype, sqllen: 16}, c.raw)
			require.NoError(t, err, "batch %s", c.charset)
			require.Equal(t, c.raw, got, "batch %s", c.charset)
		}

		got, err := p.encodeArrayElement(&ArrayMeta{TypeID: SQL_TYPE_VARYING, Length: 16}, c.raw)
		require.NoError(t, err, "array %s", c.charset)
		require.Equal(t, c.raw, got[4:4+len(c.raw)], "array %s", c.charset)

		got, err = p.encodeArrayElement(&ArrayMeta{TypeID: SQL_TYPE_TEXT, Length: 16}, c.raw)
		require.NoError(t, err, "array %s", c.charset)
		require.Equal(t, c.raw, got[:len(c.raw)], "array %s", c.charset)
	}
}

// Text the connection charset cannot represent must fail the statement. It used to reach
// the server as an empty string, and the INSERT succeeded. The text never reaches the
// server, nothing is stored, and the same connection keeps working.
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

	// statements of this attachment still allocated on the server; each count
	// runs in its own transaction, so it sees a fresh monitoring snapshot
	openStatements := func(t *testing.T) int {
		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		var n int
		require.NoError(t, tx.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM MON$STATEMENTS WHERE MON$ATTACHMENT_ID = CURRENT_CONNECTION").Scan(&n))
		return n
	}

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
		name    string
		run     func() error
		wantErr string
	}{
		{"varchar", exec(insert, 1, bad), "parameter 2: cannot encode"},
		{"blob", exec("INSERT INTO t_enc (id, b) VALUES (?, ?)", 1, bad), "parameter 2: cannot encode"},
		{"blob over 32 KB", exec("INSERT INTO t_enc (id, b) VALUES (?, ?)", 1, strings.Repeat(good, 20000)+"☕"), "parameter 2: cannot encode"},
		{"array", exec("INSERT INTO t_enc_arr (a) VALUES (?)", []string{good, bad}), "array parameter 1: element 1: cannot encode"},
		{"literal", exec("INSERT INTO t_enc (id, s) VALUES (1, '" + bad + "')"), "prepare SQL: cannot encode"},
		{"query parameter", func() error {
			var id int
			return conn.QueryRowContext(ctx, "SELECT id FROM t_enc WHERE s = ?", bad).Scan(&id)
		}, "parameter 1: cannot encode"},
		{"ExecImmediate", raw(func(fc *firebirdsqlConn) error {
			return fc.ExecImmediate(ctx, "INSERT INTO t_enc (id, s) VALUES (1, '"+bad+"')")
		}), "execute immediate SQL: cannot encode"},
		{"batch", raw(func(fc *firebirdsqlConn) error {
			b, err := fc.PrepareBatch(ctx, insert, BatchOptions{})
			if err != nil {
				return err
			}
			defer b.Close()
			return b.Add(int64(1), bad)
		}), "parameter 2: cannot encode"},
	}
	before := openStatements(t)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.name == "batch" && protocol < PROTOCOL_VERSION16 {
				t.Skipf("batch needs protocol 16+, got %d", protocol)
			}
			err := c.run()
			require.ErrorContains(t, err, c.wantErr)
			require.ErrorContains(t, err, "cannot encode text in charset WIN1251")

			var one int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT 1 FROM rdb$database").Scan(&one))
			require.Equal(t, 1, one)
			require.Equal(t, before, openStatements(t), "a refused statement was left on the server")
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

// The database path goes to the server as UTF-8 (isc_dpb_utf8_filename), whatever
// the connection charset: both a path WIN1251 can hold and one it can't.
func TestNonASCIIDatabasePath(t *testing.T) {
	for _, prefix := range []string{"test_база_", "test_café_"} {
		t.Run(prefix, func(t *testing.T) {
			randBytes := make([]byte, 8)
			rand.Read(randBytes)
			file := filepath.Join(os.TempDir(), prefix+hex.EncodeToString(randBytes)+".fdb")
			dsn := GetTestDSNFromDatabase(file) + "?charset=WIN1251"

			created, err := sql.Open("firebirdsql_createdb", dsn)
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.Remove(file) })
			t.Cleanup(func() { _ = created.Close() }) // runs before the remove
			_, err = created.Exec("SELECT 1 FROM rdb$database")
			require.NoError(t, err)
			require.NoError(t, created.Close())

			_, err = os.Stat(file)
			require.NoError(t, err, "the database was created under another name")

			openTestDatabase(t, dsn) // attach under WIN1251 too

			// "é" is not in WIN1251, so read the name back over UTF8
			db := openTestDatabase(t, GetTestDSNFromDatabase(file)+"?charset=UTF8")
			var name string
			require.NoError(t, db.QueryRow("SELECT MON$DATABASE_NAME FROM MON$DATABASE").Scan(&name))
			require.True(t, strings.HasSuffix(strings.TrimSpace(name), filepath.Base(file)), "attached to %q", name)
		})
	}
}
