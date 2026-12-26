/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2026 Hajime Nakagami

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
	"testing"

	"github.com/stretchr/testify/require"
)

// A failed prepare must not leave its statement on the server: a connection
// can hold 65000 handles, and past that the server refuses every statement.

// allocateHandle allocates a statement, frees it and returns its handle. The
// server hands out the lowest free number, so a leaked handle moves it up. The
// open transaction takes the number that an earlier one gave back.
func allocateHandle(t *testing.T, conn *sql.Conn) int32 {
	t.Helper()
	tx, err := conn.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback()) }()
	var handle int32
	require.NoError(t, conn.Raw(func(dc any) error {
		stmt, err := newFirebirdsqlStmt(dc.(*firebirdsqlConn), "SELECT 1 FROM RDB$DATABASE")
		if err != nil {
			return err
		}
		handle = stmt.stmtHandle
		return stmt.Close()
	}))
	return handle
}

func TestPrepareErrorFreesStatement(t *testing.T) {
	_, dsn, _ := createTestDatabaseWithDDL(t, "preperr_", `CREATE TABLE T (ID INTEGER)`)
	db := openTestDatabase(t, dsn)
	ctx := context.Background()

	const failures = 50
	const badQuery = "SELECT NO_SUCH_COLUMN FROM T"

	for _, tc := range []struct {
		name string
		fail func(conn *sql.Conn) error
	}{
		{"autocommit", func(conn *sql.Conn) error {
			_, err := conn.PrepareContext(ctx, badQuery)
			return err
		}},
		{"transaction", func(conn *sql.Conn) error {
			tx, err := conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback()) }()
			_, err = tx.PrepareContext(ctx, badQuery)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM T").Scan(&n))

			require.Error(t, tc.fail(conn))
			before := allocateHandle(t, conn)
			for i := 0; i < failures; i++ {
				requireGDSError(t, tc.fail(conn), ISCDsqlFieldErr)
			}
			require.Equal(t, before, allocateHandle(t, conn), "failed prepares left statements on the server")

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM T").Scan(&n))
		})
	}
}
