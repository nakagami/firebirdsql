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
	"database/sql/driver"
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

// The array metadata of a non-ASCII table name can't be looked up over WIN1252. That
// error comes from the client, not the server, and must free the statement as well:
// left open, it would also block DDL on the table.
func TestArrayMetadataErrorFreesStatement(t *testing.T) {
	_, dsn, _ := createTestDatabaseWithDDL(t, "arrmeta_", `CREATE TABLE "Ärger" (A INTEGER [1:3])`)
	db := openTestDatabase(t, dsn+"?charset=WIN1252")
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	fail := func() {
		_, err := conn.PrepareContext(ctx, `SELECT * FROM "Ärger"`)
		require.ErrorContains(t, err, "array metadata lookup failed")
	}
	fail()
	before := allocateHandle(t, conn)
	for i := 0; i < 10; i++ {
		fail()
	}
	require.Equal(t, before, allocateHandle(t, conn), "failed prepares left statements on the server")
}

// A connection that ran out of handles fails every later prepare, so the pool
// must drop it. The failed write is not retried on the new connection.
func TestHandleExhaustionRetiresConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates 65000 statements")
	}
	_, dsn, _ := createTestDatabaseWithDDL(t, "exhaust_",
		`CREATE TABLE T (ID INTEGER)`, `INSERT INTO T VALUES (0)`)
	db := openTestDatabase(t, dsn)
	db.SetMaxOpenConns(1)
	ctx := context.Background()

	attachment := func() (id int64) {
		require.NoError(t, db.QueryRow("SELECT CURRENT_CONNECTION FROM RDB$DATABASE").Scan(&id))
		return id
	}
	const update = "UPDATE T SET ID = ID + 1"

	exhausted := attachment()
	_, err := db.Exec("SELECT NO_SUCH_COLUMN FROM T")
	requireGDSError(t, err, ISCDsqlFieldErr)
	require.Equal(t, exhausted, attachment(), "an ordinary prepare error dropped the connection")

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	require.NoError(t, conn.Raw(func(dc any) error {
		wp := dc.(*firebirdsqlConn).wp
		for i := 1; i <= 64990; i++ {
			if err := wp.opAllocateStatement(); err != nil {
				return err
			}
			// a lazy server holds the response back until the next request
			wp.lazyResponseCount++
			if i%500 == 0 {
				if err := dc.(driver.Pinger).Ping(ctx); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	require.NoError(t, conn.Close())
	require.Equal(t, exhausted, attachment())

	tx, err := db.Begin()
	require.NoError(t, err)
	for i := 0; i < 20 && err == nil; i++ {
		_, err = tx.Prepare(update)
	}
	requireGDSError(t, err, ISCTooManyHandles)
	require.NotErrorIs(t, err, driver.ErrBadConn)
	require.NoError(t, tx.Rollback())

	tx, err = db.Begin()
	require.NoError(t, err)
	_, err = tx.Exec(update)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	var id int
	require.NoError(t, db.QueryRow("SELECT ID FROM T").Scan(&id))
	require.Equal(t, 1, id)
	require.NotEqual(t, exhausted, attachment())
}
