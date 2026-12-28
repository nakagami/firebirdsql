/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2019 Hajime Nakagami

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
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"time"
)

type firebirdsqlStmt struct {
	fc           *firebirdsqlConn
	queryString  string
	stmtHandle   int32
	resultXsqlda []xSQLVAR
	inputXsqlda  []xSQLVAR
	blr          []byte
	stmtType     int32
	activeBatch  *PreparedBatch
}

func (stmt *firebirdsqlStmt) freeStatement(mode int32) error {
	if mode == DSQL_drop && stmt.activeBatch != nil {
		stmt.activeBatch.releaseBeforeFree()
		stmt.activeBatch = nil
	}
	// Nothing is written to a desynced wire: the statement goes with the connection.
	if err := stmt.fc.checkWire(); err != nil {
		return err
	}
	lazy := (stmt.fc.wp.acceptType & ptype_MASK) == ptype_lazy_send
	if lazy && mode == DSQL_close {
		// a cursor close rides with the next request (fbclient, Jaybird);
		// a drop is sent now, so the statement's metadata locks go at once
		stmt.fc.wp.deferFreeStatement(stmt.stmtHandle, mode)
		if stmt.fc.tx.isAutocommit && !stmt.fc.tx.needBegin {
			stmt.fc.tx.commitRetaining(nil) // teardown: fixed bound
		}
		return nil
	}
	err := stmt.fc.wp.opFreeStatement(stmt.stmtHandle, mode)
	if err != nil {
		return err
	}
	if lazy {
		stmt.fc.wp.lazyResponseCount++
	} else {
		// Teardown read: bound it so a silent wire can't hang rows.Close()/stmt.Close()
		// (reached automatically by database/sql's awaitDone on a mid-fetch ctx deadline).
		_, _, _, err = stmt.fc.wp.opResponseTimeout(abandonReadTimeout)
	}
	// Nothing to commit after a rollback, and the read above may have desynced the wire.
	if stmt.fc.tx.isAutocommit && !stmt.fc.tx.needBegin && stmt.fc.checkWire() == nil {
		stmt.fc.tx.commitRetaining(nil) // teardown: fixed bound
	}
	return err
}

func (stmt *firebirdsqlStmt) Close() error {
	if stmt.stmtHandle == -1 {
		return nil
	}
	defer func() { stmt.stmtHandle = -1 }()
	return stmt.freeStatement(DSQL_drop)
}

// dropUnexecuted frees a statement whose prepare failed: the caller never sees it,
// and the server refuses new statements once a connection holds 65000 handles.
// Unlike Close it doesn't commit, because the statement never ran.
func (stmt *firebirdsqlStmt) dropUnexecuted() {
	wp := stmt.fc.wp
	if stmt.stmtHandle == -1 || stmt.fc.checkWire() != nil {
		return
	}
	if err := wp.opFreeStatement(stmt.stmtHandle, DSQL_drop); err != nil {
		return
	}
	stmt.stmtHandle = -1
	if wp.acceptType&ptype_MASK == ptype_lazy_send {
		wp.lazyResponseCount++
		return
	}
	// Teardown read: bounded, as in freeStatement.
	if _, _, _, err := wp.opResponseTimeout(abandonReadTimeout); err != nil && !isServerError(err) {
		wp.desynced.Store(true)
	}
}

func (stmt *firebirdsqlStmt) closeCursor() error {
	if stmt.stmtHandle == -1 {
		return nil
	}
	if err := stmt.fc.checkWire(); err != nil {
		return err
	}
	if stmt.stmtType != isc_info_sql_stmt_select &&
		stmt.stmtType != isc_info_sql_stmt_select_for_upd {
		// No cursor to close, but the statement has run (INSERT ... RETURNING,
		// EXECUTE PROCEDURE): in autocommit mode its work still has to be
		// committed here, as freeStatement does for the other paths.
		if stmt.fc.tx.isAutocommit && !stmt.fc.tx.needBegin {
			return stmt.fc.tx.commitRetaining(nil) // teardown: fixed bound
		}
		return nil
	}
	return stmt.freeStatement(DSQL_close)
}

func (stmt *firebirdsqlStmt) NumInput() int {
	return -1
}

// withCancelWatcher runs fn — a blocking wire *read* (opResponse, opSqlResponse,
// or opFetchResponse) — while a watcher goroutine waits on ctx and fires op_cancel
// if ctx is canceled first. The watcher is always joined before this returns, so no
// op_cancel can still be in flight when the caller resumes writing the wire on the
// main goroutine; that join is what keeps the unsynchronized send buffer
// (wireProtocol.buf, the bufio.Writer, the write cipher) race-free.
//
// fn MUST be a read: op_cancel writes p.buf, which is only safe to overlap a read
// (opResponse reads into a fresh buffer via recvPackets; wireChannel keeps read and
// write state separate). Never wrap a wire write (e.g. opFetch) with this helper.
//
// The join can't hang: callers set SetDeadline(ctx.Deadline()+3s) before calling,
// bounding the watcher's op_cancel write (and op_cancel is an 8-byte packet onto an
// already-flushed buffer, so it returns promptly even without a deadline).
func (stmt *firebirdsqlStmt) withCancelWatcher(ctx context.Context, fn func() error) error {
	if ctx.Done() == nil {
		// Context can never be canceled; skip the watcher goroutine entirely.
		return fn()
	}
	stop := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			stmt.fc.wp.opCancel(fb_cancel_raise)
			stmt.hardDropAfterGrace(stop)
		case <-stop:
		}
		close(watcherDone)
	}()
	err := fn()
	close(stop)
	<-watcherDone // join: the watcher (and any in-flight op_cancel) has finished past here
	return err
}

// hardDropAfterGrace is the cancel_hard_drop extension of the watcher: when
// the context is canceled, op_cancel raise has been sent but the wrapped read
// still has not returned after cancelHardDropGrace, close the socket. The
// parked read fails with a network error, database/sql flags the pooled
// connection bad, and the application rebuilds — instead of waiting for a
// server-side wait (a lock wait inside a running SP) that FB will not
// interrupt via op_cancel. When fn returns first, the stop channel fires and
// the socket is never touched; the drop can also land in the window where fn
// is completing — harmless, the connection is discarded either way once its
// context timed out. No-op unless the DSN opted in.
func (stmt *firebirdsqlStmt) hardDropAfterGrace(stop <-chan struct{}) {
	wp := stmt.fc.wp
	if !wp.cancelHardDrop {
		return
	}
	timer := time.NewTimer(wp.cancelHardDropGrace)
	defer timer.Stop()
	select {
	case <-stop:
	case <-timer.C:
		_ = wp.closeConn()
	}
}

// enforceDeadlineMargin is the slack added to ctx.Deadline() when setting the
// fallback OS socket deadline (see enforceDeadline). It is a var rather than a
// const only so unit tests can shorten it.
var enforceDeadlineMargin = 3 * time.Second

func contextErrOrDeadlineExceeded(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dl, ok := ctx.Deadline(); ok && !time.Now().Before(dl) {
		return context.DeadlineExceeded
	}
	return nil
}

// enforceDeadline mirrors ctx's deadline onto the connection at the OS socket level
// (ctx.Deadline()+3s) and returns a closure that clears it. It is the fallback that
// enforces the context deadline when Go's sysmon timer is starved by a CPU-bound query
// and the withCancelWatcher goroutine can't run. The +3s margin lets the watcher's
// op_cancel win the race when scheduling is healthy. No-op when ctx has no deadline.
// Use as:  defer stmt.enforceDeadline(ctx)()
func (stmt *firebirdsqlStmt) enforceDeadline(ctx context.Context) func() {
	dl, ok := ctx.Deadline()
	if !ok {
		return func() {}
	}
	stmt.fc.wp.conn.SetDeadline(dl.Add(enforceDeadlineMargin))
	return func() { stmt.fc.wp.conn.SetDeadline(time.Time{}) }
}

// cancelAndDrain is called when the OS-level connection deadline fires before
// the server responded (a fallback for Go timer starvation on loaded machines).
// It resets the connection deadline, sends op_cancel so the server cleans up,
// reads the resulting error response, and returns it.
// On a compressed connection, os.ErrDeadlineExceeded latches in compress/zlib,
// so opResponseTimeout fails immediately and evicts the connection.
func (stmt *firebirdsqlStmt) cancelAndDrain() error {
	stmt.fc.wp.conn.SetDeadline(time.Time{}) // re-enable I/O before the op_cancel write
	stmt.fc.wp.opCancel(fb_cancel_raise)
	_, _, _, err := stmt.fc.wp.opResponseTimeout(abandonReadTimeout)
	return err
}

// finishReadDisposition handles post-read cancellation/deadline cleanup for a
// blocking wire read after op_execute / op_execute2.
//
// If the OS deadline fired it drains the cancel ack. If the context ended, the
// context error is preserved in the returned error without wrapping
// driver.ErrBadConn (so database/sql never retries an already-executed
// statement). The wire is marked desynced only when the exchange was left out
// of sync (non-*FbError failure, or a completed statement abandoned before
// autocommit commitRetaining); a clean server *FbError (e.g. ISCCancelled)
// leaves the wire in step so an explicit transaction can continue and commit.
func (stmt *firebirdsqlStmt) finishReadDisposition(ctx context.Context, err error) error {
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			// OS deadline fired (sysmon was starved or server ignored op_cancel).
			// Send op_cancel and read the acknowledgement.
			err = stmt.cancelAndDrain()
			if err == nil {
				// Drain saw a normal op_response after the OS deadline fired (e.g.
				// a statement that finished before cancel arrived): never turn an
				// interrupted read into a silent (nil, nil) return.
				err = os.ErrDeadlineExceeded
			}
		}
		return stmt.fc.wp.settleWireRead(ctx, err)
	}
	if cerr := contextErrOrDeadlineExceeded(ctx); cerr != nil {
		if stmt.fc.tx != nil && stmt.fc.tx.isAutocommit {
			// Skipping commitRetaining would leave uncommitted work on a pooled
			// connection; evict it so the server rolls back on disconnect.
			stmt.fc.wp.desynced.Store(true)
		} else if stmt.stmtType == isc_info_sql_stmt_select ||
			stmt.stmtType == isc_info_sql_stmt_select_for_upd {
			// Clear any armed enforceDeadline before closing the cursor so a
			// reused prepared statement can be executed again.
			stmt.fc.wp.conn.SetDeadline(time.Time{})
			_ = stmt.freeStatement(DSQL_close)
		}
		return cerr
	}
	return nil
}

// ensureInputXsqlda fetches bind-parameter metadata on first execute with args.
// It records the attempt by leaving inputXsqlda as a non-nil empty slice when the
// server returns no metadata, so we don't re-issue the info request on every call.
func (stmt *firebirdsqlStmt) ensureInputXsqlda(args []driver.Value) error {
	if len(args) == 0 || stmt.inputXsqlda != nil {
		return nil
	}
	xs, err := stmt.fc.wp._fetchBindXsqlda(stmt.stmtHandle)
	if err != nil {
		return err
	}
	if xs == nil {
		xs = []xSQLVAR{}
	}
	stmt.inputXsqlda = xs
	return resolveArrayMeta(stmt.fc, stmt.inputXsqlda)
}

// prepareExecute runs the round-trips that precede op_execute (lazy begin,
// re-prepare of a freed handle, bind metadata) bounded by ctx. It returns the
// statement to execute, which is a new one when the handle had been freed.
func (stmt *firebirdsqlStmt) prepareExecute(ctx context.Context, args []driver.Value) (*firebirdsqlStmt, error) {
	if err := stmt.fc.checkWire(); err != nil {
		return stmt, err
	}
	err := stmt.fc.wp.withContextDeadlineBadConn(ctx, func() error {
		if stmt.fc.tx.needBegin {
			if err := stmt.fc.tx.begin(); err != nil {
				return err
			}
		}
		if stmt.stmtHandle == -1 {
			s, err := newFirebirdsqlStmt(stmt.fc, stmt.queryString)
			if err != nil {
				return err
			}
			stmt = s
		}
		return stmt.ensureInputXsqlda(args)
	})
	return stmt, err
}

func (stmt *firebirdsqlStmt) exec(ctx context.Context, args []driver.Value) (driver.Result, error) {
	var err error
	if stmt, err = stmt.prepareExecute(ctx, args); err != nil {
		return nil, err
	}
	if err = stmt.fc.wp.opExecute(stmt, args, stmt.inputXsqlda); err != nil {
		return nil, stmt.fc.wp.preExecErr(err)
	}

	// Fallback OS-level deadline (see enforceDeadline): unblocks the read when sysmon
	// is starved; withCancelWatcher's op_cancel still fires first when healthy.
	defer stmt.enforceDeadline(ctx)()

	err = stmt.withCancelWatcher(ctx, func() error {
		_, _, _, e := stmt.fc.wp.opResponse()
		return e
	})
	if err = stmt.finishReadDisposition(ctx, err); err != nil {
		return nil, err
	}

	if err = stmt.fc.wp.opInfoSql(stmt.stmtHandle, []byte{isc_info_sql_records}); err != nil {
		return nil, stmt.fc.wp.settleWireRead(ctx, err)
	}

	_, _, buf, err := stmt.fc.wp.opResponse()
	if err != nil {
		// op_info_sql is not cancellable via op_cancel, so do not stall in
		// cancelAndDrain on os.ErrDeadlineExceeded. Because op_execute already
		// succeeded, skipping commitRetaining in autocommit mode would leave
		// uncommitted DML on a pooled conn (or let fc.exec's defer stmt.Close
		// silently commit it), so always mark desynced on non-*FbError or in
		// autocommit mode without wrapping driver.ErrBadConn.
		if stmt.fc.tx != nil && stmt.fc.tx.isAutocommit {
			stmt.fc.wp.desynced.Store(true)
		}
		return nil, stmt.fc.wp.settleWireRead(ctx, err)
	}

	records, countErr := decodeStatementRecords(buf)
	var rowcount int64
	if countErr == nil {
		rowcount, countErr = records.rowsAffected(stmt.stmtType)
	}
	// Execution already succeeded. Invalid count metadata belongs to RowsAffected,
	// never to Exec's error (and must not prevent the existing autocommit).
	var result driver.Result
	if countErr != nil {
		result = &firebirdsqlResultCountError{err: countErr}
	} else {
		result = &firebirdsqlResult{affectedRows: rowcount}
	}

	if stmt.fc.tx.isAutocommit {
		if cerr := stmt.fc.tx.commitRetaining(ctx); cerr != nil {
			return result, cerr
		}
	}
	return result, nil
}

func (stmt *firebirdsqlStmt) Exec(args []driver.Value) (result driver.Result, err error) {
	return stmt.exec(context.Background(), args)
}

func (stmt *firebirdsqlStmt) query(ctx context.Context, args []driver.Value) (driver.Rows, error) {
	var rows driver.Rows
	var err error
	var result []driver.Value

	if stmt, err = stmt.prepareExecute(ctx, args); err != nil {
		return nil, err
	}

	if stmt.stmtType == isc_info_sql_stmt_exec_procedure {
		err = stmt.fc.wp.opExecute2(stmt, args, stmt.blr, stmt.inputXsqlda)
		if err != nil {
			return nil, stmt.fc.wp.preExecErr(err)
		}

		defer stmt.enforceDeadline(ctx)()

		// op_sql_response and its trailing op_response are both wire reads with no
		// main-goroutine write between them, so one joined watcher covers both.
		err = stmt.withCancelWatcher(ctx, func() error {
			var e error
			if result, e = stmt.fc.wp.opSqlResponse(stmt.resultXsqlda); e != nil {
				return e
			}
			_, _, _, e = stmt.fc.wp.opResponse()
			return e
		})
		if err = stmt.finishReadDisposition(ctx, err); err != nil {
			return nil, err
		}

		rows = newFirebirdsqlRows(ctx, stmt, result)
	} else {
		err := stmt.fc.wp.opExecute(stmt, args, stmt.inputXsqlda)
		if err != nil {
			return nil, stmt.fc.wp.preExecErr(err)
		}

		defer stmt.enforceDeadline(ctx)()

		err = stmt.withCancelWatcher(ctx, func() error {
			_, _, _, e := stmt.fc.wp.opResponse()
			return e
		})
		if err = stmt.finishReadDisposition(ctx, err); err != nil {
			return nil, err
		}

		rows = newFirebirdsqlRows(ctx, stmt, nil)
	}
	return rows, err
}

func (stmt *firebirdsqlStmt) Query(args []driver.Value) (rows driver.Rows, err error) {
	return stmt.query(context.Background(), args)
}

func newFirebirdsqlStmt(fc *firebirdsqlConn, query string) (stmt *firebirdsqlStmt, err error) {
	stmt = new(firebirdsqlStmt)
	stmt.fc = fc
	stmt.queryString = query

	fc.wp.debugPrint("prepare: %s", query)
	// before the allocate, so that a failure leaves no statement on the server
	encodedQuery, err := fc.wp.encodeString(query)
	if err != nil {
		return nil, fmt.Errorf("firebirdsql: prepare SQL: %w", err)
	}

	err = stmt.fc.wp.opAllocateStatement()
	if err != nil {
		return nil, err
	}

	if (stmt.fc.wp.acceptType & ptype_MASK) == ptype_lazy_send {
		stmt.fc.wp.lazyResponseCount++
		stmt.stmtHandle = -1
	} else {
		stmt.stmtHandle, _, _, err = stmt.fc.wp.opResponse()
		if err != nil {
			if !isServerError(err) {
				stmt.fc.wp.desynced.Store(true)
			}
			return nil, err
		}
	}

	err = stmt.fc.wp.opPrepareStatement(stmt.stmtHandle, stmt.fc.tx.transHandle, encodedQuery)
	if err != nil {
		return nil, err
	}

	var allocErr error
	if (stmt.fc.wp.acceptType&ptype_MASK) == ptype_lazy_send && stmt.fc.wp.lazyResponseCount > 0 {
		stmt.fc.wp.lazyResponseCount--
		stmt.stmtHandle, _, _, allocErr = stmt.fc.wp.opResponse()
	}

	if allocErr != nil && !isServerError(allocErr) {
		// the wire is broken, so the prepare reply can't be read
		stmt.fc.wp.desynced.Store(true)
		return nil, allocErr
	}

	_, _, buf, err := stmt.fc.wp.opResponse()
	if err != nil && !isServerError(err) {
		stmt.fc.wp.desynced.Store(true)
		return nil, err
	}
	if allocErr != nil {
		// no statement was allocated, and the prepare only failed because of that
		return nil, allocErr
	}
	if err != nil {
		stmt.dropUnexecuted()
		return nil, err
	}

	stmt.stmtType, stmt.resultXsqlda, err = stmt.fc.wp.parse_xsqlda(buf, stmt.stmtHandle)
	if err != nil {
		stmt.dropUnexecuted()
		return nil, err
	}

	stmt.blr = calcBlr(stmt.resultXsqlda)

	// Resolve array column metadata (element type, dimensions) for any
	// array-typed output columns; failures fail the prepare, mirroring fbx.
	if err = resolveArrayMeta(fc, stmt.resultXsqlda); err != nil {
		stmt.dropUnexecuted()
		return nil, err
	}

	return
}
