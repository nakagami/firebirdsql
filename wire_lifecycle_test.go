/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2025 Hajime Nakagami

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
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

// newTestConn wraps c in a firebirdsqlConn with an active autocommit tx.
func newTestConn(t *testing.T, c net.Conn, opts ...func(*firebirdsqlConn)) *firebirdsqlConn {
	t.Helper()
	t.Cleanup(func() { _ = c.Close() })
	wc, err := newWireChannel(c)
	if err != nil {
		t.Fatalf("newWireChannel: %v", err)
	}
	wp := &wireProtocol{
		conn:            wc,
		buf:             make([]byte, 0, BUFFER_LEN),
		protocolVersion: PROTOCOL_VERSION19,
		charset:         "UTF8",
	}
	fc := &firebirdsqlConn{
		wp:             wp,
		isAutocommit:   true,
		transactionSet: make(map[*firebirdsqlTx]struct{}),
	}
	fc.tx = &firebirdsqlTx{fc: fc, isAutocommit: true, transHandle: 1, needBegin: false}
	for _, opt := range opts {
		opt(fc)
	}
	return fc
}

func withProtoVersion(v int32) func(*firebirdsqlConn) {
	return func(fc *firebirdsqlConn) { fc.wp.protocolVersion = v }
}

func withExplicitTx() func(*firebirdsqlConn) {
	return func(fc *firebirdsqlConn) {
		fc.isAutocommit = false
		fc.tx.isAutocommit = false
	}
}

func newClosedPipeConn(t *testing.T, opts ...func(*firebirdsqlConn)) *firebirdsqlConn {
	t.Helper()
	client, server := net.Pipe()
	_ = server.Close()
	return newTestConn(t, client, opts...)
}

// newSilentTCPConn returns the client side of a loopback TCP connection whose
// peer drains incoming bytes and never replies, plus a channel carrying all
// bytes received by the peer once the connection closes.
func newSilentTCPConn(t *testing.T) (net.Conn, <-chan []byte) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	accepted := make(chan net.Conn, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			accepted <- c
		}
	}()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	server := <-accepted
	t.Cleanup(func() { _ = server.Close() })

	received := make(chan []byte, 1)
	go func() {
		b, _ := io.ReadAll(server)
		received <- b
	}()
	return client, received
}

// newScriptedPipeConn returns a firebirdsqlConn backed by a net.Pipe whose peer
// reads one request per entry in replies, writes the reply, and then closes.
func newScriptedPipeConn(t *testing.T, replies ...[]byte) (*firebirdsqlConn, <-chan struct{}) {
	t.Helper()
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer server.Close()
		buf := make([]byte, 4096)
		for _, reply := range replies {
			if _, err := server.Read(buf); err != nil {
				return
			}
			if _, err := server.Write(reply); err != nil {
				return
			}
		}
	}()
	return newTestConn(t, client), done
}

type closeCountingConn struct {
	net.Conn
	closes   atomic.Int32
	closeErr error
}

func (c *closeCountingConn) Close() error {
	c.closes.Add(1)
	err := c.Conn.Close()
	if c.closeErr != nil {
		return c.closeErr
	}
	return err
}

var neverDone = make(chan struct{})

// lateTimerCtx simulates a context whose wall-clock deadline has passed while
// Go's timer has not closed Done() yet (ctx.Err() == nil).
type lateTimerCtx struct {
	context.Context
	dl time.Time
}

func (c lateTimerCtx) Deadline() (time.Time, bool) { return c.dl, true }
func (c lateTimerCtx) Done() <-chan struct{}       { return neverDone }
func (c lateTimerCtx) Err() error                  { return nil }

// sendPackets must report a write failure on the call that hit it, even when
// the request fits in the bufio.Writer and only Flush touches the socket.
// It preserves the underlying write error without wrapping driver.ErrBadConn
// directly; pre-execution callers opt in via preExecErr.
func TestSendPacketsReportsFlushError(t *testing.T) {
	for _, size := range []int{16, 8192} {
		fc := newClosedPipeConn(t)
		p := fc.wp

		for call := 1; call <= 2; call++ {
			p.buf = append(p.buf, make([]byte, size)...)
			_, err := p.sendPackets()
			if !errors.Is(err, io.ErrClosedPipe) {
				t.Errorf("size=%d call=%d: sendPackets = %v, want io.ErrClosedPipe", size, call, err)
			}
			if !p.desynced.Load() {
				t.Errorf("size=%d call=%d: desynced = false, want true", size, call)
			}
			if errors.Is(err, driver.ErrBadConn) {
				t.Errorf("size=%d call=%d: sendPackets must not wrap driver.ErrBadConn directly: %v", size, call, err)
			}
			if call == 1 {
				promoted := p.preExecErr(err)
				if !errors.Is(promoted, driver.ErrBadConn) {
					t.Errorf("size=%d: preExecErr(%v) = %v, want driver.ErrBadConn", size, err, promoted)
				}
				if !errors.Is(promoted, io.ErrClosedPipe) {
					t.Errorf("size=%d: preExecErr(%v) = %v, want wrapped io.ErrClosedPipe", size, err, promoted)
				}
			}
		}
	}
}

// preExecErr promotes pre-execution read EOFs (e.g. TCP CLOSE_WAIT where a
// small write succeeded into the kernel buffer) to driver.ErrBadConn, while
// never promoting clean server *FbError replies.
func TestPreExecErrPromotesEOFAndSkipsServerError(t *testing.T) {
	fc := newClosedPipeConn(t)
	_, err := fc.wp.recvPackets(4)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("recvPackets = %v, want io.EOF", err)
	}
	promoted := fc.wp.preExecErr(err)
	if !errors.Is(promoted, driver.ErrBadConn) {
		t.Fatalf("preExecErr(EOF) = %v, want driver.ErrBadConn", promoted)
	}
	if !errors.Is(promoted, io.EOF) {
		t.Fatalf("preExecErr(EOF) = %v, want wrapped io.EOF", promoted)
	}

	fbErr := &FbError{GDSCodes: []int{ISCCancelled}}
	if got := fc.wp.preExecErr(fbErr); errors.Is(got, driver.ErrBadConn) {
		t.Fatalf("preExecErr(*FbError) must not wrap driver.ErrBadConn: %v", got)
	}
}

// A read that fails because the peer went away leaves the wire unusable:
// IsValid must report it so database/sql does not pool the connection.
func TestRecvPacketsEOFMarksDesynced(t *testing.T) {
	fc := newClosedPipeConn(t)
	if _, err := fc.wp.recvPackets(4); !errors.Is(err, io.EOF) {
		t.Fatalf("recvPackets = %v, want io.EOF", err)
	}
	if fc.IsValid() {
		t.Fatal("IsValid() = true after EOF, want false")
	}
}

// Once op_execute has run on the server, a write/flush failure on op_info_sql or
// op_commit_retaining must NOT return driver.ErrBadConn (which would make
// database/sql silently re-execute the statement), and must mark the wire
// desynced so IsValid discards the connection.
func TestExecPostExecuteWriteErrorDoesNotReturnBadConn(t *testing.T) {
	// Minimal empty isc_info_sql_records reply (isc_info_end).
	infoResp := wireInts(op_response, 0, 0, 0, 1, int32(isc_info_end)<<24, isc_arg_end)

	for _, tc := range []struct {
		name    string
		replies [][]byte
	}{
		{"before_op_info_sql", [][]byte{okResponse}},
		{"before_op_commit_retaining", [][]byte{okResponse, infoResp}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc, done := newScriptedPipeConn(t, tc.replies...)
			stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 1, stmtType: isc_info_sql_stmt_insert}

			_, err := stmt.exec(context.Background(), nil)
			<-done
			if err == nil {
				t.Fatal("exec succeeded after peer closed")
			}
			if errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("post-execute exec error must not match driver.ErrBadConn: %v", err)
			}
			if fc.IsValid() {
				t.Fatal("IsValid() = true after post-execute write error, want false")
			}
			if _, perr := fc.prepare(context.Background(), "SELECT 1 FROM RDB$DATABASE"); !errors.Is(perr, errConnDesynced) {
				t.Fatalf("prepare on desynced conn = %v, want errConnDesynced", perr)
			}
		})
	}
}

// Close must always close the underlying socket exactly once—even when opDetach,
// tx.Rollback, or hardDropAfterGrace already closed/failed—and must not send
// op_detach after rollback desynced a silent wire.
func TestCloseClosesSocketOnDetachFailure(t *testing.T) {
	t.Run("detach_write_fails", func(t *testing.T) {
		client, server := net.Pipe()
		_ = server.Close()
		cc := &closeCountingConn{Conn: client}
		fc := newTestConn(t, cc)

		if err := fc.Close(); err == nil {
			t.Fatal("Close() = nil on closed peer, want write error")
		}
		if got := cc.closes.Load(); got != 1 {
			t.Fatalf("conn.Close() calls = %d, want 1", got)
		}
	})

	t.Run("rollback_fails_then_skips_detach", func(t *testing.T) {
		client, server := net.Pipe()
		_ = server.Close()
		cc := &closeCountingConn{Conn: client}
		fc := newTestConn(t, cc)
		fc.transactionSet[fc.tx] = struct{}{}

		_ = fc.Close()
		if got := cc.closes.Load(); got != 1 {
			t.Fatalf("conn.Close() calls = %d, want 1", got)
		}
	})

	t.Run("desynced_fast_path_preserves_close_error", func(t *testing.T) {
		client, server := net.Pipe()
		t.Cleanup(func() { _ = server.Close() })
		wantErr := errors.New("custom close error")
		cc := &closeCountingConn{Conn: client, closeErr: wantErr}
		fc := newTestConn(t, cc)
		fc.wp.desynced.Store(true)

		if err := fc.Close(); !errors.Is(err, wantErr) {
			t.Fatalf("Close() = %v, want %v", err, wantErr)
		}
		if got := cc.closes.Load(); got != 1 {
			t.Fatalf("conn.Close() calls = %d, want 1", got)
		}
	})

	t.Run("hard_drop_sets_desynced_and_close_is_idempotent", func(t *testing.T) {
		client, server := net.Pipe()
		t.Cleanup(func() { _ = server.Close() })
		cc := &closeCountingConn{Conn: client}
		fc := newTestConn(t, cc)
		fc.wp.cancelHardDrop = true
		fc.wp.cancelHardDropGrace = 5 * time.Millisecond
		stmt := &firebirdsqlStmt{fc: fc}

		stop := make(chan struct{})
		stmt.hardDropAfterGrace(stop)
		if fc.IsValid() {
			t.Fatal("IsValid() = true after hardDropAfterGrace, want false")
		}
		if err := fc.Close(); err != nil {
			t.Fatalf("Close() after hardDropAfterGrace = %v, want nil (no double-close)", err)
		}
		if got := cc.closes.Load(); got != 1 {
			t.Fatalf("conn.Close() calls = %d, want 1", got)
		}
	})

	t.Run("silent_wire_rollback_timeout_skips_detach", func(t *testing.T) {
		orig := abandonReadTimeout
		abandonReadTimeout = 100 * time.Millisecond
		t.Cleanup(func() { abandonReadTimeout = orig })

		rawClient, received := newSilentTCPConn(t)
		cc := &closeCountingConn{Conn: rawClient}
		fc := newTestConn(t, cc)
		fc.transactionSet[fc.tx] = struct{}{}

		_ = fc.Close()
		if got := cc.closes.Load(); got != 1 {
			t.Fatalf("conn.Close() calls = %d, want 1", got)
		}
		wireBytes := <-received
		for i := 0; i+4 <= len(wireBytes); i += 4 {
			if int32(binary.BigEndian.Uint32(wireBytes[i:i+4])) == op_detach {
				t.Fatalf("Close() sent op_detach (%x) after rollback timed out", wireBytes)
			}
		}
	})
}

// withCancelWatcher runs opCancel (writeBytesAndFlush) concurrently with the
// main goroutine's reads (and op_crypt_key_callback writes). Both must be
// race-free under -race.
func TestWithCancelWatcherDesyncedNoRace(t *testing.T) {
	t.Run("close_and_cancel_concurrent_desync", func(t *testing.T) {
		for i := 0; i < 50; i++ {
			client, server := net.Pipe()
			fc := newTestConn(t, client)
			stmt := &firebirdsqlStmt{fc: fc}

			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				_ = server.Close()
				cancel()
			}()

			_ = stmt.withCancelWatcher(ctx, func() error {
				_, err := fc.wp.recvPackets(4)
				return err
			})
			cancel()
			if !fc.wp.desynced.Load() {
				t.Fatalf("iter %d: desynced = false after closed pipe", i)
			}
		}
	})

	t.Run("crypt_callback_and_cancel_no_write_race", func(t *testing.T) {
		cryptCallbackFrame := append(
			wireInts(op_crypt_key_callback, 0, 0, 0),
			okResponse...,
		)
		for i := 0; i < 20; i++ {
			client, server := net.Pipe()
			fc := newTestConn(t, client)
			stmt := &firebirdsqlStmt{fc: fc}

			go func() {
				defer server.Close()
				// Drain client writes concurrently while pushing a crypt callback + okResponse.
				go func() { _, _ = io.Copy(io.Discard, server) }()
				_, _ = server.Write(cryptCallbackFrame)
			}()

			ctx, cancel := context.WithCancel(context.Background())
			go cancel()

			_ = stmt.withCancelWatcher(ctx, func() error {
				_, _, _, err := fc.wp.opResponse()
				return err
			})
			cancel()
			_ = client.Close()
		}
	})
}

// When an OS-level socket deadline fires (os.ErrDeadlineExceeded) and
// cancelAndDrain reads a normal status-0 op_response, finishReadDisposition
// must still return a non-nil error (without wrapping driver.ErrBadConn) and
// mark the wire desynced. A non-*FbError protocol error on a live ctx must
// also mark the wire desynced.
func TestFinishReadDispositionNeverReturnsNilAfterDeadline(t *testing.T) {
	protoErr := NewErrOpResonse(999)
	cases := []struct {
		name    string
		ctxFn   func() (context.Context, context.CancelFunc)
		inErr   error
		wantErr error
		replies [][]byte
	}{
		{
			name: "expired_ctx",
			ctxFn: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			},
			inErr:   os.ErrDeadlineExceeded,
			wantErr: context.DeadlineExceeded,
			replies: [][]byte{okResponse},
		},
		{
			name: "live_ctx_clock_skew",
			ctxFn: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), time.Minute)
			},
			inErr:   os.ErrDeadlineExceeded,
			wantErr: os.ErrDeadlineExceeded,
			replies: [][]byte{okResponse},
		},
		{
			name: "live_ctx_protocol_error_marks_desynced",
			ctxFn: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), time.Minute)
			},
			inErr:   protoErr,
			wantErr: protoErr,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc, done := newScriptedPipeConn(t, tc.replies...)
			stmt := &firebirdsqlStmt{fc: fc}

			ctx, cancel := tc.ctxFn()
			defer cancel()

			got := stmt.finishReadDisposition(ctx, tc.inErr)
			if len(tc.replies) > 0 {
				<-done
			}
			if !errors.Is(got, tc.wantErr) {
				t.Fatalf("finishReadDisposition = %v, want %v", got, tc.wantErr)
			}
			if errors.Is(got, driver.ErrBadConn) {
				t.Fatalf("finishReadDisposition must not wrap driver.ErrBadConn: %v", got)
			}
			if fc.IsValid() {
				t.Fatal("IsValid() = true, want false (wire must be marked desynced)")
			}
		})
	}
}

// On a desynced connection, Commit and Rollback must fail immediately with
// errConnDesynced without writing to the wire, while still cleaning up
// transaction state.
func TestTxCommitRollbackSkipsDesyncedWire(t *testing.T) {
	for _, op := range []string{"commit", "rollback"} {
		t.Run(op, func(t *testing.T) {
			fc, log := batchTestConn(okResponse) // leftover status-0 reply waiting on the wire
			fc.wp.desynced.Store(true)
			tx := &firebirdsqlTx{fc: fc, transHandle: 1, prev: fc.tx}
			fc.transactionSet[tx] = struct{}{}
			fc.tx = tx

			var err error
			if op == "commit" {
				err = tx.Commit()
			} else {
				err = tx.Rollback()
			}
			if !errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("%s on desynced wire = %v, want driver.ErrBadConn", op, err)
			}
			_ = fc.wp.conn.writer.Flush()
			if len(log.packets) != 0 {
				t.Fatalf("%s wrote %d packets to a desynced wire", op, len(log.packets))
			}
			if _, ok := fc.transactionSet[tx]; ok {
				t.Fatalf("%s left transaction in transactionSet", op)
			}
		})
	}
}

// A failed commitRetaining or Rollback (even on a server *FbError) must mark
// the wire desynced so uncommitted DML or an active server transaction is never
// returned to the pool.
func TestTxCommitRetainingAndRollbackFailureDesyncs(t *testing.T) {
	fbErrResp := wireInts(op_response, 0, 0, 0, 0, isc_arg_gds, ISCCancelled, isc_arg_end)

	t.Run("commitRetaining_fb_error", func(t *testing.T) {
		fc, _ := batchTestConn(fbErrResp)
		fc.tx.transHandle = 1
		if err := fc.tx.commitRetaining(context.Background()); err == nil {
			t.Fatal("commitRetaining = nil, want *FbError")
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after failed commitRetaining, want false")
		}
	})

	t.Run("rollback_fb_error", func(t *testing.T) {
		fc, _ := batchTestConn(fbErrResp)
		tx := &firebirdsqlTx{fc: fc, transHandle: 1, prev: fc.tx}
		fc.transactionSet[tx] = struct{}{}
		fc.tx = tx
		if err := tx.Rollback(); err == nil {
			t.Fatal("Rollback = nil, want *FbError")
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after failed Rollback, want false")
		}
	})
}

// ExecImmediate on a silent server must return once enforceDeadline fires
// rather than stalling another abandonReadTimeout in cancelAndDrain, and must
// mark the wire desynced so the connection is not pooled.
func TestExecImmediateSilentServerReturnsAtOSDeadline(t *testing.T) {
	origMargin := enforceDeadlineMargin
	enforceDeadlineMargin = 60 * time.Millisecond
	t.Cleanup(func() { enforceDeadlineMargin = origMargin })

	rawClient, _ := newSilentTCPConn(t)
	fc := newTestConn(t, rawClient)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := fc.ExecImmediate(ctx, "SELECT 1 FROM RDB$DATABASE")
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ExecImmediate = %v, want context.DeadlineExceeded", err)
	}
	if elapsed >= abandonReadTimeout {
		t.Fatalf("ExecImmediate took %v (>= abandonReadTimeout %v), appears to have stalled in cancelAndDrain", elapsed, abandonReadTimeout)
	}
	if fc.IsValid() {
		t.Fatal("IsValid() = true after ExecImmediate OS deadline on silent server, want false")
	}
}

// A timed-out BLOB read or fetch leaves unread response bytes on the wire and
// must mark both rows.badConn and wp.desynced so neither *sql.DB nor *sql.Tx
// can return the poisoned connection to the pool.
func TestRowsTimedOutBlobAndFetchMarkDesynced(t *testing.T) {
	t.Run("blob_read_os_deadline", func(t *testing.T) {
		rawClient, _ := newSilentTCPConn(t)
		fc := newTestConn(t, rawClient)
		stmt := &firebirdsqlStmt{
			fc:           fc,
			stmtHandle:   1,
			stmtType:     isc_info_sql_stmt_select,
			resultXsqlda: []xSQLVAR{{sqltype: SQL_TYPE_BLOB, sqlsubtype: 0}},
		}
		rows := &firebirdsqlRows{
			ctx:             context.Background(),
			stmt:            stmt,
			currentChunk:    [][]driver.Value{{[]byte{0, 0, 0, 1, 0, 0, 0, 2}}},
			currentChunkIdx: -1,
		}
		fc.wp.conn.SetDeadline(time.Now().Add(60 * time.Millisecond))
		defer fc.wp.conn.SetDeadline(time.Time{})

		err := rows.Next(make([]driver.Value, 1))
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("rows.Next on stalled BLOB = %v, want os.ErrDeadlineExceeded", err)
		}
		if !rows.badConn {
			t.Fatal("rows.badConn = false after BLOB timeout, want true")
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after BLOB timeout, want false")
		}
		if cerr := rows.Close(); !errors.Is(cerr, driver.ErrBadConn) {
			t.Fatalf("rows.Close() = %v, want driver.ErrBadConn", cerr)
		}
	})

	t.Run("fetch_timeout_marks_desynced_for_tx", func(t *testing.T) {
		origMargin := enforceDeadlineMargin
		enforceDeadlineMargin = 60 * time.Millisecond
		t.Cleanup(func() { enforceDeadlineMargin = origMargin })

		rawClient, _ := newSilentTCPConn(t)
		fc := newTestConn(t, rawClient, withExplicitTx())
		stmt := &firebirdsqlStmt{
			fc:           fc,
			stmtHandle:   1,
			stmtType:     isc_info_sql_stmt_select,
			resultXsqlda: []xSQLVAR{{sqltype: SQL_TYPE_LONG}},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		rows := newFirebirdsqlRows(ctx, stmt, nil)

		err := rows.Next(make([]driver.Value, 1))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("rows.Next on stalled fetch = %v, want context.DeadlineExceeded", err)
		}
		if !rows.badConn {
			t.Fatal("rows.badConn = false after stalled fetch, want true")
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after stalled fetch, want false")
		}
	})
}

// The sql.Conn.Raw helpers promote failed wire writes to driver.ErrBadConn
// strictly BEFORE server-side execution could have started, and NEVER after
// execution has begun (commitRetaining, Close, Cancel, Fetch).
func TestRawHelpersReturnBadConnOnWriteError(t *testing.T) {
	checkErr := func(t *testing.T, name string, fc *firebirdsqlConn, err error, wantBadConn bool) {
		t.Helper()
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("%s = %v, want io.ErrClosedPipe", name, err)
		}
		if got := errors.Is(err, driver.ErrBadConn); got != wantBadConn {
			t.Fatalf("%s errors.Is(ErrBadConn) = %v, want %v (err=%v)", name, got, wantBadConn, err)
		}
		if fc.IsValid() {
			t.Fatalf("%s left IsValid() = true, want false", name)
		}
	}

	cases := []struct {
		name         string
		protoVersion int32
		wantBadConn  bool
		call         func(fc *firebirdsqlConn) error
	}{
		// Pre-execution writes: safe to wrap driver.ErrBadConn.
		{
			name:         "pre_exec/ExecImmediate",
			protoVersion: PROTOCOL_VERSION19,
			wantBadConn:  true,
			call: func(fc *firebirdsqlConn) error {
				return fc.ExecImmediate(context.Background(), "SELECT 1 FROM RDB$DATABASE")
			},
		},
		{
			name:         "pre_exec/PrepareBatch",
			protoVersion: PROTOCOL_VERSION16,
			wantBadConn:  true,
			call: func(fc *firebirdsqlConn) error {
				_, err := fc.PrepareBatch(context.Background(), "INSERT INTO t VALUES (?)", BatchOptions{})
				return err
			},
		},
		{
			name:         "pre_exec/PreparedBatch_Exec_write",
			protoVersion: PROTOCOL_VERSION16,
			wantBadConn:  true,
			call: func(fc *firebirdsqlConn) error {
				b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}
				_, err := b.Exec(context.Background())
				return err
			},
		},
		{
			name:         "pre_exec/PreparedBatch_Flush",
			protoVersion: PROTOCOL_VERSION16,
			wantBadConn:  true,
			call: func(fc *firebirdsqlConn) error {
				b := &PreparedBatch{
					fc:          fc,
					stmt:        &firebirdsqlStmt{fc: fc, stmtHandle: 2},
					created:     true,
					encodedRows: [][]byte{{1, 2, 3, 4}},
				}
				return b.Flush(context.Background())
			},
		},
		{
			name:         "pre_exec/QueryScrollable",
			protoVersion: PROTOCOL_VERSION18,
			wantBadConn:  true,
			call: func(fc *firebirdsqlConn) error {
				_, err := fc.QueryScrollable(context.Background(), "SELECT 1 FROM RDB$DATABASE")
				return err
			},
		},
		// Post-execution writes: must NOT wrap driver.ErrBadConn.
		{
			name:         "post_exec/PreparedBatch_Close",
			protoVersion: PROTOCOL_VERSION16,
			wantBadConn:  false,
			call: func(fc *firebirdsqlConn) error {
				b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: false}
				return b.Close()
			},
		},
		{
			name:         "post_exec/PreparedBatch_Close_created",
			protoVersion: PROTOCOL_VERSION16,
			wantBadConn:  false,
			call: func(fc *firebirdsqlConn) error {
				b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}
				return b.Close()
			},
		},
		{
			name:         "post_exec/PreparedBatch_Cancel",
			protoVersion: PROTOCOL_VERSION16,
			wantBadConn:  false,
			call: func(fc *firebirdsqlConn) error {
				b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}
				return b.Cancel(context.Background())
			},
		},
		{
			name:         "post_exec/ScrollableStmt_Fetch",
			protoVersion: PROTOCOL_VERSION18,
			wantBadConn:  false,
			call: func(fc *firebirdsqlConn) error {
				s := &ScrollableStmt{stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}}
				_, _, err := s.Fetch(ScrollNext, 0, 10)
				return err
			},
		},
		{
			name:         "post_exec/ScrollableStmt_Close",
			protoVersion: PROTOCOL_VERSION18,
			wantBadConn:  false,
			call: func(fc *firebirdsqlConn) error {
				s := &ScrollableStmt{stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}}
				return s.Close()
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := newClosedPipeConn(t, withProtoVersion(tc.protoVersion))
			checkErr(t, tc.name, fc, tc.call(fc), tc.wantBadConn)
		})
	}

	t.Run("post_exec/ExecImmediate_commitRetaining", func(t *testing.T) {
		fc, done := newScriptedPipeConn(t, okResponse)
		err := fc.ExecImmediate(context.Background(), "INSERT INTO t VALUES (1)")
		<-done
		checkErr(t, "ExecImmediate commitRetaining", fc, err, false)
	})
}

// When opBatchCompletion times out on a silent server, PreparedBatch.Exec must
// mark the wire desynced BEFORE cleanup so neither op_batch_rls nor op_rollback
// is written onto the desynced wire.
func TestPreparedBatchExecTimeoutDesyncsBeforeCleanup(t *testing.T) {
	origMargin := enforceDeadlineMargin
	enforceDeadlineMargin = 60 * time.Millisecond
	t.Cleanup(func() { enforceDeadlineMargin = origMargin })

	rawClient, received := newSilentTCPConn(t)
	fc := newTestConn(t, rawClient, withProtoVersion(PROTOCOL_VERSION16))
	b := &PreparedBatch{
		fc:      fc,
		stmt:    &firebirdsqlStmt{fc: fc, stmtHandle: 2},
		created: true,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	_, err := b.Exec(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("PreparedBatch.Exec = %v, want context.DeadlineExceeded", err)
	}
	if errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("PreparedBatch.Exec post-exec timeout must not wrap driver.ErrBadConn: %v", err)
	}
	if fc.IsValid() {
		t.Fatal("IsValid() = true after PreparedBatch.Exec timeout, want false")
	}
	_ = rawClient.Close()
	wireBytes := <-received
	for i := 0; i+4 <= len(wireBytes); i += 4 {
		op := int32(binary.BigEndian.Uint32(wireBytes[i : i+4]))
		if op == op_batch_rls || op == op_rollback {
			t.Fatalf("PreparedBatch.Exec sent op %d after timeout desynced the wire", op)
		}
	}
}

// If op_info_sql fails with an *FbError after op_execute already succeeded in
// autocommit mode, stmt.exec must still mark the wire desynced so neither
// fc.exec's defer stmt.Close() commits it nor the pool reuses a conn carrying
// uncommitted DML.
func TestOpInfoSqlFbErrorDesyncsAutocommit(t *testing.T) {
	fbErrResp := wireInts(op_response, 0, 0, 0, 0, isc_arg_gds, ISCCancelled, isc_arg_end)
	fc, done := newScriptedPipeConn(t, okResponse, fbErrResp)
	stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 1, stmtType: isc_info_sql_stmt_insert}

	_, err := stmt.exec(context.Background(), nil)
	<-done
	if !isServerError(err) {
		t.Fatalf("stmt.exec = %v, want *FbError", err)
	}
	if errors.Is(err, driver.ErrBadConn) {
		t.Fatalf("stmt.exec must not wrap driver.ErrBadConn: %v", err)
	}
	if fc.IsValid() {
		t.Fatal("IsValid() = true after autocommit op_info_sql failure, want false")
	}
}

// When rows.badConn is set in autocommit mode, rows.Close must mark the wire
// desynced and return driver.ErrBadConn without writing op_free_statement or
// op_commit_retaining. In an explicit transaction on a synced wire, rows.Close
// must NOT desync the wire so the enclosing transaction stays usable.
func TestRowsCloseBadConnSkipsCommitAndMarksDesynced(t *testing.T) {
	t.Run("autocommit_skips_free_and_commit", func(t *testing.T) {
		fc, log := batchTestConn(nil)
		fc.isAutocommit = true
		fc.tx.isAutocommit = true
		fc.tx.needBegin = false
		stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 2, stmtType: isc_info_sql_stmt_exec_procedure}
		rows := &firebirdsqlRows{
			ctx:              context.Background(),
			stmt:             stmt,
			closeStmtOnClose: true,
			badConn:          true,
		}

		if err := rows.Close(); !errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("rows.Close() = %v, want driver.ErrBadConn", err)
		}
		_ = fc.wp.conn.writer.Flush()
		if len(log.packets) != 0 {
			t.Fatalf("rows.Close() wrote %d packets on badConn", len(log.packets))
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after autocommit rows.Close() on badConn, want false")
		}
	})

	t.Run("explicit_tx_synced_wire_not_desynced", func(t *testing.T) {
		fc, _ := batchTestConn(okResponse)
		fc.isAutocommit = false
		fc.tx.isAutocommit = false
		fc.tx.needBegin = false
		stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 2, stmtType: isc_info_sql_stmt_select}
		rows := &firebirdsqlRows{
			ctx:              context.Background(),
			stmt:             stmt,
			closeStmtOnClose: true,
			badConn:          true,
		}
		if err := rows.Close(); !errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("rows.Close() = %v, want driver.ErrBadConn", err)
		}
		if !fc.IsValid() {
			t.Fatal("IsValid() = false after synced explicit-tx rows.Close(), want true")
		}
	})
}

// When the clock is past ctx's deadline while ctx.Err() is still nil,
// withContextDeadline must still arm the past socket deadline so fn fails and
// desyncs the wire: tx.Commit evicts via IsValid without ErrBadConn, while
// pre-execution fc.prepare wraps driver.ErrBadConn.
func TestWithContextDeadlineLateTimerEvictsConn(t *testing.T) {
	t.Run("commit_desyncs_without_bad_conn", func(t *testing.T) {
		rawClient, _ := newSilentTCPConn(t)
		fc := newTestConn(t, rawClient)
		tx := &firebirdsqlTx{
			fc:          fc,
			transHandle: 1,
			ctx:         lateTimerCtx{Context: context.Background(), dl: time.Now().Add(-10 * time.Millisecond)},
		}
		fc.transactionSet[tx] = struct{}{}

		err := tx.Commit()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("tx.Commit with late timer = %v, want context.DeadlineExceeded", err)
		}
		if errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("tx.Commit with late timer must not wrap driver.ErrBadConn: %v", err)
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after late-timer tx.Commit failure, want false")
		}
	})

	t.Run("pre_exec_prepare_wraps_bad_conn", func(t *testing.T) {
		rawClient, _ := newSilentTCPConn(t)
		fc := newTestConn(t, rawClient)
		ctx := lateTimerCtx{Context: context.Background(), dl: time.Now().Add(-10 * time.Millisecond)}

		_, err := fc.prepare(ctx, "SELECT 1 FROM RDB$DATABASE")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("fc.prepare with late timer = %v, want context.DeadlineExceeded", err)
		}
		if !errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("fc.prepare with late timer = %v, want driver.ErrBadConn", err)
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after late-timer fc.prepare failure, want false")
		}
	})
}

// SQL text that the connection charset cannot encode fails locally before
// writing to the wire: it must neither desync the connection nor wrap
// driver.ErrBadConn.
func TestPrepareUnencodableCharsetKeepsConnValid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ctxFn func() (context.Context, context.CancelFunc)
	}{
		{"background", func() (context.Context, context.CancelFunc) { return context.Background(), func() {} }},
		{"with_timeout", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Minute)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc, log := batchTestConn(nil)
			fc.wp.charset = "WIN1251"
			fc.tx.needBegin = false

			ctx, cancel := tc.ctxFn()
			defer cancel()

			_, err := fc.prepare(ctx, "SELECT 'чай ☕' FROM RDB$DATABASE")
			if err == nil {
				t.Fatal("fc.prepare succeeded on unencodable WIN1251 text")
			}
			if errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("charset error must not wrap driver.ErrBadConn: %v", err)
			}
			if !fc.IsValid() {
				t.Fatal("IsValid() = false after local charset error, want true")
			}
			if cerr := fc.checkWire(); cerr != nil {
				t.Fatalf("checkWire() = %v after local charset error, want nil", cerr)
			}
			_ = fc.wp.conn.writer.Flush()
			if len(log.packets) != 0 {
				t.Fatalf("charset error wrote %d packets, want 0", len(log.packets))
			}
		})
	}
}

// When op_commit has been sent and the server's reply is lost (io.EOF), the
// commit outcome on the server is unknown: Commit must mark the wire desynced
// so IsValid evicts the connection, and must NOT wrap driver.ErrBadConn.
func TestTxCommitLostReplyDoesNotReturnBadConn(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ctxFn func() (context.Context, context.CancelFunc)
	}{
		{"background", func() (context.Context, context.CancelFunc) { return context.Background(), func() {} }},
		{"with_timeout", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), time.Minute)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			done := make(chan struct{})
			go func() {
				defer close(done)
				buf := make([]byte, 64)
				_, _ = server.Read(buf) // read op_commit, then drop connection without replying
				_ = server.Close()
			}()

			fc := newTestConn(t, client)
			ctx, cancel := tc.ctxFn()
			defer cancel()

			tx := &firebirdsqlTx{fc: fc, transHandle: 7, ctx: ctx, prev: fc.tx}
			fc.transactionSet[tx] = struct{}{}
			fc.tx = tx

			err := tx.Commit()
			<-done
			if !errors.Is(err, io.EOF) {
				t.Fatalf("tx.Commit on lost reply = %v, want io.EOF", err)
			}
			if errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("tx.Commit on lost reply must not wrap driver.ErrBadConn: %v", err)
			}
			if fc.IsValid() {
				t.Fatal("IsValid() = true after lost commit reply, want false")
			}
			if _, ok := fc.transactionSet[tx]; ok {
				t.Fatal("tx still in transactionSet after Commit")
			}
		})
	}
}

// A local array materialization error (e.g. missing metadata) on a synced wire
// must not desync the connection or mark rows.badConn.
func TestRowsLocalMaterializeArrayErrorKeepsConnValid(t *testing.T) {
	fc, _ := batchTestConn(nil)
	stmt := &firebirdsqlStmt{
		fc:           fc,
		stmtHandle:   1,
		stmtType:     isc_info_sql_stmt_select,
		resultXsqlda: []xSQLVAR{{sqltype: SQL_TYPE_ARRAY, aliasname: "A"}},
	}
	rows := &firebirdsqlRows{
		ctx:             context.Background(),
		stmt:            stmt,
		currentChunk:    [][]driver.Value{{[]byte{0, 0, 0, 0, 0, 0, 0, 1}}},
		currentChunkIdx: -1,
	}

	err := rows.Next(make([]driver.Value, 1))
	if err == nil {
		t.Fatal("rows.Next succeeded with nil arrayMeta")
	}
	if rows.badConn {
		t.Fatal("rows.badConn = true after local metadata error, want false")
	}
	if !fc.IsValid() {
		t.Fatal("IsValid() = false after local metadata error, want true")
	}
}

// When an explicit-transaction SELECT completes op_execute just as its context
// ends, finishReadDisposition must keep the transaction usable (IsValid() ==
// true) while closing the opened cursor (DSQL_close) so reusing the prepared
// statement does not fail with SQLCODE -502.
func TestFinishReadDispositionClosesCursorOnExplicitTxSelect(t *testing.T) {
	for _, lazy := range []bool{true, false} {
		name := "non_lazy"
		if lazy {
			name = "lazy"
		}
		t.Run(name, func(t *testing.T) {
			var wireReply []byte
			if !lazy {
				wireReply = okResponse
			}
			fc, log := batchTestConn(wireReply)
			fc.isAutocommit = false
			fc.tx.isAutocommit = false
			fc.tx.needBegin = false
			if lazy {
				fc.wp.acceptType = ptype_lazy_send
			}
			stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 7, stmtType: isc_info_sql_stmt_select}

			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()

			err := stmt.finishReadDisposition(ctx, nil)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("finishReadDisposition = %v, want context.DeadlineExceeded", err)
			}
			if !fc.IsValid() {
				t.Fatal("IsValid() = false, want true (explicit tx must survive)")
			}
			if lazy {
				if fc.wp.pendingFreeCount != 1 || len(fc.wp.pendingFree) != 12 {
					t.Fatalf("lazy pendingFreeCount=%d len=%d, want 1 and 12 (DSQL_close)", fc.wp.pendingFreeCount, len(fc.wp.pendingFree))
				}
			} else {
				_ = fc.wp.conn.writer.Flush()
				if len(log.packets) != 1 {
					t.Fatalf("non-lazy packets written = %d, want 1 (op_free_statement DSQL_close)", len(log.packets))
				}
				pkt := log.packets[0]
				if len(pkt) < 12 ||
					int32(binary.BigEndian.Uint32(pkt[0:4])) != op_free_statement ||
					int32(binary.BigEndian.Uint32(pkt[4:8])) != 7 ||
					int32(binary.BigEndian.Uint32(pkt[8:12])) != DSQL_close {
					t.Fatalf("unexpected free packet: %x", pkt)
				}
			}
		})
	}
}

// If tx.ctx expires just before op_commit is sent, withContextDeadline returns
// ctx.Err() with the wire still synced. Commit must roll the active server
// transaction back before ending so the pooled connection does not retain row
// locks.
func TestTxCommitExpiredCtxBeforeSendRollsBack(t *testing.T) {
	fc, log := batchTestConn(okResponse)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	tx := &firebirdsqlTx{fc: fc, transHandle: 9, ctx: ctx, prev: fc.tx}
	fc.transactionSet[tx] = struct{}{}
	fc.tx = tx

	err := tx.Commit()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("tx.Commit() = %v, want context.Canceled", err)
	}
	if !fc.IsValid() {
		t.Fatal("IsValid() = false after clean rollback, want true")
	}
	if _, ok := fc.transactionSet[tx]; ok {
		t.Fatal("tx still in transactionSet after Commit")
	}
	_ = fc.wp.conn.writer.Flush()
	if len(log.packets) != 1 {
		t.Fatalf("packets written = %d, want 1 (op_rollback)", len(log.packets))
	}
	pkt := log.packets[0]
	if len(pkt) < 8 ||
		int32(binary.BigEndian.Uint32(pkt[0:4])) != op_rollback ||
		int32(binary.BigEndian.Uint32(pkt[4:8])) != 9 {
		t.Fatalf("unexpected rollback packet: %x", pkt)
	}
}
