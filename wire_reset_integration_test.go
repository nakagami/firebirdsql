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
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testTCPProxy relays TCP to the live Firebird test server. Callers can drop
// all active connections cleanly (FIN) or with SO_LINGER=0 (RST), or arm an
// automatic RST right after forwarding the server's reply to triggerOp.
// Note: triggerOp scans 4-byte aligned offsets in unencrypted reads, so it is
// intended only for wire_crypt=false tests with known SQL payloads.
type testTCPProxy struct {
	ln        net.Listener
	target    string
	triggerOp int32
	cutsLeft  atomic.Int32
	cutsDone  atomic.Int32
	mu        sync.Mutex
	conns     []net.Conn
}

func newTestTCPProxy(t *testing.T, target string, triggerOp int32) *testTCPProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	p := &testTCPProxy{ln: ln, target: target, triggerOp: triggerOp}
	go p.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		p.dropAll(false)
	})
	return p
}

func (p *testTCPProxy) dropAll(rst bool) {
	p.mu.Lock()
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	for _, c := range conns {
		if rst {
			if tc, ok := c.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
		}
		_ = c.Close()
	}
}

func (p *testTCPProxy) serve() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, client, server)
		p.mu.Unlock()

		var armed atomic.Bool
		go func() {
			defer server.Close()
			buf := make([]byte, 32*1024)
			for {
				n, err := client.Read(buf)
				if n > 0 {
					if p.triggerOp != 0 {
						for i := 0; i+4 <= n; i += 4 {
							if int32(binary.BigEndian.Uint32(buf[i:i+4])) == p.triggerOp {
								for {
									cur := p.cutsLeft.Load()
									if cur <= 0 {
										break
									}
									if p.cutsLeft.CompareAndSwap(cur, cur-1) {
										armed.Store(true)
										break
									}
								}
								break
							}
						}
					}
					if _, werr := server.Write(buf[:n]); werr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()

		go func() {
			defer client.Close()
			buf := make([]byte, 32*1024)
			for {
				n, err := server.Read(buf)
				if n > 0 {
					if _, werr := client.Write(buf[:n]); werr != nil {
						return
					}
					if armed.CompareAndSwap(true, false) {
						p.cutsDone.Add(1)
						if tc, ok := client.(*net.TCPConn); ok {
							_ = tc.SetLinger(0)
						}
						_ = client.Close()
						_ = server.Close()
						return
					}
				}
				if err != nil {
					return
				}
			}
		}()
	}
}

func proxyDSN(realDSN, proxyAddr string, disableCrypt bool) string {
	dsn := strings.Replace(realDSN, testServerAddr(), proxyAddr, 1)
	if !disableCrypt {
		return dsn
	}
	if strings.Contains(dsn, "?") {
		return dsn + "&wire_crypt=false"
	}
	return dsn + "?wire_crypt=false"
}

// After the server end of an idle pooled connection goes away (FIN or RST),
// pre-execution errors wrap driver.ErrBadConn so database/sql discards the dead
// connection and retries cleanly on a fresh one.
func TestDeadConnNotReturnedToPool(t *testing.T) {
	_, realDSN, _ := createTestDatabaseWithDDL(t, "test_dead_conn_")
	px := newTestTCPProxy(t, testServerAddr(), 0)
	db, err := sql.Open("firebirdsql", proxyDSN(realDSN, px.ln.Addr().String(), false))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)

	var n int
	if err := db.QueryRow("SELECT 1 FROM rdb$database").Scan(&n); err != nil {
		t.Fatal(err)
	}
	px.dropAll(false)

	for i := 0; i < 3; i++ {
		if _, err := db.Exec("UPDATE rdb$database SET rdb$description = rdb$description WHERE 1=0"); err != nil {
			t.Fatalf("exec #%d after drop: %v (dead connection was pooled)", i+1, err)
		}
	}
}

// A TCP reset arriving after op_execute or op_info_sql has already run must
// fail the Exec call without database/sql retrying it (no duplicate generator
// increments or autonomous transaction rows), while still evicting the dead
// connection so the next Exec reconnects cleanly.
func TestExecNoDuplicateOnPostExecuteReset(t *testing.T) {
	const sideEffectBlock = `EXECUTE BLOCK AS
DECLARE VARIABLE v BIGINT;
BEGIN
  v = NEXT VALUE FOR g_no_dup;
  INSERT INTO t_no_dup (id) VALUES (:v);
  IN AUTONOMOUS TRANSACTION DO
    INSERT INTO t_no_dup_auto (id) VALUES (:v);
END`

	for _, tc := range []struct {
		name      string
		triggerOp int32
	}{
		{"after_op_execute", op_execute},
		{"after_op_info_sql", op_info_sql},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkDB, realDSN, _ := createTestDatabaseWithDDL(t, "test_no_dup_",
				"CREATE TABLE t_no_dup (id INTEGER)",
				"CREATE SEQUENCE g_no_dup",
				"CREATE TABLE t_no_dup_auto (id INTEGER)",
			)

			px := newTestTCPProxy(t, testServerAddr(), tc.triggerOp)
			db, err := sql.Open("firebirdsql", proxyDSN(realDSN, px.ln.Addr().String(), true))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)

			var one int
			if err := db.QueryRow("SELECT 1 FROM rdb$database").Scan(&one); err != nil {
				t.Fatal(err)
			}

			// Arm two resets: if the driver wrongly returned ErrBadConn, database/sql
			// would retry and execute the block 2 or 3 times.
			px.cutsLeft.Store(2)
			_, execErr := db.Exec(sideEffectBlock)
			if execErr == nil {
				t.Fatal("Exec succeeded despite post-execute TCP reset (statement was retried)")
			}
			if got := px.cutsDone.Load(); got != 1 {
				t.Fatalf("proxy saw %d cuts, want 1 (Exec was retried)", got)
			}

			var rows, autoRows int
			var seqVal int64
			if err := checkDB.QueryRow("SELECT COUNT(*) FROM t_no_dup").Scan(&rows); err != nil {
				t.Fatal(err)
			}
			if err := checkDB.QueryRow("SELECT COUNT(*) FROM t_no_dup_auto").Scan(&autoRows); err != nil {
				t.Fatal(err)
			}
			if err := checkDB.QueryRow("SELECT GEN_ID(g_no_dup, 0) FROM rdb$database").Scan(&seqVal); err != nil {
				t.Fatal(err)
			}
			if rows != 0 || autoRows != 1 || seqVal != 1 {
				t.Fatalf("side effects after reset: t_no_dup=%d t_no_dup_auto=%d g_no_dup=%d; want 0, 1, 1",
					rows, autoRows, seqVal)
			}

			// The dead connection must have been evicted: next Exec reconnects and succeeds.
			px.cutsLeft.Store(0)
			if _, err := db.Exec(sideEffectBlock); err != nil {
				t.Fatalf("follow-up Exec after eviction failed: %v", err)
			}
		})
	}
}

// A TCP reset on an idle pooled connection before op_execute has run is safe
// to retry: pre-execution wire desyncs wrap driver.ErrBadConn so database/sql
// transparently reconnects and runs the statement once.
func TestExecPreExecuteIdleResetRetriesCleanly(t *testing.T) {
	checkDB, realDSN, _ := createTestDatabaseWithDDL(t, "test_pre_exec_retry_",
		"CREATE TABLE t_retry (id INTEGER)",
		"CREATE SEQUENCE g_retry",
	)

	px := newTestTCPProxy(t, testServerAddr(), 0)
	db, err := sql.Open("firebirdsql", proxyDSN(realDSN, px.ln.Addr().String(), true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)

	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}
	px.dropAll(true)

	if _, err := db.Exec("INSERT INTO t_retry (id) VALUES (NEXT VALUE FOR g_retry)"); err != nil {
		t.Fatalf("Exec after idle RST failed (expected transparent retry): %v", err)
	}
	var rows int
	var seqVal int64
	if err := checkDB.QueryRow("SELECT COUNT(*) FROM t_retry").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if err := checkDB.QueryRow("SELECT GEN_ID(g_retry, 0) FROM rdb$database").Scan(&seqVal); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || seqVal != 1 {
		t.Fatalf("after idle-RST retry: rows=%d seq=%d, want 1, 1", rows, seqVal)
	}
}

// A statement cancelled cleanly by Firebird via op_cancel returns a complete
// *FbError and keeps the wire in step: the error must match the context error
// without wrapping ErrBadConn, and an explicit transaction must remain usable
// so subsequent statements and Commit still save their rows.
func TestTxSurvivesCleanStatementTimeout(t *testing.T) {
	db, _, _ := createTestDatabaseWithDDL(t, "test_tx_clean_timeout_",
		"CREATE TABLE t_tx_keep (id INTEGER)",
		`CREATE PROCEDURE p_slow_exec RETURNS (r INTEGER) AS
DECLARE VARIABLE i INTEGER = 0;
BEGIN
  WHILE (i < 100000000) DO i = i + 1;
  r = i;
END`,
	)
	if engineMajorVersion(db) < 3 {
		t.Skip("requires Firebird 3.0+ (op_cancel statement cancellation)")
	}

	t.Run("tx_continues_after_clean_timeout", func(t *testing.T) {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO t_tx_keep (id) VALUES (1)"); err != nil {
			t.Fatal(err)
		}

		subCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err = tx.ExecContext(subCtx, longQueryNonSelectable)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timed-out tx.ExecContext = %v, want context.DeadlineExceeded", err)
		}
		if errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("timed-out tx.ExecContext must not wrap driver.ErrBadConn: %v", err)
		}

		if _, err := tx.Exec("INSERT INTO t_tx_keep (id) VALUES (2)"); err != nil {
			t.Fatalf("subsequent tx.Exec after clean timeout failed: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx.Commit after clean timeout failed: %v", err)
		}

		var count int
		if err := db.QueryRow("SELECT COUNT(*) FROM t_tx_keep").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 2 {
			t.Fatalf("saved rows = %d, want 2", count)
		}
	})

	t.Run("db_exec_deadline_and_cancel_preserve_ctx_err", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if _, err := db.ExecContext(ctx, longQueryNonSelectable); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("db.ExecContext timeout = %v, want context.DeadlineExceeded", err)
		}

		cctx, ccancel := context.WithCancel(context.Background())
		time.AfterFunc(50*time.Millisecond, ccancel)
		if _, err := db.ExecContext(cctx, longQueryNonSelectable); !errors.Is(err, context.Canceled) {
			t.Fatalf("db.ExecContext cancel = %v, want context.Canceled", err)
		}
	})

	t.Run("exec_procedure_timeout_preserves_ctx_err", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		var r int
		err := db.QueryRowContext(ctx, "EXECUTE PROCEDURE p_slow_exec").Scan(&r)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("EXECUTE PROCEDURE timeout = %v, want context.DeadlineExceeded", err)
		}
	})
}
