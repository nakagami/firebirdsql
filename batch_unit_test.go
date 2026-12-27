/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2026 Alexey Kovyazin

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
	"bufio"
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"testing"
	"time"
)

func TestBatchPBWriterLayout(t *testing.T) {
	pb := newBatchPBWriter()
	pb.putInt32(batchTagRecordCounts, 1)
	pb.putByte(batchTagBlobPolicy, batchBlobIDUser)
	got := pb.bytes()
	if got[0] != batchVersion1 {
		t.Fatalf("version tag: got %d", got[0])
	}
	wantRec := []byte{batchTagRecordCounts, 4, 0, 0, 0, 1, 0, 0, 0}
	if !bytes.Equal(got[1:1+len(wantRec)], wantRec) {
		t.Fatalf("record counts item:\n got %v\nwant %v", got[1:1+len(wantRec)], wantRec)
	}
	off := 1 + len(wantRec)
	wantBlob := []byte{batchTagBlobPolicy, 1, 0, 0, 0, batchBlobIDUser}
	if !bytes.Equal(got[off:], wantBlob) {
		t.Fatalf("blob policy item:\n got %v\nwant %v", got[off:], wantBlob)
	}
}

func TestOpExecuteImmediatePacket(t *testing.T) {
	p2 := &wireProtocol{buf: make([]byte, 0, 256)}
	p2.packInt(op_execute_immediate)
	p2.packInt(7)
	p2.packInt(0)
	p2.packInt(3)
	p2.packString("create table t(i int)")
	p2.packBytes(nil)
	p2.packInt(0)
	raw := p2.buf
	if binary.BigEndian.Uint32(raw[0:4]) != uint32(op_execute_immediate) {
		t.Fatalf("opcode: %d", binary.BigEndian.Uint32(raw[0:4]))
	}
	if binary.BigEndian.Uint32(raw[4:8]) != 7 {
		t.Fatalf("trans handle")
	}
	if binary.BigEndian.Uint32(raw[8:12]) != 0 {
		t.Fatalf("statement must be 0")
	}
	if binary.BigEndian.Uint32(raw[12:16]) != 3 {
		t.Fatalf("dialect must be 3")
	}
}

func TestEncodeBatchRowNullBitmapAndInt(t *testing.T) {
	p := &wireProtocol{charset: "UTF8"}
	xs := []xSQLVAR{
		{sqltype: SQL_TYPE_LONG, sqllen: 4},
		{sqltype: SQL_TYPE_VARYING, sqllen: 64},
	}
	row, err := p.encodeBatchRow(xs, []driver.Value{int64(42), "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if len(row) < 4 {
		t.Fatalf("row too short: %d", len(row))
	}
	if row[0]|row[1]|row[2]|row[3] != 0 {
		t.Fatalf("null bitmap should be clear: %v", row[:4])
	}
	if binary.BigEndian.Uint32(row[4:8]) != 42 {
		t.Fatalf("int payload: %v", row[4:8])
	}
	vlen := int(binary.BigEndian.Uint32(row[8:12]))
	if vlen != 2 {
		t.Fatalf("varchar len %d", vlen)
	}
	if string(row[12:14]) != "hi" {
		t.Fatalf("varchar data %q", row[12:14])
	}
}

func TestEncodeBatchRowRejectsBlobType(t *testing.T) {
	p := &wireProtocol{charset: "UTF8"}
	xs := []xSQLVAR{{sqltype: SQL_TYPE_BLOB, sqllen: 8}}
	_, err := p.encodeBatchRow(xs, []driver.Value{[]byte("x")})
	if err == nil {
		t.Fatal("expected blob rejection")
	}
}

func TestCalculateBatchMessageLengthPositive(t *testing.T) {
	xs := []xSQLVAR{
		{sqltype: SQL_TYPE_LONG, sqllen: 4},
		{sqltype: SQL_TYPE_VARYING, sqllen: 64},
	}
	n := calculateBatchMessageLength(xs)
	if n <= 0 {
		t.Fatalf("message length %d", n)
	}
}

func TestOpBatchCompletionParse(t *testing.T) {
	var body bytes.Buffer
	writeBE := func(v int32) {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], uint32(v))
		body.Write(b[:])
	}
	writeBE(op_batch_cs)
	writeBE(11) // stmt
	writeBE(2)  // total
	writeBE(2)  // update counts
	writeBE(1)  // detailed
	writeBE(1)  // simplified
	writeBE(1)  // update[0]
	writeBE(1)  // update[1]
	writeBE(0)  // detailed row
	writeBE(isc_arg_end)
	writeBE(1) // simplified row

	c, err := testProtocol(body.Bytes()).opBatchCompletion()
	if err != nil {
		t.Fatal(err)
	}
	if c.TotalRecords != 2 {
		t.Fatalf("total %d", c.TotalRecords)
	}
	if len(c.UpdateCounts) != 2 || c.UpdateCounts[0] != 1 {
		t.Fatalf("updates %v", c.UpdateCounts)
	}
	if len(c.DetailedErrors) != 1 || c.DetailedErrors[0].Row != 0 {
		t.Fatalf("detailed %v", c.DetailedErrors)
	}
	if len(c.SimplifiedErrors) != 1 || c.SimplifiedErrors[0] != 1 {
		t.Fatalf("simplified %v", c.SimplifiedErrors)
	}
}

func TestNormalizeBatchOptions(t *testing.T) {
	o := normalizeBatchOptions(BatchOptions{})
	if !o.RecordCounts {
		t.Fatal("RecordCounts should default true")
	}
	if o.DetailedErrors != 1 {
		t.Fatalf("DetailedErrors default: %d", o.DetailedErrors)
	}
	o2 := normalizeBatchOptions(BatchOptions{ContinueOnError: true})
	if o2.DetailedErrors != -1 {
		t.Fatalf("ContinueOnError DetailedErrors: %d", o2.DetailedErrors)
	}
}

func TestOpBatchCreateMsgPacketShapes(t *testing.T) {
	p := &wireProtocol{buf: make([]byte, 0, 128), protocolVersion: PROTOCOL_VERSION16}
	p.packInt(op_batch_create)
	p.packInt(5)
	p.packBytes([]byte{1, 2})
	p.packInt(40)
	p.packBytes([]byte{batchVersion1})
	raw := p.buf
	if binary.BigEndian.Uint32(raw[0:4]) != uint32(op_batch_create) {
		t.Fatalf("create opcode")
	}

	p2 := &wireProtocol{buf: make([]byte, 0, 128), protocolVersion: PROTOCOL_VERSION17}
	p2.packInt(op_batch_msg)
	p2.packInt(5)
	p2.packInt(1)
	row := []byte{0, 0, 0, 0, 0, 0, 0, 1}
	p2.appendBytes(row)
	raw2 := p2.buf
	if binary.BigEndian.Uint32(raw2[0:4]) != uint32(op_batch_msg) {
		t.Fatalf("msg opcode")
	}
}

// packetLog records each write that reaches it as one packet: sendPackets flushes once per
// request, so the first four bytes of each packet are its opcode.
type packetLog struct{ packets [][]byte }

func (l *packetLog) Write(b []byte) (int, error) {
	l.packets = append(l.packets, append([]byte(nil), b...))
	return len(b), nil
}

func (l *packetLog) sent(op int32) bool {
	for _, p := range l.packets {
		if firstOpcode(p) == op {
			return true
		}
	}
	return false
}

func firstOpcode(b []byte) int32 {
	if len(b) < 4 {
		return -1
	}
	return int32(binary.BigEndian.Uint32(b[:4]))
}

// batchTestConn builds a connection over canned replies, with the written packets logged.
func batchTestConn(replies []byte) (*firebirdsqlConn, *packetLog) {
	wp := testProtocol(replies)
	wp.conn.conn = recordDeadlineConn{}
	var log packetLog
	wp.conn.writer = bufio.NewWriter(&log)
	fc := &firebirdsqlConn{wp: wp, isAutocommit: true, transactionSet: map[*firebirdsqlTx]struct{}{}}
	fc.tx = &firebirdsqlTx{fc: fc, isAutocommit: true, transHandle: 1}
	fc.transactionSet[fc.tx] = struct{}{}
	return fc, &log
}

// Each batch request is followed by an op_ping / op_batch_sync, and the server answers both.
// Both replies are read whichever of them is a refusal, or the next request on the
// connection reads the one left behind. A reply cut short leaves the wire at an unknown
// position, so the connection is marked desynced.
func TestBatchTwoRepliesAlwaysRead(t *testing.T) {
	requests := []struct {
		name    string
		version int32
		send    func(p *wireProtocol) error
	}{
		{"create", PROTOCOL_VERSION16, func(p *wireProtocol) error {
			return p.opBatchCreate(2, []byte{1}, 8, []byte{batchVersion1})
		}},
		{"msg/op_ping", PROTOCOL_VERSION16, func(p *wireProtocol) error {
			return p.opBatchMsg(2, [][]byte{{0, 0, 0, 1}})
		}},
		{"msg/op_batch_sync", PROTOCOL_VERSION17, func(p *wireProtocol) error {
			return p.opBatchMsg(2, [][]byte{{0, 0, 0, 1}})
		}},
		{"release", PROTOCOL_VERSION16, func(p *wireProtocol) error {
			return p.opBatchRelease(2, op_batch_rls)
		}},
	}
	refused := func(f *acceptFrame) { f.opResponseFrame(0, nil, isc_arg_gds, ISCCancelled) }
	ok := func(f *acceptFrame) { f.opResponseFrame(0, nil) }

	inStep := []struct {
		name    string
		first   func(f *acceptFrame)
		second  func(f *acceptFrame)
		wantNil bool
	}{
		{"refused,ok", refused, ok, false},
		{"ok,refused", ok, refused, false},
		{"refused,refused", refused, refused, false},
		{"ok,ok", ok, ok, true},
	}
	cutShort := []struct {
		name  string
		build func(f *acceptFrame)
	}{
		{"refused,nothing", func(f *acceptFrame) { refused(f) }},
		{"refused,opcode only", func(f *acceptFrame) { refused(f); f.int32(op_response) }},
		{"nothing", func(f *acceptFrame) {}},
		{"opcode only", func(f *acceptFrame) { f.int32(op_response) }},
	}

	for _, rq := range requests {
		for _, c := range inStep {
			t.Run(rq.name+"/"+c.name, func(t *testing.T) {
				var f acceptFrame
				c.first(&f)
				c.second(&f)
				f.opResponseFrame(7, nil) // marker: the next reply on the wire
				p := testProtocol(f.bytes())
				p.protocolVersion = rq.version

				err := rq.send(p)
				if c.wantNil {
					if err != nil {
						t.Fatalf("err = %#v, want nil", err)
					}
				} else {
					var fbErr *FbError
					if !errors.As(err, &fbErr) {
						t.Fatalf("err = %v, want the server's refusal", err)
					}
				}
				if p.desynced.Load() {
					t.Fatal("desynced after two replies read in full")
				}
				handle, _, _, err := p.opResponse()
				if err != nil || handle != 7 {
					t.Fatalf("next reply = handle %d, err %v; want the marker (handle 7)", handle, err)
				}
				if n := p.conn.reader.Buffered(); n != 0 {
					t.Fatalf("%d bytes left on the wire", n)
				}
			})
		}
		for _, c := range cutShort {
			t.Run(rq.name+"/"+c.name, func(t *testing.T) {
				var f acceptFrame
				c.build(&f)
				p := testProtocol(f.bytes())
				p.protocolVersion = rq.version

				err := rq.send(p)
				var fbErr *FbError
				if err == nil || errors.As(err, &fbErr) {
					t.Fatalf("err = %v, want a read error", err)
				}
				if !p.desynced.Load() {
					t.Fatal("not desynced after a reply cut short")
				}
			})
		}
	}
}

// A batch release the server refuses after a successful batch: its ping reply must still be
// read, or the commit takes that reply as its own, reports success, and leaves the real
// commit reply on a connection that looks healthy. Both replies read, the batch commits.
func TestBatchRefusedReleaseKeepsWire(t *testing.T) {
	completion := func(f *acceptFrame) {
		for _, v := range []int32{op_batch_cs, 2, 1, 1, 0, 0, 1} { // completion: 1 row updated
			f.int32(v)
		}
	}

	t.Run("refused release", func(t *testing.T) {
		var f acceptFrame
		completion(&f)
		f.opResponseFrame(0, nil, isc_arg_gds, ISCCancelled) // op_batch_rls refused
		f.opResponseFrame(0, nil)                            // its op_ping
		f.opResponseFrame(0, nil)                            // op_commit_retaining
		fc, log := batchTestConn(f.bytes())
		b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}

		res, err := b.Exec(context.Background())
		if err != nil {
			t.Fatalf("Exec err = %v, want the batch committed", err)
		}
		if res.Affected != 1 {
			t.Fatalf("Affected = %d, want 1", res.Affected)
		}
		if !fc.IsValid() {
			t.Fatal("IsValid() = false after a refused release read in full")
		}
		fc.wp.conn.writer.Flush()
		if !log.sent(op_commit_retaining) {
			t.Fatal("no op_commit_retaining sent")
		}
		if n := fc.wp.conn.reader.Buffered(); n != 0 {
			t.Fatalf("%d reply bytes left unread; the commit read the ping reply as its own", n)
		}
	})

	// The release succeeds but the reply to its ping never arrives in full: nothing may be
	// committed into a wire whose position is unknown.
	t.Run("ping reply cut short", func(t *testing.T) {
		var f acceptFrame
		completion(&f)
		f.opResponseFrame(0, nil) // op_batch_rls
		fc, log := batchTestConn(f.bytes())
		b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}

		_, err := b.Exec(context.Background())
		if !errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("Exec err = %v, want driver.ErrBadConn", err)
		}
		if fc.IsValid() {
			t.Fatal("IsValid() = true after a reply cut short")
		}
		n := len(log.packets)
		if err := b.Close(); !errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("Close err = %v, want driver.ErrBadConn", err)
		}
		fc.wp.conn.writer.Flush()
		if len(log.packets) != n {
			t.Fatal("Close wrote to a desynced wire")
		}
		if log.sent(op_commit_retaining) {
			t.Fatal("op_commit_retaining sent into a desynced wire")
		}
	})
}

// Once the wire is desynced nothing more is written for the server batch: it goes with the
// connection.
func TestBatchReleaseSkippedOnDesyncedWire(t *testing.T) {
	newBatch := func() (*PreparedBatch, *firebirdsqlConn, *packetLog) {
		fc, log := batchTestConn(nil)
		fc.wp.desynced.Store(true)
		return &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}, fc, log
	}

	t.Run("Cancel", func(t *testing.T) {
		b, fc, log := newBatch()
		err := b.Cancel(context.Background())
		if !errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("Cancel err = %v, want driver.ErrBadConn", err)
		}
		if b.created {
			t.Fatal("created still set")
		}
		fc.wp.conn.writer.Flush()
		if len(log.packets) != 0 {
			t.Fatalf("%d packets written to a desynced wire", len(log.packets))
		}
	})

	t.Run("releaseBeforeFree", func(t *testing.T) {
		b, fc, log := newBatch()
		b.releaseBeforeFree()
		if b.created {
			t.Fatal("created still set")
		}
		fc.wp.conn.writer.Flush()
		if len(log.packets) != 0 {
			t.Fatalf("%d packets written to a desynced wire", len(log.packets))
		}
	})
}

// A batch used again after a rollback begins a transaction: a silent server must not hold
// Exec longer than its context.
func TestBatchExecBeginHonoursContext(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go func() { _, _ = io.Copy(io.Discard, server) }() // reads requests, never answers

	fc, _ := batchTestConn(nil)
	var err error
	if fc.wp.conn, err = newWireChannel(client); err != nil {
		t.Fatal(err)
	}
	fc.tx.needBegin = true
	b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := b.Exec(ctx)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("Exec err = %v, want the context error and driver.ErrBadConn", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Exec is still waiting for the server")
	}
}

// The server refuses the whole batch: the transaction is rolled back, and Close must not
// commit the ended transaction. If the rollback is refused too, the connection is dropped.
func TestBatchRefusedExecRollsBack(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollback refused %v", refused), func(t *testing.T) {
			var f acceptFrame
			f.opResponseFrame(0, nil, isc_arg_gds, ISCCancelled) // op_batch_exec
			f.opResponseFrame(0, nil)                            // op_batch_rls
			f.opResponseFrame(0, nil)                            // its op_ping
			if refused {
				f.opResponseFrame(0, nil, isc_arg_gds, ISCCancelled)
			} else {
				f.opResponseFrame(0, nil) // op_rollback
			}
			f.opResponseFrame(0, nil) // op_free_statement
			fc, log := batchTestConn(f.bytes())
			b := &PreparedBatch{fc: fc, stmt: &firebirdsqlStmt{fc: fc, stmtHandle: 2}, created: true}

			if _, err := b.Exec(context.Background()); err == nil {
				t.Fatal("Exec err = nil")
			}
			if fc.IsValid() == refused {
				t.Fatalf("IsValid() = %v", fc.IsValid())
			}
			if refused {
				n := len(log.packets)
				if err := b.Add(); err != nil { // only queues the row
					t.Fatalf("Add err = %v", err)
				}
				if _, err := b.Exec(context.Background()); !errors.Is(err, driver.ErrBadConn) {
					t.Fatalf("second Exec err = %v, want driver.ErrBadConn", err)
				}
				if len(log.packets) != n {
					t.Fatal("the second Exec wrote to a connection that must not be used")
				}
			}
			n := len(log.packets)
			err := b.Close()
			fc.wp.conn.writer.Flush()
			if refused {
				if !errors.Is(err, driver.ErrBadConn) {
					t.Fatalf("Close err = %v, want driver.ErrBadConn", err)
				}
				if len(log.packets) != n {
					t.Fatal("Close wrote to a connection that must not be used")
				}
			} else if err != nil {
				t.Fatalf("Close err = %v", err)
			}
			if !log.sent(op_rollback) {
				t.Fatal("no op_rollback sent")
			}
			if log.sent(op_commit_retaining) {
				t.Fatal("op_commit_retaining sent for an ended transaction")
			}
		})
	}
}

// A uint64 above the int64 range used to be stored as a negative number.
func TestEncodeBatchRowRefusesLargeUnsigned(t *testing.T) {
	type named uint64
	big := uint64(math.MaxUint64)
	p := &wireProtocol{}
	for _, arg := range []driver.Value{big, &big, named(big)} {
		_, err := p.encodeBatchRow([]xSQLVAR{{sqltype: SQL_TYPE_INT64, sqllen: 8}}, []driver.Value{arg})
		if err == nil || !strings.Contains(err.Error(), "out of range") {
			t.Fatalf("%T: err = %v, want out of range", arg, err)
		}
	}
}

// The reply to op_free_statement is cut short: no commit may follow it.
func TestFreeStatementReplyCutShort(t *testing.T) {
	fc, log := batchTestConn(nil)
	stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 2}
	if err := stmt.Close(); err == nil {
		t.Fatal("Close err = nil")
	}
	fc.wp.conn.writer.Flush()
	if !log.sent(op_free_statement) {
		t.Fatal("no op_free_statement sent")
	}
	if log.sent(op_commit_retaining) {
		t.Fatal("op_commit_retaining sent into a desynced wire")
	}
}

func TestCloseCursorWritesNothing(t *testing.T) {
	for _, lazy := range []bool{false, true} {
		for _, stmtType := range []int32{isc_info_sql_stmt_select, isc_info_sql_stmt_insert} {
			t.Run(fmt.Sprintf("desynced/lazy %v/type %d", lazy, stmtType), func(t *testing.T) {
				fc, log := batchTestConn(nil)
				if lazy {
					fc.wp.acceptType = ptype_lazy_send
				}
				fc.wp.desynced.Store(true)
				stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 2, stmtType: stmtType}
				if err := stmt.closeCursor(); !errors.Is(err, driver.ErrBadConn) {
					t.Fatalf("closeCursor err = %v, want driver.ErrBadConn", err)
				}
				fc.wp.conn.writer.Flush()
				if len(log.packets) != 0 {
					t.Fatalf("%d packets written to a desynced wire", len(log.packets))
				}
			})
		}
	}
	// lazy: the cursor close waits for the next request, and an ended transaction has nothing to commit
	for _, stmtType := range []int32{isc_info_sql_stmt_select, isc_info_sql_stmt_insert} {
		t.Run(fmt.Sprintf("transaction ended/type %d", stmtType), func(t *testing.T) {
			fc, log := batchTestConn(nil)
			fc.wp.acceptType = ptype_lazy_send
			fc.tx.needBegin = true
			stmt := &firebirdsqlStmt{fc: fc, stmtHandle: 2, stmtType: stmtType}
			if err := stmt.closeCursor(); err != nil {
				t.Fatalf("closeCursor err = %v", err)
			}
			fc.wp.conn.writer.Flush()
			if len(log.packets) != 0 {
				t.Fatalf("%d packets written, want none", len(log.packets))
			}
		})
	}
}

// Every built-in number type is encoded as the int64 or float64 of the same value.
func TestEncodeBatchRowBuiltinNumbers(t *testing.T) {
	p := &wireProtocol{}
	encode := func(x xSQLVAR, arg driver.Value) []byte {
		t.Helper()
		row, err := p.encodeBatchRow(batchMessageVars([]xSQLVAR{x}), []driver.Value{arg})
		if err != nil {
			t.Fatalf("type %d, %T: %v", x.sqltype, arg, err)
		}
		return row
	}
	number := []xSQLVAR{
		{sqltype: SQL_TYPE_LONG, sqllen: 4}, {sqltype: SQL_TYPE_INT64, sqllen: 8},
		{sqltype: SQL_TYPE_DOUBLE, sqllen: 8}, {sqltype: SQL_TYPE_VARYING, sqllen: 30},
		{sqltype: SQL_TYPE_INT128, sqllen: 16},
	}
	for _, x := range append(number, xSQLVAR{sqltype: SQL_TYPE_BOOLEAN, sqllen: 1}) {
		want := encode(x, int64(7))
		for _, arg := range []driver.Value{int(7), int8(7), int16(7), int32(7),
			uint(7), uint8(7), uint16(7), uint32(7), uint64(7)} {
			if got := encode(x, arg); !bytes.Equal(got, want) {
				t.Errorf("type %d, %T: got %v, want %v", x.sqltype, arg, got, want)
			}
		}
	}
	for _, x := range number {
		for _, f := range []float32{0.1, 7, 1 << 60} {
			if x.sqltype == SQL_TYPE_LONG && f > math.MaxInt32 {
				continue
			}
			if got, want := encode(x, f), encode(x, float64(f)); !bytes.Equal(got, want) {
				t.Errorf("type %d, float32(%v): got %v, want %v", x.sqltype, f, got, want)
			}
		}
	}
}

func BenchmarkEncodeBatchRow(b *testing.B) {
	varchar := xSQLVAR{sqltype: SQL_TYPE_VARYING, sqllen: 64}
	integer := xSQLVAR{sqltype: SQL_TYPE_LONG, sqllen: 4}
	for _, c := range []struct {
		name string
		vars []xSQLVAR
		args []driver.Value
	}{
		{"int64,string", []xSQLVAR{{sqltype: SQL_TYPE_INT64, sqllen: 8}, varchar}, []driver.Value{int64(1000), "hello"}},
		{"int,string", []xSQLVAR{integer, varchar}, []driver.Value{1000, "hello"}},
		{"int32,float32,string", []xSQLVAR{integer, {sqltype: SQL_TYPE_FLOAT, sqllen: 4}, varchar},
			[]driver.Value{int32(1000), float32(1.5), "hello"}},
		{"int64,float64 as text", []xSQLVAR{varchar, varchar}, []driver.Value{int64(1000), 1.5}},
	} {
		b.Run(c.name, func(b *testing.B) {
			p := &wireProtocol{charset: "UTF8"}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := p.encodeBatchRow(c.vars, c.args); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
