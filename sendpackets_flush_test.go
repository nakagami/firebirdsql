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
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
)

// sendPackets must report a write failure on the call that hit it, even when
// the request fits in the bufio.Writer and only Flush touches the socket.
func TestSendPacketsReportsFlushError(t *testing.T) {
	for _, size := range []int{16, 8192} {
		client, server := net.Pipe()
		server.Close()
		wc, _ := newWireChannel(client)
		p := &wireProtocol{conn: wc, buf: make([]byte, 0, BUFFER_LEN)}

		for call := 1; call <= 2; call++ {
			p.buf = append(p.buf, make([]byte, size)...)
			_, err := p.sendPackets()
			t.Logf("size=%d call=%d err=%v ErrBadConn=%v desynced=%v", size, call, err, errors.Is(err, driver.ErrBadConn), p.desynced)
			if call == 1 && (!errors.Is(err, driver.ErrBadConn) || !p.desynced) {
				t.Errorf("size=%d: first sendPackets on a closed conn returned %v, want driver.ErrBadConn and desynced", size, err)
			}
		}
		client.Close()
	}
}

// A read that fails because the peer went away leaves the wire unusable:
// IsValid must report it so database/sql does not pool the connection.
func TestRecvPacketsEOFMarksDesynced(t *testing.T) {
	client, server := net.Pipe()
	server.Close()
	defer client.Close()
	wc, _ := newWireChannel(client)
	p := &wireProtocol{conn: wc, buf: make([]byte, 0, BUFFER_LEN)}
	if _, err := p.recvPackets(4); !errors.Is(err, io.EOF) {
		t.Fatalf("recvPackets: got %v, want io.EOF", err)
	}
	if fc := (&firebirdsqlConn{wp: p}); fc.IsValid() {
		t.Fatal("IsValid() = true after EOF, want false")
	}
}

// dropProxy forwards TCP to the test server; drop() closes every proxied
// connection, which the client sees as a server restart.
type dropProxy struct {
	ln    net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func newDropProxy(t *testing.T, target string) *dropProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	px := &dropProxy{ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s, err := net.Dial("tcp", target)
			if err != nil {
				c.Close()
				continue
			}
			px.mu.Lock()
			px.conns = append(px.conns, c, s)
			px.mu.Unlock()
			go func() { io.Copy(s, c); s.Close() }()
			go func() { io.Copy(c, s); c.Close() }()
		}
	}()
	t.Cleanup(func() { ln.Close(); px.drop() })
	return px
}

func (px *dropProxy) drop() {
	px.mu.Lock()
	defer px.mu.Unlock()
	for _, c := range px.conns {
		c.Close()
	}
	px.conns = nil
}

// After the server end of a pooled connection goes away, the first statement
// fails but the dead connection is discarded: the next one reconnects instead
// of failing with EOF on the same socket forever.
func TestDeadConnNotReturnedToPool(t *testing.T) {
	dbPath, _, err := CreateTestDatabase("test_dead_conn_")
	if err != nil {
		t.Fatal(err)
	}
	px := newDropProxy(t, testServerAddr())
	if runtime.GOOS == "windows" {
		dbPath = "/" + dbPath
	}
	db, err := sql.Open("firebirdsql", GetTestUser()+":"+GetTestPassword()+"@"+px.ln.Addr().String()+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)

	var n int
	if err := db.QueryRow("select 1 from rdb$database").Scan(&n); err != nil {
		t.Fatal(err)
	}
	px.drop()

	_, err = db.Exec("update rdb$database set rdb$description = rdb$description where 1=0")
	t.Logf("first exec after drop: %v", err)
	for i := 0; i < 3; i++ {
		if _, err := db.Exec("update rdb$database set rdb$description = rdb$description where 1=0"); err != nil {
			t.Fatalf("exec #%d after drop: %v (dead connection was pooled)", i+2, err)
		}
	}
}
