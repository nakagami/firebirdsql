/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2026 Hajime Nakagami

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
COPYRIGHT HOLDERS BE LIABLE FOR ANY DAMAGES OR OTHER LIABILITY, WHETHER IN AN
ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*******************************************************************************/

package firebirdsql

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"io"
	"math/rand"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestWireCompressLive connects with wire_compress=true and runs queries whose
// replies span several packets, with and without wire encryption.
func TestWireCompressLive(t *testing.T) {
	file, dsn, err := CreateTestDatabase("test_wire_compress_")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(file) })

	for _, tc := range []struct {
		opts         string
		requireCrypt bool
		expectPlain  bool
		minMajor     int
	}{
		{opts: "wire_compress=true"},
		{opts: "wire_compress=true&wire_crypt=required", requireCrypt: true, minMajor: 3},
		{opts: "wire_compress=true&wire_crypt=false", expectPlain: true},
		{opts: "wire_compress=true&auth_plugin_name=Srp"},
		{opts: "wire_compress=true&auth_plugin_name=Legacy_Auth&wire_crypt=false", expectPlain: true},
	} {
		t.Run(tc.opts, func(t *testing.T) {
			if tc.minMajor > 0 {
				requireServerVersion(t, tc.minMajor, 0)
			}

			db, err := sql.Open("firebirdsql", dsn+"?"+tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			sqlConn, err := db.Conn(ctx)
			if err != nil {
				if tc.expectPlain {
					plaintextRefused(t, err)
				}
				t.Fatalf("connect: %v", err)
			}
			defer sqlConn.Close()

			var proto int
			var cipher string
			var compressedOn bool
			if err := sqlConn.Raw(func(dc any) error {
				fc := dc.(*firebirdsqlConn)
				proto = fc.ProtocolVersion()
				cipher = fc.WireCipher()
				compressedOn = fc.wp.conn.compressor != nil
				return nil
			}); err != nil {
				t.Fatalf("Raw: %v", err)
			}

			var n int
			if err := sqlConn.QueryRowContext(ctx, "select count(*) from rdb$relations").Scan(&n); err != nil {
				t.Fatalf("query: %v", err)
			}
			if n == 0 {
				t.Fatal("rdb$relations is empty")
			}

			// Protocols 13+ (Firebird 3+) negotiate wire compression and expose
			// SYSTEM.WIRE_COMPRESSED. Below 13 (Firebird 2.5), compression is not
			// negotiated and WIRE_COMPRESSED returns a context-variable error.
			if proto >= PROTOCOL_VERSION13 {
				if !compressedOn {
					t.Fatal("wireChannel.compressor is nil on protocol 13+ with wire_compress=true")
				}
				if tc.requireCrypt && cipher == "" {
					t.Fatal("WireCipher() is empty with wire_crypt=required")
				}
				if tc.expectPlain && cipher != "" {
					t.Fatalf("WireCipher() = %q with wire_crypt=false, want empty", cipher)
				}
				var compressed string
				if err := sqlConn.QueryRowContext(ctx, "select rdb$get_context('SYSTEM', 'WIRE_COMPRESSED') from rdb$database").Scan(&compressed); err != nil {
					t.Fatalf("WIRE_COMPRESSED query failed on protocol %d: %v", proto, err)
				}
				if compressed != "TRUE" {
					t.Fatalf("WIRE_COMPRESSED = %q, want TRUE", compressed)
				}
			}

			// A result set of several MB across many fetch batches.
			rows, err := sqlConn.QueryContext(ctx, "select rdb$field_name, cast(lpad('', 8000, 'x') as varchar(8000)) from rdb$relation_fields")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			cnt := 0
			pad := strings.Repeat("x", 8000)
			for rows.Next() {
				var name, s string
				if err := rows.Scan(&name, &s); err != nil {
					t.Fatal(err)
				}
				if s != pad {
					t.Fatalf("row %d: varchar mismatch, len %d", cnt, len(s))
				}
				cnt++
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if err := rows.Close(); err != nil {
				t.Fatalf("rows.Close: %v", err)
			}
			if cnt < 100 {
				t.Fatalf("only %d rows", cnt)
			}

			// BLOB round-trip > 64 KiB mixing incompressible random bytes (stored
			// DEFLATE blocks) and repetitive data.
			blob := make([]byte, 128<<10)
			rand.New(rand.NewSource(7)).Read(blob[:64<<10])
			copy(blob[64<<10:], bytes.Repeat([]byte("0123456789abcdef"), 4<<10))
			blob[1000] = 0xff
			if _, err := sqlConn.ExecContext(ctx, "recreate table wc_blob (b blob sub_type 0)"); err != nil {
				t.Fatal(err)
			}
			if _, err := sqlConn.ExecContext(ctx, "insert into wc_blob (b) values (?)", blob); err != nil {
				t.Fatal(err)
			}
			var got []byte
			if err := sqlConn.QueryRowContext(ctx, "select b from wc_blob").Scan(&got); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, blob) {
				t.Fatalf("blob mismatch: got %d bytes, want %d", len(got), len(blob))
			}
		})
	}
}

func readXDRField(r io.Reader) ([]byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint32(lenBuf[:]))
	pad := (4 - n%4) % 4
	out := make([]byte, 4+n+pad)
	copy(out[:4], lenBuf[:])
	if _, err := io.ReadFull(r, out[4:]); err != nil {
		return nil, err
	}
	return out, nil
}

// startCompressFlipProxy listens on 127.0.0.1:0, forwards to upstream, and when
// flipBit is true sets pflag_compress on protocol 13+ descriptors inside the
// client's plaintext op_connect packet. stop closes the listener and any active
// proxied sockets so it cannot hang if a client leaks a connection.
func startCompressFlipProxy(t *testing.T, upstream string, flipBit bool) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	closed := false
	active := make(map[net.Conn]struct{})
	track := func(c net.Conn) bool {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			_ = c.Close()
			return false
		}
		active[c] = struct{}{}
		return true
	}
	untrack := func(c net.Conn) {
		mu.Lock()
		delete(active, c)
		mu.Unlock()
		_ = c.Close()
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			cli, err := ln.Accept()
			if err != nil {
				return
			}
			if !track(cli) {
				continue
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer untrack(c)
				_ = c.SetDeadline(time.Now().Add(30 * time.Second))
				srv, err := net.DialTimeout("tcp", upstream, 10*time.Second)
				if err != nil {
					return
				}
				if !track(srv) {
					return
				}
				defer untrack(srv)
				_ = srv.SetDeadline(time.Now().Add(30 * time.Second))

				var hdr [16]byte
				if _, err := io.ReadFull(c, hdr[:]); err != nil {
					return
				}
				dbXDR, err := readXDRField(c)
				if err != nil {
					return
				}
				var cntBuf [4]byte
				if _, err := io.ReadFull(c, cntBuf[:]); err != nil {
					return
				}
				count := int(binary.BigEndian.Uint32(cntBuf[:]))
				uidXDR, err := readXDRField(c)
				if err != nil {
					return
				}
				protos := make([]byte, count*20)
				if _, err := io.ReadFull(c, protos); err != nil {
					return
				}
				if flipBit {
					for i := 0; i < count; i++ {
						off := i * 20
						if protos[off+3] >= PROTOCOL_VERSION13 {
							maxField := binary.BigEndian.Uint32(protos[off+12 : off+16])
							binary.BigEndian.PutUint32(protos[off+12:off+16], maxField|uint32(pflag_compress))
						}
					}
				}
				for _, chunk := range [][]byte{hdr[:], dbXDR, cntBuf[:], uidXDR, protos} {
					if _, err := srv.Write(chunk); err != nil {
						return
					}
				}

				var copyWG sync.WaitGroup
				copyWG.Add(2)
				go func() { defer copyWG.Done(); _, _ = io.Copy(srv, c); _ = srv.Close() }()
				go func() { defer copyWG.Done(); _, _ = io.Copy(c, srv); _ = c.Close() }()
				copyWG.Wait()
			}(cli)
		}
	}()
	return ln.Addr().String(), func() {
		_ = ln.Close()
		mu.Lock()
		closed = true
		for c := range active {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	}
}

// TestWireCompressMITMUnsolicitedRefusedLive verifies against a real Firebird 3+
// server that an active MITM flipping pflag_compress in the plaintext op_connect
// cannot force compression onto a wire_compress=false&wire_crypt=required client.
func TestWireCompressMITMUnsolicitedRefusedLive(t *testing.T) {
	requireServerVersion(t, 3, 0)

	file, dsn, err := CreateTestDatabase("test_wire_compress_mitm_")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(file) })

	upstream := testServerAddr()

	t.Run("control_no_flip", func(t *testing.T) {
		proxyAddr, stop := startCompressFlipProxy(t, upstream, false)
		defer stop()

		proxyDSN := strings.Replace(dsn, upstream, proxyAddr, 1) +
			"?wire_compress=false&wire_crypt=required&auth_plugin_list=Srp256,Srp"
		db, err := sql.Open("firebirdsql", proxyDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		db.SetMaxOpenConns(1)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		sqlConn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("control connect failed: %v", err)
		}
		defer sqlConn.Close()

		var cipher string
		var compressedOn bool
		if err := sqlConn.Raw(func(dc any) error {
			fc := dc.(*firebirdsqlConn)
			cipher = fc.WireCipher()
			compressedOn = fc.wp.conn.compressor != nil
			return nil
		}); err != nil {
			t.Fatalf("Raw: %v", err)
		}
		if compressedOn {
			t.Fatal("compressor unexpectedly enabled on wire_compress=false")
		}
		if cipher == "" {
			t.Fatal("WireCipher() is empty with wire_crypt=required")
		}
		var compressed string
		if err := sqlConn.QueryRowContext(ctx, "select rdb$get_context('SYSTEM', 'WIRE_COMPRESSED') from rdb$database").Scan(&compressed); err != nil {
			t.Fatalf("WIRE_COMPRESSED query failed: %v", err)
		}
		if compressed != "FALSE" {
			t.Fatalf("WIRE_COMPRESSED = %q, want FALSE", compressed)
		}
	})

	t.Run("mitm_flip_refused", func(t *testing.T) {
		proxyAddr, stop := startCompressFlipProxy(t, upstream, true)
		defer stop()

		proxyDSN := strings.Replace(dsn, upstream, proxyAddr, 1) +
			"?wire_compress=false&wire_crypt=required&auth_plugin_list=Srp256,Srp"
		db, err := sql.Open("firebirdsql", proxyDSN)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		sqlConn, err := db.Conn(ctx)
		if err == nil {
			sqlConn.Close()
			t.Fatal("MITM unsolicited pflag_compress connection succeeded, want refusal")
		}
		if !errors.Is(err, errUnsolicitedWireCompress) {
			t.Fatalf("got err=%v, want errUnsolicitedWireCompress", err)
		}
		if errors.Is(err, driver.ErrBadConn) {
			t.Fatalf("connect error must not wrap driver.ErrBadConn: %v", err)
		}
	})
}
