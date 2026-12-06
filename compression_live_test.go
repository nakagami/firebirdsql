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
	"bufio"
	"bytes"
	"database/sql"
	"io"
	"os"
	"strings"
	"testing"
)

// TestWireCompressLive connects with wire_compress=true and runs queries whose
// replies span several packets, with and without wire encryption.
func TestWireCompressLive(t *testing.T) {
	file, dsn, err := CreateTestDatabase("test_wire_compress_")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(file) })

	for _, opts := range []string{
		"wire_compress=true",
		"wire_compress=true&wire_crypt=false",
		"wire_compress=true&auth_plugin_name=Srp",
		"wire_compress=true&auth_plugin_name=Legacy_Auth&wire_crypt=false",
	} {
		t.Run(opts, func(t *testing.T) {
			conn, err := sql.Open("firebirdsql", dsn+"?"+opts)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()

			var n int
			if err := conn.QueryRow("select count(*) from rdb$relations").Scan(&n); err != nil {
				t.Fatalf("connect/query: %v", err)
			}
			if n == 0 {
				t.Fatal("rdb$relations is empty")
			}
			// Firebird 3+ reports whether the server compresses the connection;
			// protocols below 13 (Firebird 2.5) don't compress at all.
			var compressed string
			if err := conn.QueryRow("select rdb$get_context('SYSTEM', 'WIRE_COMPRESSED') from rdb$database").Scan(&compressed); err == nil && compressed != "TRUE" {
				t.Fatalf("WIRE_COMPRESSED = %q, want TRUE", compressed)
			}

			// a result set of several MB, many fetch batches
			rows, err := conn.Query("select rdb$field_name, cast(lpad('', 8000, 'x') as varchar(8000)) from rdb$relation_fields")
			if err != nil {
				t.Fatal(err)
			}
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
			rows.Close()
			if cnt < 100 {
				t.Fatalf("only %d rows", cnt)
			}

			// blob round-trip, both directions > 64 KiB
			blob := bytes.Repeat([]byte("0123456789abcdef"), 1<<13) // 128 KiB
			blob[1000] = 0xff
			if _, err := conn.Exec("recreate table wc_blob (b blob sub_type 0)"); err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Exec("insert into wc_blob (b) values (?)", blob); err != nil {
				t.Fatal(err)
			}
			var got []byte
			if err := conn.QueryRow("select b from wc_blob").Scan(&got); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, blob) {
				t.Fatalf("blob mismatch: got %d bytes", len(got))
			}
		})
	}
}

// TestWireCompressFlush checks the channel's write side: each Flush ends the
// packet with a sync flush the reader can decode at once, and a Flush with
// nothing written sends no bytes (an empty sync block stalls the server).
func TestWireCompressFlush(t *testing.T) {
	var wire bytes.Buffer
	c := wireChannel{writer: bufio.NewWriter(&wire)}
	c.enableCompression()

	r := wireChannel{reader: bufio.NewReader(&wire)}
	r.enableCompression()

	for _, pkt := range [][]byte{[]byte("first packet"), []byte("second")} {
		if _, err := c.Write(pkt); err != nil {
			t.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		n := wire.Len()
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		if wire.Len() != n {
			t.Fatalf("empty Flush wrote %d bytes", wire.Len()-n)
		}
		got := make([]byte, len(pkt))
		if _, err := io.ReadFull(&r, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, pkt) {
			t.Fatalf("got %q, want %q", got, pkt)
		}
	}
}
