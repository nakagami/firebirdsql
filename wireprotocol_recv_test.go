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
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

// scriptedWire returns a wireProtocol whose peer writes script and then
// closes the connection (or, if keepOpen, leaves it open and silent).
func scriptedWire(t *testing.T, script []byte, keepOpen bool) *wireProtocol {
	t.Helper()
	client, server := net.Pipe()
	go func() {
		server.Write(script)
		if !keepOpen {
			server.Close()
		}
	}()
	t.Cleanup(func() { client.Close(); server.Close() })
	wc, err := newWireChannel(client)
	if err != nil {
		t.Fatal(err)
	}
	return &wireProtocol{buf: make([]byte, 0, BUFFER_LEN), conn: wc}
}

func wireInts(vs ...int32) []byte {
	var b []byte
	for _, v := range vs {
		b = append(b, bint32_to_bytes(v)...)
	}
	return b
}

// op_response, handle, object id (8 bytes), no data, empty status vector.
var okResponse = wireInts(op_response, 0, 0, 0, 0, isc_arg_end)

func TestOpResponseDummyThenEOF(t *testing.T) {
	p := scriptedWire(t, wireInts(op_dummy), false)
	if _, _, _, err := p.opResponse(); !errors.Is(err, io.EOF) {
		t.Fatalf("want io.EOF, got %v", err)
	}
}

func TestOpResponseLazyThenEOF(t *testing.T) {
	p := scriptedWire(t, okResponse, false)
	p.lazyResponseCount = 1
	if _, _, _, err := p.opResponse(); !errors.Is(err, io.EOF) {
		t.Fatalf("want io.EOF, got %v", err)
	}
}

func TestOpResponseLazyTruncated(t *testing.T) {
	p := scriptedWire(t, wireInts(op_response, 0, 0), false)
	p.lazyResponseCount = 1
	if _, _, _, err := p.opResponse(); !errors.Is(err, io.EOF) {
		t.Fatalf("want io.EOF, got %v", err)
	}
}

// exec() relies on errors.Is(err, os.ErrDeadlineExceeded) to fall back to
// cancelAndDrain; a pending lazy response must not hide the deadline error.
func TestOpResponseLazyThenDeadline(t *testing.T) {
	p := scriptedWire(t, okResponse, true)
	p.lazyResponseCount = 1
	p.conn.SetDeadline(time.Now().Add(200 * time.Millisecond))
	if _, _, _, err := p.opResponse(); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("want os.ErrDeadlineExceeded, got %v", err)
	}
}

// A teardown read timing out behind a pending lazy response must still mark
// the wire desynced, or the connection goes back to the pool owing a response.
func TestOpResponseTimeoutLazyMarksDesynced(t *testing.T) {
	p := scriptedWire(t, okResponse, true)
	p.lazyResponseCount = 1
	if _, _, _, err := p.opResponseTimeout(200 * time.Millisecond); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("want os.ErrDeadlineExceeded, got %v", err)
	}
	if !p.desynced.Load() {
		t.Fatal("wire not marked desynced")
	}
}

// A lazy (deferred) response carrying an error is skipped, and the real
// response that follows is still read correctly.
func TestOpResponseLazyErrorSkipped(t *testing.T) {
	lazyErr := wireInts(op_response, 0, 0, 0, 0, isc_arg_gds, 335544569, isc_arg_end)
	ok := wireInts(op_response, 7, 0, 0, 0, isc_arg_end)
	p := scriptedWire(t, append(lazyErr, ok...), false)
	p.lazyResponseCount = 1
	h, _, _, err := p.opResponse()
	if err != nil || h != 7 || p.lazyResponseCount != 0 {
		t.Fatalf("got h=%d err=%v lazy=%d", h, err, p.lazyResponseCount)
	}
}

func TestOpSqlResponseLazyThenEOF(t *testing.T) {
	p := scriptedWire(t, okResponse, false)
	p.lazyResponseCount = 1
	if _, err := p.opSqlResponse(nil); !errors.Is(err, io.EOF) {
		t.Fatalf("want io.EOF, got %v", err)
	}
}

func TestOpFetchResponseLazyThenEOF(t *testing.T) {
	p := scriptedWire(t, okResponse, false)
	p.lazyResponseCount = 1
	if _, _, err := p.opFetchResponse(0, 0, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("want io.EOF, got %v", err)
	}
}
