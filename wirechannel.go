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
	"bufio"
	"compress/zlib"
	"crypto/rc4"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/nakagami/chacha20"
	//"unsafe"
)

type wireChannel struct {
	conn           net.Conn
	reader         *bufio.Reader
	writer         *bufio.Writer
	plugin         string
	rc4reader      *rc4.Cipher
	rc4writer      *rc4.Cipher
	chacha20reader *chacha20.Cipher
	chacha20writer *chacha20.Cipher
	compressor     *zlib.Writer
	decompressor   io.ReadCloser
	compressedOut  bool // data written to compressor since the last Flush
}

func newWireChannel(conn net.Conn) (wireChannel, error) {
	return wireChannel{
		conn:   conn,
		reader: bufio.NewReader(conn),
		writer: bufio.NewWriter(conn),
	}, nil
}

func (c *wireChannel) setCryptKey(plugin string, sessionKey []byte, nonce []byte) (err error) {
	c.plugin = plugin
	switch plugin {
	case "ChaCha64", "ChaCha":
		digest := sha256.New()
		digest.Write(sessionKey)
		key := digest.Sum(nil)
		c.chacha20reader, err = chacha20.NewCipher(key, nonce, 0)
		if err != nil {
			return
		}
		c.chacha20writer, err = chacha20.NewCipher(key, nonce, 0)
	case "Arc4":
		c.rc4reader, err = rc4.NewCipher(sessionKey)
		if err != nil {
			return
		}
		c.rc4writer, err = rc4.NewCipher(sessionKey)
	default:
		err = fmt.Errorf("Unknown wire encrypto plugin name:%s", plugin)
	}

	return
}

// enableCompression switches the channel to zlib compression. Call it once the
// whole accept packet has been read: the server sends op_accept, op_cond_accept
// and op_accept_data uncompressed and compresses only what follows. The
// decompressor is created on the first Read, because zlib.NewReader reads the
// stream header at once and the server may not send anything until the client
// has sent its next packet. Compression sits inside wire encryption: packets
// are compressed and then encrypted on the way out, decrypted and then
// decompressed on the way in.
func (c *wireChannel) enableCompression() {
	c.compressor = zlib.NewWriter(cryptWriter{c})
}

func (c *wireChannel) Read(buf []byte) (n int, err error) {
	if c.compressor != nil {
		if c.decompressor == nil {
			if c.decompressor, err = zlib.NewReader(cryptReader{c}); err != nil {
				c.decompressor = nil
				return 0, err
			}
		}
		return c.decompressor.Read(buf)
	}
	return c.rawRead(buf)
}

// rawRead reads from the connection, decrypting when wire crypt is on.
func (c *wireChannel) rawRead(buf []byte) (n int, err error) {
	if c.plugin != "" {
		src := make([]byte, len(buf))
		n, err = c.reader.Read(src)
		c.decrypt(buf[:n], src[:n])
		return
	}
	return c.reader.Read(buf)
}

func (c *wireChannel) decrypt(dst, src []byte) {
	switch c.plugin {
	case "ChaCha64", "ChaCha":
		c.chacha20reader.XORKeyStream(dst, src)
	case "Arc4":
		c.rc4reader.XORKeyStream(dst, src)
	}
}

// cryptReader is the decrypting byte source of the decompressor. It is an
// io.ByteReader, so flate reads exactly the bytes it needs instead of
// buffering ahead of the point where wire crypt is switched on.
type cryptReader struct{ c *wireChannel }

func (r cryptReader) Read(buf []byte) (int, error) { return r.c.rawRead(buf) }

func (r cryptReader) ReadByte() (byte, error) {
	b, err := r.c.reader.ReadByte()
	if err != nil || r.c.plugin == "" {
		return b, err
	}
	var out [1]byte
	r.c.decrypt(out[:], []byte{b})
	return out[0], nil
}

// cryptWriter is the encrypting sink of the compressor.
type cryptWriter struct{ c *wireChannel }

func (w cryptWriter) Write(buf []byte) (int, error) { return w.c.rawWrite(buf) }

func (c *wireChannel) Write(buf []byte) (n int, err error) {
	if c.compressor != nil {
		if len(buf) == 0 {
			return 0, nil
		}
		c.compressedOut = true
		return c.compressor.Write(buf)
	}
	return c.rawWrite(buf)
}

// rawWrite writes to the connection buffer, encrypting when wire crypt is on.
func (c *wireChannel) rawWrite(buf []byte) (n int, err error) {
	if c.plugin != "" {
		dst := make([]byte, len(buf))
		switch c.plugin {
		case "ChaCha64", "ChaCha":
			c.chacha20writer.XORKeyStream(dst, buf)
		case "Arc4":
			c.rc4writer.XORKeyStream(dst, buf)
		}
		written := 0
		for written < len(buf) {
			n, err = c.writer.Write(dst[written:])
			if err != nil {
				return
			}
			written += n
		}
		n = written
	} else {
		n, err = c.writer.Write(buf)
	}
	return
}

// Flush ends the packet. With compression on, the zlib stream is sync-flushed
// first (Z_SYNC_FLUSH), so the server can inflate everything sent so far. A
// flush with nothing written must send nothing: an empty sync block inflates
// to no bytes, and a Firebird server that reads it blocks waiting for the rest
// of a packet that never comes.
func (c *wireChannel) Flush() error {
	if c.compressor != nil && c.compressedOut {
		c.compressedOut = false
		if err := c.compressor.Flush(); err != nil {
			return err
		}
	}
	return c.writer.Flush()
}

func (c *wireChannel) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *wireChannel) Close() error {
	return c.conn.Close()
}
