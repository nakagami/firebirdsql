package firebirdsql

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"crypto/rc4"
	"crypto/sha256"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nakagami/chacha20"
)

func TestCompressionRoundtrip(t *testing.T) {
	// Test that data compressed by zlib.Writer can be decompressed by zlib.Reader
	original := []byte("Hello, Firebird wire protocol compression!")

	var compressed bytes.Buffer
	w := zlib.NewWriter(&compressed)
	_, err := w.Write(original)
	if err != nil {
		t.Fatalf("Failed to compress: %v", err)
	}
	err = w.Close()
	if err != nil {
		t.Fatalf("Failed to close writer: %v", err)
	}

	r, err := zlib.NewReader(&compressed)
	if err != nil {
		t.Fatalf("Failed to create reader: %v", err)
	}
	decompressed, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("Failed to decompress: %v", err)
	}
	r.Close()

	if !bytes.Equal(original, decompressed) {
		t.Errorf("Decompressed data doesn't match original.\nOriginal: %s\nDecompressed: %s", original, decompressed)
	}
}

func TestStreamingCompression(t *testing.T) {
	// Test that streaming compression works across multiple messages
	messages := [][]byte{
		[]byte("first message"),
		[]byte("second message"),
		[]byte("third message with more data"),
	}

	var compressed bytes.Buffer
	w := zlib.NewWriter(&compressed)

	for _, msg := range messages {
		w.Write(msg)
		w.Flush()
	}

	r, _ := zlib.NewReader(&compressed)
	var recovered [][]byte

	for _, msg := range messages {
		decompressed := make([]byte, len(msg))
		n, err := io.ReadFull(r, decompressed)
		if err != nil {
			t.Fatalf("Failed to decompress message: %v", err)
		}
		recovered = append(recovered, decompressed[:n])
	}
	r.Close()

	if len(recovered) != len(messages) {
		t.Errorf("Expected %d messages, got %d", len(messages), len(recovered))
	}

	for i, msg := range messages {
		if !bytes.Equal(msg, recovered[i]) {
			t.Errorf("Message %d doesn't match.\nExpected: %s\nGot: %s", i, msg, recovered[i])
		}
	}
}

func TestPflagCompressDetection(t *testing.T) {
	// Test that pflag_compress flag is correctly detected and stripped
	acceptType := ptype_lazy_send | pflag_compress // 5 | 0x100 = 0x105

	if (acceptType & pflag_compress) == 0 {
		t.Error("pflag_compress should be detected")
	}

	stripped := acceptType & ptype_MASK
	if stripped != ptype_lazy_send {
		t.Errorf("Expected %d after stripping, got %d", ptype_lazy_send, stripped)
	}
}

func TestPflagCompressNotSet(t *testing.T) {
	// Test that missing pflag_compress is correctly detected
	acceptType := ptype_lazy_send // 5

	if (acceptType & pflag_compress) != 0 {
		t.Error("pflag_compress should not be detected")
	}
}

func TestLargeDataCompression(t *testing.T) {
	// Test compression with larger data payloads
	// Simulate a large query result
	original := bytes.Repeat([]byte("A"), 100000)

	var compressed bytes.Buffer
	w := zlib.NewWriter(&compressed)
	w.Write(original)
	w.Close()

	// Compressed size should be significantly smaller for repetitive data
	if compressed.Len() >= len(original) {
		t.Errorf("Compression didn't reduce size for repetitive data. Original: %d, Compressed: %d",
			len(original), compressed.Len())
	}

	r, _ := zlib.NewReader(&compressed)
	decompressed, _ := io.ReadAll(r)
	r.Close()

	if !bytes.Equal(original, decompressed) {
		t.Error("Large data decompression failed")
	}
}

func TestDSNWireCompressParameter(t *testing.T) {
	// Test that wire_compress parameter is correctly parsed from DSN
	testDSNs := []struct {
		dsn          string
		wireCompress string
	}{
		{"user:password@localhost/dbname", "false"},
		{"user:password@localhost/dbname?wire_compress=true", "true"},
		{"user:password@localhost/dbname?wire_compress=false", "false"},
		{"user:password@localhost/dbname?wire_crypt=true&wire_compress=true", "true"},
	}

	for _, d := range testDSNs {
		dsn, err := parseDSN(d.dsn)
		if err != nil {
			t.Fatalf("Failed to parse DSN %s: %v", d.dsn, err)
		}
		if dsn.options["wire_compress"] != d.wireCompress {
			t.Errorf("DSN %s: expected wire_compress=%s, got %s",
				d.dsn, d.wireCompress, dsn.options["wire_compress"])
		}
	}
}

// TestWireCompressFlush checks the channel's write side: each Flush ends the
// packet with a sync flush the reader can decode at once, an initial or empty
// Flush or zero-length Write sends no bytes (an empty sync block stalls the
// server), and enabling wire encryption mid-stream layers compression inside
// the cipher.
func TestWireCompressFlush(t *testing.T) {
	t.Run("plain_and_zero_writes", func(t *testing.T) {
		var wire bytes.Buffer
		c := wireChannel{writer: bufio.NewWriter(&wire)}
		c.enableCompression()

		r := wireChannel{reader: bufio.NewReader(&wire)}
		r.enableCompression()

		// Initial Flush before any Write must emit nothing.
		if err := c.Flush(); err != nil {
			t.Fatalf("initial Flush: %v", err)
		}
		if wire.Len() != 0 {
			t.Fatalf("initial Flush wrote %d bytes, want 0", wire.Len())
		}

		// Zero-length Writes followed by Flush must emit nothing.
		for _, empty := range [][]byte{nil, {}} {
			n, err := c.Write(empty)
			if err != nil || n != 0 {
				t.Fatalf("Write(%#v) = (%d, %v), want (0, nil)", empty, n, err)
			}
			if err := c.Flush(); err != nil {
				t.Fatalf("Flush after empty Write: %v", err)
			}
			if wire.Len() != 0 {
				t.Fatalf("empty Write+Flush wrote %d bytes, want 0", wire.Len())
			}
		}

		for _, pkt := range [][]byte{[]byte("first packet"), []byte("second")} {
			if _, err := c.Write(pkt); err != nil {
				t.Fatal(err)
			}
			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}
			before := wire.Len()
			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}
			if wire.Len() != before {
				t.Fatalf("empty Flush wrote %d bytes", wire.Len()-before)
			}
			// Zero-length Write after a real packet must also emit nothing on Flush.
			if _, err := c.Write([]byte{}); err != nil {
				t.Fatal(err)
			}
			if err := c.Flush(); err != nil {
				t.Fatal(err)
			}
			if wire.Len() != before {
				t.Fatalf("zero-length Write+Flush after packet wrote %d bytes", wire.Len()-before)
			}

			got := make([]byte, len(pkt))
			if _, err := io.ReadFull(&r, got); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, pkt) {
				t.Fatalf("got %q, want %q", got, pkt)
			}
		}
	})

	t.Run("mid_stream_setCryptKey", func(t *testing.T) {
		sessionKey := bytes.Repeat([]byte{0x42}, 32)
		for _, tc := range []struct {
			plugin string
			nonce  []byte
		}{
			{"ChaCha64", []byte("12345678")},
			{"Arc4", nil},
		} {
			t.Run(tc.plugin, func(t *testing.T) {
				var wire bytes.Buffer
				w := wireChannel{writer: bufio.NewWriter(&wire)}
				w.enableCompression()
				r := wireChannel{reader: bufio.NewReader(&wire)}
				r.enableCompression()

				// Pre-crypt compressed packet.
				pre := []byte("pre-crypt handshake reply")
				if _, err := w.Write(pre); err != nil {
					t.Fatal(err)
				}
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
				gotPre := make([]byte, len(pre))
				if _, err := io.ReadFull(&r, gotPre); err != nil {
					t.Fatalf("read pre-crypt: %v", err)
				}
				if !bytes.Equal(gotPre, pre) {
					t.Fatalf("pre-crypt got %q, want %q", gotPre, pre)
				}

				// Arm cipher mid-stream on both ends.
				if err := w.setCryptKey(tc.plugin, sessionKey, tc.nonce); err != nil {
					t.Fatalf("writer setCryptKey: %v", err)
				}
				if err := r.setCryptKey(tc.plugin, sessionKey, tc.nonce); err != nil {
					t.Fatalf("reader setCryptKey: %v", err)
				}

				// Post-crypt compressed+encrypted packet.
				post := []byte("post-crypt secret payload 0123456789")
				encStart := wire.Len()
				if _, err := w.Write(post); err != nil {
					t.Fatal(err)
				}
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
				onWire := wire.Bytes()[encStart:]
				// Encrypted deflate sync trailer must not appear in plaintext.
				if bytes.HasSuffix(onWire, []byte{0x00, 0x00, 0xff, 0xff}) {
					t.Fatalf("%s: post-crypt wire bytes end with plaintext Z_SYNC_FLUSH marker %x", tc.plugin, onWire)
				}
				gotPost := make([]byte, len(post))
				if _, err := io.ReadFull(&r, gotPost); err != nil {
					t.Fatalf("read post-crypt: %v", err)
				}
				if !bytes.Equal(gotPost, post) {
					t.Fatalf("post-crypt got %q, want %q", gotPost, post)
				}
			})
		}
	})
}

func acceptFrameWithType(opcode, protoVer, acceptType int32) *acceptFrame {
	var f acceptFrame
	f.int32(opcode)
	f.int32(protoVer)
	f.int32(1) // arch
	f.int32(acceptType)
	return &f
}

func TestWireCompressRefusesUnsolicited(t *testing.T) {
	for _, tc := range []struct {
		name      string
		opcode    int32
		emptyData bool
		options   map[string]string
	}{
		{"op_accept/wire_compress_false", op_accept, false, map[string]string{
			"auth_plugin_name": "Srp256", "auth_plugin_list": defaultAuthPlugins,
			"wire_crypt": "false", "wire_compress": "false",
		}},
		{"op_accept_data/wire_compress_false", op_accept_data, false, map[string]string{
			"auth_plugin_name": "Srp256", "auth_plugin_list": defaultAuthPlugins,
			"wire_crypt": "true", "wire_crypt_plugin": defaultWireCryptPlugins, "wire_compress": "false",
		}},
		{"op_cond_accept/wire_compress_false", op_cond_accept, false, map[string]string{
			"auth_plugin_name": "Srp256", "auth_plugin_list": defaultAuthPlugins,
			"wire_crypt": "required", "wire_crypt_plugin": defaultWireCryptPlugins, "wire_compress": "false",
		}},
		{"op_cond_accept/empty_auth_data", op_cond_accept, true, map[string]string{
			"auth_plugin_name": "Srp256", "auth_plugin_list": defaultAuthPlugins,
			"wire_crypt": "required", "wire_crypt_plugin": defaultWireCryptPlugins, "wire_compress": "false",
		}},
		{"op_cond_accept/service_manager_options", op_cond_accept, false, map[string]string{
			"auth_plugin_name": "Srp256", "auth_plugin_list": defaultAuthPlugins,
			"wire_crypt": "true", "wire_crypt_plugin": defaultWireCryptPlugins,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := acceptFrameWithType(tc.opcode, PROTOCOL_VERSION13, ptype_lazy_send|pflag_compress)
			if tc.opcode == op_accept_data || tc.opcode == op_cond_accept {
				if tc.emptyData {
					f.blob(nil)
				} else {
					f.blob(srpServerData(64, 64))
				}
				f.blob([]byte("Srp256"))
				f.int32(0)
				f.blob(nil)
			}
			var written bytes.Buffer
			p := &wireProtocol{
				conn: wireChannel{
					reader: bufio.NewReader(bytes.NewReader(f.bytes())),
					writer: bufio.NewWriter(&written),
				},
			}
			clientPublic, clientSecret, err := getClientSeed()
			if err != nil {
				t.Fatalf("getClientSeed: %v", err)
			}
			err = p._parse_connect_response("SYSDBA", "masterkey", tc.options, clientPublic, clientSecret)
			if !errors.Is(err, errUnsolicitedWireCompress) {
				t.Fatalf("got err=%v, want errUnsolicitedWireCompress", err)
			}
			if errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("connect error must not wrap driver.ErrBadConn: %v", err)
			}
			if p.conn.compressor != nil {
				t.Fatal("compressor must remain nil after refusal")
			}
			if written.Len() != 0 {
				t.Fatalf("wrote %d bytes on refused handshake, want 0", written.Len())
			}
		})
	}
}

func TestWireCompressRefusesProtocolBelow13(t *testing.T) {
	for _, opcode := range []int32{op_accept, op_cond_accept} {
		t.Run(opcodeName(opcode), func(t *testing.T) {
			f := acceptFrameWithType(opcode, PROTOCOL_VERSION13-1, ptype_lazy_send|pflag_compress)
			if opcode == op_cond_accept {
				f.blob(nil)
				f.blob([]byte("Legacy_Auth"))
				f.int32(0)
				f.blob(nil)
			}
			var written bytes.Buffer
			p := &wireProtocol{
				conn: wireChannel{
					reader: bufio.NewReader(bytes.NewReader(f.bytes())),
					writer: bufio.NewWriter(&written),
				},
			}
			opts := testConnectOptions()
			opts["wire_crypt"] = "false"
			opts["wire_compress"] = "true"
			clientPublic, clientSecret, err := getClientSeed()
			if err != nil {
				t.Fatalf("getClientSeed: %v", err)
			}
			err = p._parse_connect_response("SYSDBA", "masterkey", opts, clientPublic, clientSecret)
			if !errors.Is(err, errWireCompressUnsupportedProtocol) {
				t.Fatalf("got err=%v, want errWireCompressUnsupportedProtocol", err)
			}
			if errors.Is(err, driver.ErrBadConn) {
				t.Fatalf("connect error must not wrap driver.ErrBadConn: %v", err)
			}
			if p.conn.compressor != nil {
				t.Fatal("compressor must remain nil after refusal")
			}
			if written.Len() != 0 {
				t.Fatalf("wrote %d bytes on refused handshake, want 0", written.Len())
			}
		})
	}
}

func TestWireCompressNonFirebirdPeerReportsProtocolError(t *testing.T) {
	// Bytes 12..15 of "HTTP/1.1 200 OK\r\n" are " OK\r" (0x204f4b0d), whose
	// 0x100 bit matches pflag_compress. The invalid opcode must be rejected as
	// a protocol error rather than an unsolicited compression flag.
	p := testProtocol([]byte("HTTP/1.1 200 OK\r\n"))
	opts := testConnectOptions()
	opts["wire_compress"] = "false"
	clientPublic, clientSecret, err := getClientSeed()
	if err != nil {
		t.Fatal(err)
	}
	err = p._parse_connect_response("SYSDBA", "masterkey", opts, clientPublic, clientSecret)
	if err == nil {
		t.Fatal("expected protocol error for HTTP response, got nil")
	}
	if errors.Is(err, errUnsolicitedWireCompress) || errors.Is(err, errWireCompressUnsupportedProtocol) {
		t.Fatalf("non-Firebird peer returned compression error %v, want protocol error", err)
	}
	if !strings.Contains(err.Error(), "protocol error") {
		t.Fatalf("got err=%v, want protocol error", err)
	}
}

func opcodeName(op int32) string {
	switch op {
	case op_accept:
		return "op_accept"
	case op_accept_data:
		return "op_accept_data"
	case op_cond_accept:
		return "op_cond_accept"
	default:
		return "unknown"
	}
}

// independentPeerChannel implements server-side zlib + cipher layering
// independently of wireChannel so a shared bug cannot cancel out in tests.
type independentPeerChannel struct {
	conn       net.Conn
	r          *bufio.Reader
	w          *bufio.Writer
	zw         *zlib.Writer
	zr         io.ReadCloser
	readXOR    func(dst, src []byte)
	writeXOR   func(dst, src []byte)
	compressed bool
}

func newIndependentPeer(c net.Conn) *independentPeerChannel {
	return &independentPeerChannel{
		conn: c,
		r:    bufio.NewReader(c),
		w:    bufio.NewWriter(c),
	}
}

func (p *independentPeerChannel) Read(b []byte) (int, error) {
	if !p.compressed {
		return p.rawRead(b)
	}
	if p.zr == nil {
		var err error
		p.zr, err = zlib.NewReader(peerByteReader{p})
		if err != nil {
			return 0, err
		}
	}
	return p.zr.Read(b)
}

func (p *independentPeerChannel) rawRead(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 && p.readXOR != nil {
		p.readXOR(b[:n], b[:n])
	}
	return n, err
}

type peerByteReader struct{ p *independentPeerChannel }

func (r peerByteReader) Read(b []byte) (int, error) { return r.p.rawRead(b) }
func (r peerByteReader) ReadByte() (byte, error) {
	b, err := r.p.r.ReadByte()
	if err != nil || r.p.readXOR == nil {
		return b, err
	}
	var out [1]byte
	in := [1]byte{b}
	r.p.readXOR(out[:], in[:])
	return out[0], nil
}

type peerRawWriter struct{ p *independentPeerChannel }

func (w peerRawWriter) Write(b []byte) (int, error) {
	if w.p.writeXOR == nil {
		return w.p.w.Write(b)
	}
	enc := make([]byte, len(b))
	w.p.writeXOR(enc, b)
	return w.p.w.Write(enc)
}

func (p *independentPeerChannel) enableCompression() {
	p.compressed = true
	p.zw = zlib.NewWriter(peerRawWriter{p})
}

func (p *independentPeerChannel) armCipher(plugin string, sessionKey, nonce []byte) error {
	switch plugin {
	case "ChaCha64":
		sum := sha256.Sum256(sessionKey)
		rc, err := chacha20.NewCipher(sum[:], nonce, 0)
		if err != nil {
			return err
		}
		wc, err := chacha20.NewCipher(sum[:], nonce, 0)
		if err != nil {
			return err
		}
		p.readXOR = rc.XORKeyStream
		p.writeXOR = wc.XORKeyStream
	case "Arc4":
		rc, err := rc4.NewCipher(sessionKey)
		if err != nil {
			return err
		}
		wc, err := rc4.NewCipher(sessionKey)
		if err != nil {
			return err
		}
		p.readXOR = rc.XORKeyStream
		p.writeXOR = wc.XORKeyStream
	default:
		return errors.New("unsupported test cipher")
	}
	return nil
}

func (p *independentPeerChannel) writeAndFlush(b []byte) error {
	if p.compressed {
		if _, err := p.zw.Write(b); err != nil {
			return err
		}
		if err := p.zw.Flush(); err != nil {
			return err
		}
		return p.w.Flush()
	}
	if _, err := (peerRawWriter{p}).Write(b); err != nil {
		return err
	}
	return p.w.Flush()
}

func TestWireCompressHandshakeAcceptTypes(t *testing.T) {
	t.Run("plain_op_accept_and_op_accept_data", func(t *testing.T) {
		for _, opcode := range []int32{op_accept, op_accept_data} {
			t.Run(opcodeName(opcode), func(t *testing.T) {
				f := acceptFrameWithType(opcode, PROTOCOL_VERSION13, ptype_lazy_send|pflag_compress)
				if opcode == op_accept_data {
					f.blob(srpServerData(64, 64))
					f.blob([]byte("Srp256"))
					f.int32(0)
					f.blob(nil)
				}
				// Append a compressed op_response right after the uncompressed accept packet.
				var resp acceptFrame
				resp.opResponseFrame(77, nil)
				var zbuf bytes.Buffer
				zw := zlib.NewWriter(&zbuf)
				if _, err := zw.Write(resp.bytes()); err != nil {
					t.Fatal(err)
				}
				if err := zw.Flush(); err != nil {
					t.Fatal(err)
				}

				wire := append(f.bytes(), zbuf.Bytes()...)
				p := testProtocol(wire)
				opts := testConnectOptions()
				opts["wire_crypt"] = "false"
				opts["wire_compress"] = "true"
				clientPublic, clientSecret, err := getClientSeed()
				if err != nil {
					t.Fatal(err)
				}
				if err := p._parse_connect_response("SYSDBA", "masterkey", opts, clientPublic, clientSecret); err != nil {
					t.Fatalf("_parse_connect_response: %v", err)
				}
				if p.conn.compressor == nil {
					t.Fatal("expected compressor to be enabled")
				}
				h, _, _, err := p.opResponse()
				if err != nil {
					t.Fatalf("post-accept compressed opResponse: %v", err)
				}
				if h != 77 {
					t.Fatalf("handle = %d, want 77", h)
				}
			})
		}
	})

	t.Run("other_high_accept_flag_masked_not_compressed", func(t *testing.T) {
		f := acceptFrameWithType(op_accept, PROTOCOL_VERSION13, ptype_lazy_send|pflag_win_sspi_nego)
		p := testProtocol(f.bytes())
		opts := testConnectOptions()
		opts["wire_crypt"] = "false"
		opts["wire_compress"] = "true"
		clientPublic, clientSecret, err := getClientSeed()
		if err != nil {
			t.Fatal(err)
		}
		if err := p._parse_connect_response("SYSDBA", "masterkey", opts, clientPublic, clientSecret); err != nil {
			t.Fatalf("_parse_connect_response: %v", err)
		}
		if p.conn.compressor != nil {
			t.Fatal("pflag_win_sspi_nego must not enable compression")
		}
		if p.acceptType != ptype_lazy_send {
			t.Fatalf("acceptType = %d, want %d", p.acceptType, ptype_lazy_send)
		}
	})

	t.Run("op_cond_accept_with_cipher_over_pipe", func(t *testing.T) {
		for _, tc := range []struct {
			plugin string
			nonce  []byte
		}{
			{"ChaCha64", []byte("12345678")},
			{"Arc4", nil},
		} {
			t.Run(tc.plugin, func(t *testing.T) {
				clientConn, serverConn := net.Pipe()
				defer clientConn.Close()
				defer serverConn.Close()
				_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
				_ = serverConn.SetDeadline(time.Now().Add(5 * time.Second))

				clientPublic, clientSecret, err := getClientSeed()
				if err != nil {
					t.Fatal(err)
				}
				srpData := srpServerData(64, 64)
				// Precompute the exact session key the client will derive.
				tmpP := &wireProtocol{user: "SYSDBA", password: "masterkey", pluginName: "Srp256"}
				_, sessionKey, err := tmpP.srpProof(srpData, clientPublic, clientSecret)
				if err != nil {
					t.Fatal(err)
				}

				serverErr := make(chan error, 1)
				go func() {
					peer := newIndependentPeer(serverConn)
					// 1. Send uncompressed op_cond_accept with pflag_compress.
					acpt := acceptFrameWithType(op_cond_accept, PROTOCOL_VERSION13, ptype_lazy_send|pflag_compress)
					acpt.blob(srpData)
					acpt.blob([]byte("Srp256"))
					acpt.int32(0)
					acpt.blob(nil)
					if err := peer.writeAndFlush(acpt.bytes()); err != nil {
						serverErr <- err
						return
					}
					peer.enableCompression()

					// 2. Read compressed plaintext op_cont_auth.
					op, err := readWireInt32(peer)
					if err != nil {
						serverErr <- err
						return
					}
					if op != op_cont_auth {
						serverErr <- errors.New("expected op_cont_auth")
						return
					}
					for i := 0; i < 4; i++ {
						if _, err := readWireBlob(peer); err != nil {
							serverErr <- err
							return
						}
					}

					// 3. Send compressed plaintext op_response advertising cipher.
					var nonceArg [][]byte
					if tc.plugin == "ChaCha64" {
						nonceArg = append(nonceArg, append([]byte("ChaCha64\x00"), tc.nonce...))
					}
					var authResp acceptFrame
					authResp.opResponseFrame(0, cryptBuf(tc.plugin, nonceArg...))
					if err := peer.writeAndFlush(authResp.bytes()); err != nil {
						serverErr <- err
						return
					}

					// 4. Read compressed plaintext op_crypt.
					op, err = readWireInt32(peer)
					if err != nil {
						serverErr <- err
						return
					}
					if op != op_crypt {
						serverErr <- errors.New("expected op_crypt")
						return
					}
					if _, err := readWireBlob(peer); err != nil { // plugin
						serverErr <- err
						return
					}
					if _, err := readWireBlob(peer); err != nil { // type
						serverErr <- err
						return
					}

					// 5. Arm cipher under existing zlib stream and send compressed+encrypted op_crypt ack.
					if err := peer.armCipher(tc.plugin, sessionKey, tc.nonce); err != nil {
						serverErr <- err
						return
					}
					var cryptAck acceptFrame
					cryptAck.opResponseFrame(0, nil)
					if err := peer.writeAndFlush(cryptAck.bytes()); err != nil {
						serverErr <- err
						return
					}

					// 6. Verify a post-handshake compressed+encrypted op_ping round-trip.
					op, err = readWireInt32(peer)
					if err != nil {
						serverErr <- err
						return
					}
					if op != op_ping {
						serverErr <- errors.New("expected op_ping")
						return
					}
					var pingAck acceptFrame
					pingAck.opResponseFrame(99, nil)
					serverErr <- peer.writeAndFlush(pingAck.bytes())
				}()

				wc, err := newWireChannel(clientConn)
				if err != nil {
					t.Fatal(err)
				}
				p := &wireProtocol{conn: wc}
				opts := testConnectOptions()
				opts["wire_crypt"] = "required"
				opts["wire_crypt_plugin"] = tc.plugin
				opts["wire_compress"] = "true"

				if err := p._parse_connect_response("SYSDBA", "masterkey", opts, clientPublic, clientSecret); err != nil {
					t.Fatalf("_parse_connect_response: %v", err)
				}
				if p.conn.compressor == nil {
					t.Fatal("compressor is nil")
				}
				if p.conn.plugin != tc.plugin {
					t.Fatalf("WireCipher = %q, want %q", p.conn.plugin, tc.plugin)
				}

				if err := p.opPing(); err != nil {
					t.Fatalf("opPing: %v", err)
				}
				h, _, _, err := p.opResponse()
				if err != nil {
					t.Fatalf("post-crypt opResponse: %v", err)
				}
				if h != 99 {
					t.Fatalf("ping handle = %d, want 99", h)
				}
				if err := <-serverErr; err != nil {
					t.Fatalf("peer error: %v", err)
				}
			})
		}
	})
}
