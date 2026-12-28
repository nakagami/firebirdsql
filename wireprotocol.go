/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2024 Hajime Nakagami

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
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kardianos/osext"
	"gitlab.com/nyarla/go-crypt"
	// "unsafe"
)

const (
	BUFFER_LEN        = 1024
	MAX_CHAR_LENGTH   = 32767
	BLOB_SEGMENT_SIZE = 32000

	// maxWirePayload caps a server-claimed payload size before it reaches an
	// allocation. It applies only to data the server says it will send, never to
	// client-requested buffer sizes. Legitimate frames stay far below it (BLOB
	// segments are at most 32000 bytes; info responses are bounded by the
	// client's requested buffer size).
	maxWirePayload = 1 << 24 // 16 MiB

	// fetchRowBatchSize is the row count opFetch requests per op_fetch call.
	// opFetchResponse caps its pre-allocation hint at this value; a well-behaved
	// server never returns more rows than the driver asked for.
	fetchRowBatchSize = 400
)

func _INFO_SQL_SELECT_DESCRIBE_VARS() []byte {
	return []byte{
		isc_info_sql_select,
		isc_info_sql_describe_vars,
		isc_info_sql_sqlda_seq,
		isc_info_sql_type,
		isc_info_sql_sub_type,
		isc_info_sql_scale,
		isc_info_sql_length,
		isc_info_sql_null_ind,
		isc_info_sql_field,
		isc_info_sql_relation,
		isc_info_sql_owner,
		isc_info_sql_alias,
		isc_info_sql_describe_end,
	}
}

func _INFO_SQL_BIND_DESCRIBE_VARS() []byte {
	return []byte{
		isc_info_sql_bind,
		isc_info_sql_describe_vars,
		isc_info_sql_sqlda_seq,
		isc_info_sql_type,
		isc_info_sql_sub_type,
		isc_info_sql_scale,
		isc_info_sql_length,
		isc_info_sql_null_ind,
		isc_info_sql_field,
		isc_info_sql_relation,
		isc_info_sql_owner,
		isc_info_sql_alias,
		isc_info_sql_describe_end,
	}
}

type wireProtocol struct {
	buf []byte

	conn     wireChannel
	writeMu  sync.Mutex // serializes socket writes between main goroutine and withCancelWatcher's opCancel
	dbHandle int32
	addr     string

	// desynced is set when a context abandoned a request/response exchange
	// halfway (see withContextDeadline), a wire read/write failed, or a batch
	// request's replies could not be read in full (receiveTwoResponses): the
	// wire can no longer be trusted, so IsValid rejects the connection and
	// Close drops the socket instead of talking to the server. Atomic because
	// withCancelWatcher's opCancel / hardDropAfterGrace can run concurrently
	// with main-goroutine reads and IsValid.
	desynced atomic.Bool

	// handlesExhausted is set when the server has no handle left for this
	// connection, or did not know a handle the driver sent (see noteHandleErrors).
	// The wire is still in step, so rollback and Close run as usual; IsValid
	// reports false.
	handlesExhausted atomic.Bool

	protocolVersion    int32
	acceptArchitecture int32
	acceptType         int32
	// lazyResponseCount is the number of op_response packets the server
	// still owes for requests whose response was not waited for (deferred
	// packets, see deferFreeStatement); the readers skip that many before
	// the response they expect.
	lazyResponseCount int
	// pendingFree holds op_free_statement packets built but not yet
	// written: a cursor close (DSQL_close) goes out in front of the next
	// request instead of in a packet of its own. pendingFreeCount is how
	// many packets it holds.
	pendingFree      []byte
	pendingFreeCount int

	pluginName string
	user       string
	password   string
	// authData is the plugin data for the attach block, in the form it has on
	// the wire: hex for SRP, the raw hash for Legacy_Auth. An empty non-nil
	// value still emits the item (see srpAfterAttach).
	authData []byte
	// srpAfterAttach is the SRP login opAttachResponse still has to finish, or nil.
	srpAfterAttach *srpAfterAttach

	charset        string
	charsetByteLen int

	// Time Zone
	timezone string

	// Client identification sent in the attach DPB (populates
	// MON$ATTACHMENTS.MON$CLIENT_VERSION and related monitoring columns).
	clientVersion string
	osUser        string
	hostName      string

	// Protocol 18/19 execute trailers and inline blob support.
	cursorFlags       int32
	maxInlineBlobSize int32
	maxBlobCacheSize  int32
	inlineBlobCache   *inlineBlobCache

	// Page size for op_create (DSN page_size); 0 sends none and the server
	// uses its default.
	pageSize int32

	// Hard-drop on cancel (opt-in, DSN cancel_hard_drop=true): after a
	// ctx cancel fired op_cancel and the wrapped read still has not
	// returned within cancelHardDropGrace, close the socket. FB does not
	// honor op_cancel raise for waits inside an executing statement (e.g.
	// a lock wait inside a running SP), so without this the read can
	// outlive any client timeout. closeOnce guards the one-shot socket close
	// shared between hardDropAfterGrace and firebirdsqlConn.Close.
	cancelHardDrop      bool
	cancelHardDropGrace time.Duration
	closeOnce           sync.Once
}

func newWireProtocol(addr string, timezone string, charset string) (*wireProtocol, error) {
	return newWireProtocolContext(context.Background(), addr, timezone, charset)
}

func newWireProtocolContext(ctx context.Context, addr string, timezone string, charset string) (*wireProtocol, error) {
	return newWireProtocolDial(ctx, nil, addr, timezone, charset)
}

// newWireProtocolDial opens the wire through dial, or a net.Dialer when it is nil.
func newWireProtocolDial(ctx context.Context, dial DialFunc, addr string, timezone string, charset string) (*wireProtocol, error) {
	p := new(wireProtocol)
	p.buf = make([]byte, 0, BUFFER_LEN)

	p.addr = addr
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	conn, err := dial(ctx, "tcp", p.addr)
	if err != nil {
		return nil, err
	}

	p.conn, err = newWireChannel(conn)
	p.timezone = timezone
	p.charset = charset
	p.charsetLen()

	return p, err
}

// charsetLen sets the length of character depending the charset to get the correct size of column
func (p *wireProtocol) charsetLen() {
	// all ISO8859_X and WIN125X are 1 byte character length, so omit here
	// only add charset that character length is > 1
	switch p.charset {
	case "UNICODE_FSS", "UTF8":
		p.charsetByteLen = 4
	case "BIG_5", "SJIS_0208", "KSC_5601", "EUCJ_0208", "GB_2312", "KOI8R", "KOI8U":
		p.charsetByteLen = 2
	default:
		p.charsetByteLen = 1
	}
}

func (p *wireProtocol) packInt(i int32) {
	// pack big endian int32
	p.buf = append(p.buf, []byte{byte(i >> 24 & 0xFF), byte(i >> 16 & 0xFF), byte(i >> 8 & 0xFF), byte(i & 0xFF)}...)
}

func (p *wireProtocol) packBytes(b []byte) {
	p.buf = append(p.buf, xdrBytes(b)...)
}

// packString packs s as it is. Text in the connection charset goes through encodeString first.
func (p *wireProtocol) packString(s string) {
	p.packBytes([]byte(s))
}

func (p *wireProtocol) appendBytes(bs []byte) {
	p.buf = append(p.buf, bs...)
}

func getSrpClientPublicBytes(clientPublic *big.Int) (bs []byte) {
	b := []byte(hex.EncodeToString(bigIntToBytes(clientPublic)))
	if len(b) > 254 {
		bs = bytes.Join([][]byte{
			[]byte{CNCT_specific_data, byte(255), 0}, b[:254],
			[]byte{CNCT_specific_data, byte(len(b)-254) + 1, 1}, b[254:],
		}, nil)
	} else {
		bs = bytes.Join([][]byte{
			[]byte{CNCT_specific_data, byte(len(b)) + 1, 0}, b,
		}, nil)
	}
	return bs
}

func (p *wireProtocol) uid(user string, password string, authPluginName string, authPluginList string, wireCrypt bool, clientPublic *big.Int) []byte {
	sysUser := os.Getenv("USER")
	if sysUser == "" {
		sysUser = os.Getenv("USERNAME")
	}
	hostname, _ := os.Hostname()

	sysUserBytes := []byte(sysUser)
	hostnameBytes := []byte(hostname)
	pluginListNameBytes := []byte(authPluginList)
	pluginNameBytes := []byte(authPluginName)
	userBytes := []byte(strings.ToUpper(user))
	var wireCryptByte byte
	if wireCrypt {
		wireCryptByte = 1
	} else {
		wireCryptByte = 0
	}

	var specific_data []byte
	if authPluginName == "Srp" || authPluginName == "Srp256" {
		specific_data = getSrpClientPublicBytes(clientPublic)
	} else if authPluginName == "Legacy_Auth" {
		b := legacyPasswordHash(password)
		specific_data = bytes.Join([][]byte{
			[]byte{CNCT_specific_data, byte(len(b)) + 1, 0}, b,
		}, nil)
	} else {
		panic(fmt.Sprintf("Unknown plugin name:%s", authPluginName))
	}

	return bytes.Join([][]byte{
		[]byte{CNCT_login, byte(len(userBytes))}, userBytes,
		[]byte{CNCT_plugin_name, byte(len(pluginNameBytes))}, pluginNameBytes,
		[]byte{CNCT_plugin_list, byte(len(pluginListNameBytes))}, pluginListNameBytes,
		specific_data,
		[]byte{CNCT_client_crypt, 4, wireCryptByte, 0, 0, 0},
		[]byte{CNCT_user, byte(len(sysUserBytes))}, sysUserBytes,
		[]byte{CNCT_host, byte(len(hostnameBytes))}, hostnameBytes,
		[]byte{CNCT_user_verification, 0},
	}, nil)
}

// closeConn closes the underlying socket at most once and marks the wire
// desynced. Shared by firebirdsqlConn.Close and hardDropAfterGrace so a
// hard-dropped socket is never left IsValid()==true or double-closed.
func (p *wireProtocol) closeConn() error {
	var err error
	p.closeOnce.Do(func() {
		p.desynced.Store(true)
		err = p.conn.Close()
	})
	return err
}

// isServerError reports whether err is a complete Firebird status-vector reply,
// meaning the wire framing remains synchronized.
func isServerError(err error) bool {
	var fbErr *FbError
	return errors.As(err, &fbErr)
}

// wrapContextErr attaches an expired context error to err without dropping err
// or double-wrapping cerr.
func wrapContextErr(ctx context.Context, err error) error {
	cerr := contextErrOrDeadlineExceeded(ctx)
	if cerr == nil {
		return err
	}
	if err == nil {
		return cerr
	}
	if errors.Is(err, cerr) {
		return err
	}
	return fmt.Errorf("%w: %w", err, cerr)
}

// preExecErr promotes any non-*FbError that left the wire desynced (write or
// read failure) to wrap driver.ErrBadConn while preserving the underlying error.
// Call strictly BEFORE server-side execution could have started — both at
// pre-execution driver entry points (safe for database/sql to retry on a dead
// idle pooled conn) and at pre-execution sql.Conn.Raw entry points (closes the
// held *sql.Conn immediately). Never call after execution has begun.
func (p *wireProtocol) preExecErr(err error) error {
	if err == nil || isServerError(err) || errors.Is(err, driver.ErrBadConn) {
		return err
	}
	if p.desynced.Load() {
		return fmt.Errorf("%w: %w", err, driver.ErrBadConn)
	}
	return err
}

// settleWireRead marks non-*FbError failures desynced and attaches any expired
// context error while preserving the underlying error.
func (p *wireProtocol) settleWireRead(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if !isServerError(err) {
		p.desynced.Store(true)
	}
	return wrapContextErr(ctx, err)
}

func (p *wireProtocol) writeBytesAndFlush(data []byte) (written int, err error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	for written < len(data) {
		var n int
		n, err = p.conn.Write(data[written:])
		if err != nil {
			break
		}
		written += n
	}
	if err == nil {
		err = p.conn.Flush()
	}
	if err != nil {
		p.desynced.Store(true)
	}
	return written, err
}

func (p *wireProtocol) sendPackets() (int, error) {
	p.debugPrint("\tsendPackets():%v", p.buf)
	if len(p.pendingFree) > 0 {
		// the deferred frees travel in the same write, ahead of the request;
		// the server answers them first, so their responses are skipped
		p.buf = append(p.pendingFree, p.buf...)
		p.lazyResponseCount += p.pendingFreeCount
		p.pendingFree = nil
		p.pendingFreeCount = 0
	}
	written, err := p.writeBytesAndFlush(p.buf)
	p.buf = p.buf[:0]
	return written, err
}

func (p *wireProtocol) suspendBuffer() []byte {
	p.debugPrint("\tsuspendBuffer():%v", p.buf)
	buf := p.buf
	p.buf = make([]byte, 0, BUFFER_LEN)
	return buf
}

func (p *wireProtocol) resumeBuffer(buf []byte) {
	p.debugPrint("\tresumeBuffer():%v", buf)
	p.buf = buf
}

func (p *wireProtocol) recvPackets(n int) ([]byte, error) {
	buf := make([]byte, n)
	var err error
	read := 0
	totalRead := 0
	for totalRead < n {
		read, err = p.conn.Read(buf[totalRead:n])
		if err != nil {
			// A dead socket (EOF, reset) must not go back to the pool. A
			// deadline is left to the callers: cancelAndDrain reuses the wire.
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				p.desynced.Store(true)
			}
			p.debugPrint("\trecvPackets():%v:%v", buf, err)
			return buf, err
		}
		totalRead += read
	}
	p.debugPrint("\trecvPackets():%v:%v", buf, err)
	return buf, err
}

func (p *wireProtocol) recvPacketsAlignment(n int) ([]byte, error) {
	padding := n % 4
	if padding > 0 {
		padding = 4 - padding
	}
	buf, err := p.recvPackets(n + padding)
	return buf[0:n], err
}

// statusVector holds the parsed contents of a Firebird status vector.
type statusVector struct {
	gdsCodes []int
	sqlCode  int32
	sqlState string
	params   [][]string // params[i] holds @N substitution values for gdsCodes[i]
	warnings []int
	message  string
}

// appendMessage adds one message to the combined text. Messages are separated by
// newlines, and the text does not end with one.
func (sv *statusVector) appendMessage(s string) {
	if sv.message != "" {
		sv.message += "\n"
	}
	sv.message += s
}

func (p *wireProtocol) _parse_status_vector() (statusVector, error) {
	var sv statusVector
	gds_code := 0
	num_arg := 0
	currentIdx := -1
	inWarning := false

	b, err := p.recvPackets(4)
	if err != nil {
		return sv, err
	}
	n := bytes_to_bint32(b)
	for n != isc_arg_end {
		switch {
		case n == isc_arg_gds:
			b, err = p.recvPackets(4)
			if err != nil {
				return sv, err
			}
			gds_code = int(bytes_to_bint32(b))
			if gds_code != 0 {
				inWarning = false
				sv.gdsCodes = append(sv.gdsCodes, gds_code)
				sv.params = append(sv.params, nil)
				currentIdx = len(sv.gdsCodes) - 1
				if msg := errmsgs(gds_code); msg != "" {
					sv.appendMessage(msg)
				} else {
					sv.appendMessage(fmt.Sprintf("unknown gds_code: %d", gds_code))
				}
				num_arg = 0
			}
		case n == isc_arg_warning:
			// isc_arg_warning carries a 4-byte GDS code (same shape as isc_arg_gds).
			// Subsequent isc_arg_string/number entries are params for the warning;
			// they are consumed to keep the stream in sync but not added to Message.
			b, err = p.recvPackets(4)
			if err != nil {
				return sv, err
			}
			warn_code := int(bytes_to_bint32(b))
			if warn_code != 0 {
				inWarning = true
				sv.warnings = append(sv.warnings, warn_code)
				num_arg = 0
			}
		case n == isc_arg_number:
			b, err = p.recvPackets(4)
			if err != nil {
				return sv, err
			}
			num := int(bytes_to_bint32(b))
			if !inWarning && gds_code == 335544436 { // isc_sqlerr carries SQLCODE
				sv.sqlCode = int32(num)
			}
			num_arg++
			if !inWarning {
				sv.message = strings.Replace(sv.message, "@"+strconv.Itoa(num_arg), strconv.Itoa(num), 1)
				if currentIdx >= 0 {
					sv.params[currentIdx] = append(sv.params[currentIdx], strconv.Itoa(num))
				}
			}
		case n == isc_arg_string:
			b, err = p.recvPackets(4)
			if err != nil {
				return sv, err
			}
			nbytes := int(bytes_to_bint32(b))
			if nbytes < 0 || nbytes > maxWirePayload {
				// Malformed length: wire position is now undefined, so flag ErrBadConn to keep this conn out of the pool.
				return sv, fmt.Errorf("firebirdsql: status vector string length %d out of range: %w", nbytes, driver.ErrBadConn)
			}
			b, err = p.recvPacketsAlignment(nbytes)
			if err != nil {
				return sv, err
			}
			s := bytes_to_str(b)
			num_arg++
			if !inWarning {
				sv.message = strings.Replace(sv.message, "@"+strconv.Itoa(num_arg), s, 1)
				if currentIdx >= 0 {
					sv.params[currentIdx] = append(sv.params[currentIdx], s)
				}
			}
		case n == isc_arg_interpreted:
			b, err = p.recvPackets(4)
			if err != nil {
				return sv, err
			}
			nbytes := int(bytes_to_bint32(b))
			if nbytes < 0 || nbytes > maxWirePayload {
				// as above
				return sv, fmt.Errorf("firebirdsql: status vector string length %d out of range: %w", nbytes, driver.ErrBadConn)
			}
			b, err = p.recvPacketsAlignment(nbytes)
			if err != nil {
				return sv, err
			}
			if !inWarning {
				sv.appendMessage(bytes_to_str(b))
			}
		case n == isc_arg_sql_state:
			b, err = p.recvPackets(4)
			if err != nil {
				return sv, err
			}
			nbytes := int(bytes_to_bint32(b))
			if nbytes < 0 || nbytes > maxWirePayload {
				// as above
				return sv, fmt.Errorf("firebirdsql: status vector string length %d out of range: %w", nbytes, driver.ErrBadConn)
			}
			b, err = p.recvPacketsAlignment(nbytes)
			if err != nil {
				return sv, err
			}
			if !inWarning && sv.sqlState == "" {
				sv.sqlState = bytes_to_str(b)
			}
		}
		b, err = p.recvPackets(4)
		if err != nil {
			return sv, err
		}
		n = bytes_to_bint32(b)
	}

	return sv, err
}

func (p *wireProtocol) _parse_op_response() (int32, []byte, []byte, error) {
	// Receive first packet: Object handle, ID, and buffer length
	b, err := p.recvPackets(16)
	if err != nil {
		return 0, nil, nil, err
	}

	h := bytes_to_bint32(b[0:4])            // Object handle
	oid := b[4:12]                          // Object ID
	buf_len := int(bytes_to_bint32(b[12:])) // Buffer length

	// Reject a malformed buffer length before it reaches an allocation. A
	// negative value never allocates (the > 0 gate below) but is still malformed.
	if buf_len < 0 || buf_len > maxWirePayload {
		return h, oid, nil, fmt.Errorf("firebirdsql: response buffer length %d out of range: %w", buf_len, driver.ErrBadConn)
	}

	// Receive data buffer if length is greater than zero
	var buf []byte
	if buf_len > 0 {
		buf, err = p.recvPacketsAlignment(buf_len)
		if err != nil {
			return h, oid, nil, err
		}
	}

	// Parse status vector for database-side errors
	sv, errV := p._parse_status_vector()
	if errV != nil {
		// Wrap protocol/network error
		return h, oid, buf, fmt.Errorf("protocol error during status vector parsing: %w", errV)
	}

	p.noteHandleErrors(sv.gdsCodes)

	// Check if any Firebird errors were returned in the status vector
	if len(sv.gdsCodes) > 0 || sv.sqlCode != 0 {
		sqlState := sv.sqlState
		if sqlState == "" && len(sv.gdsCodes) > 0 {
			sqlState = gdsToSQLState(sv.gdsCodes[0])
		}
		sqlCode := sv.sqlCode
		if sqlCode == 0 && len(sv.gdsCodes) > 0 {
			sqlCode = gdsToSQLCode(sv.gdsCodes[0])
		}
		return h, oid, buf, &FbError{
			GDSCodes: sv.gdsCodes,
			SQLCode:  sqlCode,
			SQLState: sqlState,
			Params:   sv.params,
			Warnings: sv.warnings,
			Message:  sv.message,
		}
	}

	return h, oid, buf, nil
}

// noteHandleErrors sets handlesExhausted when a response carries an error that
// says the connection's handles are used up or broken. Such a connection fails
// every later prepare, so it must not go back to the pool. Responses to deferred
// requests count too, although their errors are otherwise ignored.
func (p *wireProtocol) noteHandleErrors(gdsCodes []int) {
	if slices.Contains(gdsCodes, ISCTooManyHandles) || slices.Contains(gdsCodes, ISCBadReqHandle) {
		p.handlesExhausted.Store(true)
	}
}

// _guess_wire_crypt picks a wire-encryption cipher by walking the client's
// ordered allow-list (clientPlugins, from wire_crypt_plugin) and returning the
// first cipher that the server also advertises. Ciphers absent from
// clientPlugins are refused even when the server offers them. Returns ("", nil)
// when no acceptable cipher is mutually supported.
func (p *wireProtocol) _guess_wire_crypt(buf []byte, clientPlugins []string) (string, []byte) {
	var available_plugins []string
	plugin_nonce := make([][]byte, 0, 2)

	// buf is server-controlled handshake data; bounds-check every read so a
	// malformed/truncated record cannot panic the client (remote DoS). On any
	// malformed record we stop parsing and proceed with whatever was validly
	// parsed so far — which falls through to ("", nil) when nothing usable.
	for i := 0; i < len(buf); {
		t := buf[i]
		i++
		if i >= len(buf) {
			break // missing length byte
		}
		ln := int(buf[i])
		i++
		if i+ln > len(buf) {
			break // value runs past end of buffer
		}
		v := buf[i : i+ln]
		i += ln
		if t == 1 {
			available_plugins = strings.Split(string(v), " ")
		} else if t == 3 {
			plugin_nonce = append(plugin_nonce, v)
		}
	}
	for _, plugin := range clientPlugins {
		if !slices.Contains(available_plugins, plugin) {
			continue
		}
		switch plugin {
		case "ChaCha64":
			for _, nonce := range plugin_nonce {
				if len(nonce) < 9 {
					continue // too short for the "ChaCha64\x00" prefix
				}
				if bytes.Equal(nonce[:9], []byte("ChaCha64\x00")) {
					// variable-length IV; validated downstream by
					// setCryptKey -> chacha20.NewCipher (errors, not panics)
					return "ChaCha64", nonce[9:]
				}
			}
		case "ChaCha":
			for _, nonce := range plugin_nonce {
				if len(nonce) < 7+12 {
					continue // too short for "ChaCha\x00" prefix + 12-byte IV
				}
				if bytes.Equal(nonce[:7], []byte("ChaCha\x00")) {
					return "ChaCha", nonce[7 : 7+12]
				}
			}
		case "Arc4":
			return "Arc4", nil
		}
	}
	return "", nil
}

// recvHandshakeBlob reads one length-prefixed field of a connect/cont-auth
// response, validating the 4-byte length before allocating: a negative value
// or one above maxWirePayload is a protocol error, not a make() panic.
func (p *wireProtocol) recvHandshakeBlob(what string) ([]byte, error) {
	b, err := p.recvPackets(4)
	if err != nil {
		return nil, fmt.Errorf("firebirdsql: reading %s length: %w", what, err)
	}
	ln := int(bytes_to_bint32(b))
	if ln < 0 || ln > maxWirePayload {
		return nil, fmt.Errorf("firebirdsql: %s length %d out of range", what, ln)
	}
	return p.recvPacketsAlignment(ln)
}

// srpAfterAttach is an SRP login the server can only run after the attach. A
// server that doesn't have the plugin the client named answers op_connect with
// op_accept_data, the plugin it selected and no data. It keeps no plugin instance
// for that reply, so an op_cont_auth at this point ends in isc_unavailable, and
// the proof needs a salt and B the server hasn't sent yet. The attach block
// therefore goes first, with an empty specific-data item. That makes the server
// discard whatever op_connect stored and open the exchange in the attach reply.
type srpAfterAttach struct {
	clientPublic *big.Int
	clientSecret *big.Int
	pluginList   string
	sentPublic   bool
	sentProof    bool
}

// recvContAuth reads the body of an op_cont_auth and returns its data and plugin
// name. The plugin list and the keys aren't used.
func (p *wireProtocol) recvContAuth() (data []byte, pluginName string, err error) {
	if data, err = p.recvHandshakeBlob("cont-auth data"); err != nil {
		return nil, "", err
	}
	name, err := p.recvHandshakeBlob("cont-auth plugin name")
	if err != nil {
		return nil, "", err
	}
	if _, err = p.recvHandshakeBlob("cont-auth plugin list"); err != nil {
		return nil, "", err
	}
	if _, err = p.recvHandshakeBlob("cont-auth keys"); err != nil {
		return nil, "", err
	}
	return data, bytes_to_str(name), nil
}

// srpProof validates the server's salt and B and returns the proof in wire form
// (hex) and the session key.
func (p *wireProtocol) srpProof(data []byte, clientPublic, clientSecret *big.Int) (proof, sessionKey []byte, err error) {
	// Validate the salt length and the two slice offsets below against the
	// bytes actually received before slicing.
	if len(data) < 2 {
		return nil, nil, fmt.Errorf("firebirdsql: SRP server auth data too short (%d bytes)", len(data))
	}
	// USHORT on the wire: read unsigned so it can never present as negative.
	ln := int(bytes_to_uint16(data[:2]))
	if 4+ln > len(data) {
		return nil, nil, fmt.Errorf("firebirdsql: SRP salt length %d inconsistent with server auth data (%d bytes)", ln, len(data))
	}
	serverSalt := data[2 : ln+2]
	serverPublic := bigIntFromHexString(bytes_to_str(data[4+ln:]))
	// TODO: normalize user
	rawProof, sessionKey := getClientProof(strings.ToUpper(p.user), p.password, serverSalt, clientPublic, serverPublic, clientSecret, p.pluginName)
	if DEBUG_SRP {
		fmt.Printf("pluginName=%s\nserverSalt=%s\nserverPublic(bin)=%s\nserverPublic=%s\nauthData=%v,sessionKey=%v\n",
			p.pluginName, serverSalt, data[4+ln:], serverPublic, rawProof, sessionKey)
	}
	return []byte(hex.EncodeToString(rawProof)), sessionKey, nil
}

// answerSrpAfterAttach handles one op_cont_auth of an SRP login left to the attach
// (see srpAfterAttach). An op_cont_auth without data asks for the public key; one
// with data carries the salt and B and gets the proof. Each goes out at most once,
// so a server can't keep the exchange going. A continuation naming another plugin
// is refused, not followed: a server with AuthServer=Srp, Legacy_Auth answers a
// wrong password with one, and following it would put the DES hash on the wire in
// plaintext. No name at all means no switch.
func (p *wireProtocol) answerSrpAfterAttach(x *srpAfterAttach) error {
	data, pluginName, err := p.recvContAuth()
	if err != nil {
		return err
	}
	if pluginName != "" && pluginName != p.pluginName {
		return errLoginRefused
	}
	var reply []byte
	switch {
	case x.sentProof:
		return errLoginRefused
	case len(data) > 0:
		x.sentProof = true
		if reply, _, err = p.srpProof(data, x.clientPublic, x.clientSecret); err != nil {
			return err
		}
	case x.sentPublic:
		return errLoginRefused
	default:
		x.sentPublic = true
		reply = []byte(hex.EncodeToString(bigIntToBytes(x.clientPublic)))
	}
	return p.opContAuth(reply, p.pluginName, x.pluginList, "")
}

// opAttachResponse reads the reply to an attach block, finishing first any SRP
// login left to the attach. opResponse refuses an op_cont_auth and leaves its
// body unread, so this answers it and reads again.
func (p *wireProtocol) opAttachResponse() (int32, error) {
	x := p.srpAfterAttach
	p.srpAfterAttach = nil
	for {
		handle, _, _, err := p.opResponse()
		if x == nil || !errors.Is(err, errLoginRefused) {
			return handle, err
		}
		if err = p.answerSrpAfterAttach(x); err != nil {
			return 0, err
		}
	}
}

// errLoginRefused is the login failure the client reports on its own, with the
// server's isc_login text. The client returns it when it won't answer an
// op_cont_auth, when the server's SRP reply leaves it nothing to send, and when
// it can't use the plugin the server selected.
var errLoginRefused = errors.New(errmsgs(ISCLogin))

var (
	errUnsolicitedWireCompress         = errors.New("firebirdsql: server enabled wire compression without client request")
	errWireCompressUnsupportedProtocol = errors.New("firebirdsql: server enabled wire compression on wire protocol below 13")
)

func wireCompressRequested(options map[string]string) bool {
	return convertToBool(options["wire_compress"], false)
}

// wireCompressCheck validates a server-set pflag_compress bit against the
// client's wire_compress request and the negotiated wire protocol version.
func wireCompressCheck(requested bool, protocolVersion int32) error {
	if !requested {
		return errUnsolicitedWireCompress
	}
	if protocolVersion < PROTOCOL_VERSION13 {
		return errWireCompressUnsupportedProtocol
	}
	return nil
}

func (p *wireProtocol) _parse_connect_response(user string, password string, options map[string]string, clientPublic *big.Int, clientSecret *big.Int) (err error) {
	p.debugPrint("_parse_connect_response")

	b, err := p.recvPackets(4)
	if err != nil {
		return
	}
	opcode := bytes_to_bint32(b)

	for opcode == op_dummy {
		if b, err = p.recvPackets(4); err != nil {
			return
		}
		opcode = bytes_to_bint32(b)
	}

	if opcode == op_reject {
		err = errors.New("_parse_connect_response() op_reject")
		return
	}
	if opcode == op_response {
		_, _, _, err = p._parse_op_response() // error occured
		if err == nil {
			// Servers answer op_connect this way only to refuse it. Taking a
			// success as an accept would skip the wire-crypt decision below.
			err = errors.New("firebirdsql: server sent a success response to op_connect; refusing to attach")
		}
		return
	}
	if opcode != op_accept && opcode != op_cond_accept && opcode != op_accept_data {
		err = errors.New("_parse_connect_response() protocol error")
		return
	}

	if b, err = p.recvPackets(12); err != nil {
		return
	}
	p.protocolVersion = int32(b[3])
	p.acceptArchitecture = bytes_to_bint32(b[4:8])
	p.acceptType = bytes_to_bint32(b[8:12])
	p.user = user
	p.password = password

	// Below protocol 13 there is no plugin exchange: the only login is the
	// Legacy_Auth hash. Refuse here so that every accept opcode is covered.
	if p.protocolVersion < PROTOCOL_VERSION13 && !isAuthPluginAllowed("Legacy_Auth", options["auth_plugin_list"]) {
		err = fmt.Errorf("firebirdsql: server negotiated wire protocol %d, which only supports Legacy_Auth, but auth_plugin_list=%q doesn't allow it", p.protocolVersion, options["auth_plugin_list"])
		return
	}

	// The server compresses only what follows the accept packet, so
	// compression is switched on once the whole packet has been read.
	compress := (p.acceptType & pflag_compress) != 0
	p.acceptType = p.acceptType & ptype_MASK
	if compress {
		// Firebird echoes whatever pflag_compress bit the chosen protocol
		// record carried; this driver only advertises it on protocol 13+ when
		// wire_compress=true. Refuse any unexpected flag before sending auth
		// continuation or attach packets.
		if err = wireCompressCheck(wireCompressRequested(options), p.protocolVersion); err != nil {
			return
		}
	}

	mode, err := parseWireCryptMode(options["wire_crypt"])
	if err != nil {
		return
	}

	// Hoisted to function scope so the single wire-crypt decision below runs on
	// every accept opcode — including the legacy op_accept path, where these
	// remain at their zero values (no cipher negotiated).
	var authData []byte
	var sessionKey []byte
	var enc_plugin string
	var nonce []byte
	var afterAttach *srpAfterAttach

	if opcode == op_cond_accept || opcode == op_accept_data {
		var data []byte
		if data, err = p.recvHandshakeBlob("accept auth data"); err != nil {
			return
		}

		var pluginName []byte
		if pluginName, err = p.recvHandshakeBlob("accept plugin name"); err != nil {
			return
		}
		p.pluginName = bytes_to_str(pluginName)

		if b, err = p.recvPackets(4); err != nil {
			return
		}
		isAuthenticated := bytes_to_bint32(b)

		if _, err = p.recvHandshakeBlob("accept keys"); err != nil {
			return
		}
		if compress {
			p.conn.enableCompression()
		}

		if isAuthenticated == 0 {
			// Refuse a server-selected auth plugin the client never sanctioned,
			// before any authData is computed. This blocks a forced downgrade to
			// Legacy_Auth (which would put a brute-forceable DES crypt(password)
			// on the wire). Only meaningful when isAuthenticated == 0: otherwise
			// the server already authenticated us from the initial uid() data,
			// computes nothing here, and legitimately returns an empty plugin
			// name — there is no downgrade to guard against.
			if !isAuthPluginAllowed(p.pluginName, options["auth_plugin_list"]) {
				err = fmt.Errorf("firebirdsql: server selected auth plugin %q which is not in the client allow-list auth_plugin_list=%q; refusing to avoid an auth-plugin downgrade", p.pluginName, options["auth_plugin_list"])
				return
			}
			if (p.pluginName == "Srp" || p.pluginName == "Srp256") && opcode == op_accept_data && len(data) == 0 {
				// No cipher can come out of this, so wire_crypt=required is
				// refused below, before anything is sent. See srpAfterAttach.
				afterAttach = &srpAfterAttach{clientPublic: clientPublic, clientSecret: clientSecret, pluginList: options["auth_plugin_list"]}
				// Empty but not nil: the block builders emit {tag, 0} for it.
				authData = []byte{}
			} else if p.pluginName == "Srp" || p.pluginName == "Srp256" {
				if len(data) == 0 {
					p.opContAuth([]byte(hex.EncodeToString(bigIntToBytes(clientPublic))), p.pluginName, options["auth_plugin_list"], "")
					if b, err = p.recvPackets(4); err != nil {
						return
					}
					op := bytes_to_bint32(b)
					if op == op_response {
						_, _, _, err = p._parse_op_response() // error occurred
						// A success means authenticated without a proof, so there
						// is no session key and required can't be met.
						if err == nil && mode == wireCryptRequired {
							err = errWireCryptRequired
						}
						return
					}

					if op != op_cont_auth {
						err = errLoginRefused
						return
					}

					if data, _, err = p.recvContAuth(); err != nil {
						return
					}
				}
				if len(data) == 0 {
					err = errLoginRefused
					return
				}
				if authData, sessionKey, err = p.srpProof(data, clientPublic, clientSecret); err != nil {
					return
				}
			} else if p.pluginName == "Legacy_Auth" {
				// Legacy_Auth has no session key, so required can't be met. Refuse
				// here, before the hash reaches the wire.
				if mode == wireCryptRequired {
					err = errWireCryptRequired
					return
				}
				authData = legacyPasswordHash(password)
			} else {
				err = errLoginRefused
				return
			}
		}

		clientPlugins := splitList(options["wire_crypt_plugin"])

		if opcode == op_cond_accept {
			p.opContAuth(authData, options["auth_plugin_name"], options["auth_plugin_list"], "")
			var buf []byte
			_, _, buf, err = p.opResponse()
			if err != nil {
				return
			}
			enc_plugin, nonce = p._guess_wire_crypt(buf, clientPlugins)
		}
	}
	if compress && opcode == op_accept {
		p.conn.enableCompression()
	}

	// Single wire-crypt decision point. Unlike the old in-block check, this runs
	// on every accept opcode — op_cond_accept, op_accept_data, AND the legacy
	// plain op_accept — so wire_crypt=required fails closed whenever no cipher was
	// established instead of silently falling back to plaintext. It runs before
	// opAttach/opCreate, so no attach request goes over a connection we refuse.
	// It can't protect what op_connect already carried: with
	// auth_plugin_name=Legacy_Auth that includes the password hash.
	encrypt, err := wireCryptResolve(mode, enc_plugin, sessionKey != nil)
	if err != nil {
		return
	}
	if encrypt {
		// Send op_crypt, arm the local cipher, then read the now-encrypted ack.
		// If op_crypt fails to send, bail before arming local crypto — otherwise
		// we would try to parse an unencrypted server response as encrypted.
		if err = p.opCrypt(enc_plugin); err != nil {
			return
		}
		if err = p.conn.setCryptKey(enc_plugin, sessionKey, nonce); err != nil {
			return
		}
		if _, _, _, err = p.opResponse(); err != nil {
			return
		}
	} else {
		p.authData = authData // use later by opAttach and opCreate
		p.srpAfterAttach = afterAttach
	}

	return
}

// _parse_select_items decodes a describe-vars response (the per-column
// metadata Firebird sends after op_info_sql for a SELECT or bind list). Every
// item length and column index is bounds-checked against buf and xsqlda before
// use. An unrecognized item type is skipped (after its length-prefixed payload
// is bounds-checked) rather than rejected, so a newer server that adds an item
// type this driver predates doesn't break every describe response.
func (p *wireProtocol) _parse_select_items(buf []byte, xsqlda []xSQLVAR) (int, error) {
	index := 0
	// requireIndex guards the xsqlda[index-1] writes: only items that index into
	// xsqlda call it, so an unrecognized item can be skipped even before any
	// isc_info_sql_sqlda_seq has set index.
	requireIndex := func(item int) error {
		if index < 1 || index > len(xsqlda) {
			return fmt.Errorf("firebirdsql: describe-vars item 0x%02x with invalid index %d", item, index)
		}
		return nil
	}
	i := 0
	for i < len(buf) {
		item := int(buf[i])
		if item == isc_info_end {
			break
		}
		if item == isc_info_truncated {
			return index, nil // caller issues a continuation request
		}
		if item == isc_info_sql_describe_end {
			i++
			continue
		}
		i++
		if i+2 > len(buf) {
			return -1, fmt.Errorf("firebirdsql: truncated describe-vars item 0x%02x", item)
		}
		// USHORT on the wire: read unsigned so it can never present as negative.
		ln := int(bytes_to_uint16(buf[i : i+2]))
		i += 2
		if i+ln > len(buf) {
			return -1, fmt.Errorf("firebirdsql: invalid describe-vars length %d for item 0x%02x", ln, item)
		}
		payload := buf[i : i+ln]
		i += ln

		switch item {
		case isc_info_sql_sqlda_seq:
			if ln < 4 {
				return -1, fmt.Errorf("firebirdsql: short sqlda_seq payload (%d bytes)", ln)
			}
			index = int(bytes_to_int32(payload))
			if index < 1 || index > len(xsqlda) {
				return -1, fmt.Errorf("firebirdsql: sqlda_seq %d out of range [1,%d]", index, len(xsqlda))
			}
		case isc_info_sql_type:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			if ln < 4 {
				return -1, fmt.Errorf("firebirdsql: short sql_type payload (%d bytes)", ln)
			}
			sqltype := int(bytes_to_int32(payload))
			if sqltype%2 != 0 {
				sqltype--
			}
			xsqlda[index-1].sqltype = sqltype
		case isc_info_sql_sub_type:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			if ln < 4 {
				return -1, fmt.Errorf("firebirdsql: short sub_type payload (%d bytes)", ln)
			}
			xsqlda[index-1].sqlsubtype = int(bytes_to_int32(payload))
		case isc_info_sql_scale:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			if ln < 4 {
				return -1, fmt.Errorf("firebirdsql: short scale payload (%d bytes)", ln)
			}
			xsqlda[index-1].sqlscale = int(bytes_to_int32(payload))
		case isc_info_sql_length:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			if ln < 4 {
				return -1, fmt.Errorf("firebirdsql: short length payload (%d bytes)", ln)
			}
			// the length defined in buffer depends on character length of charset
			xsqlda[index-1].sqllen = int(bytes_to_int32(payload))
		case isc_info_sql_null_ind:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			if ln < 4 {
				return -1, fmt.Errorf("firebirdsql: short null_ind payload (%d bytes)", ln)
			}
			xsqlda[index-1].null_ok = bytes_to_int32(payload) != 0
		case isc_info_sql_field:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			xsqlda[index-1].fieldname = bytes_to_str(payload)
		case isc_info_sql_relation:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			xsqlda[index-1].relname = bytes_to_str(payload)
		case isc_info_sql_owner:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			xsqlda[index-1].ownname = bytes_to_str(payload)
		case isc_info_sql_alias:
			if err := requireIndex(item); err != nil {
				return -1, err
			}
			xsqlda[index-1].aliasname = bytes_to_str(payload)
		default:
			// Unknown item: payload already bounds-checked and skipped above; nothing to do.
		}
	}
	return -1, nil
}

func (p *wireProtocol) parse_xsqlda(buf []byte, stmtHandle int32) (int32, []xSQLVAR, error) {
	var ln, col_len, next_index int
	var err error
	var stmt_type int32
	var xsqlda []xSQLVAR
	i := 0

	for i < len(buf) {
		// The leading i+3<=len(buf) / i+2<=len(buf) conjuncts keep the buf[i+1]/buf[i+2]
		// lookahead from running past buf when too few bytes remain; an incomplete
		// header then falls through to the "else break" like any unrecognized tag.
		if i+3 <= len(buf) && buf[i] == byte(isc_info_sql_stmt_type) && buf[i+1] == byte(0x04) && buf[i+2] == byte(0x00) {
			i++
			// USHORT on the wire: read unsigned so it can never be negative. The ln<4
			// check below guarantees the 4 bytes bytes_to_int32 reads unconditionally.
			ln = int(bytes_to_uint16(buf[i : i+2]))
			i += 2
			if ln < 4 || i+ln > len(buf) {
				return stmt_type, nil, fmt.Errorf("firebirdsql: invalid sql_stmt_type payload length %d", ln)
			}
			stmt_type = int32(bytes_to_int32(buf[i : i+ln]))
			i += ln
		} else if i+2 <= len(buf) && buf[i] == byte(isc_info_sql_select) && buf[i+1] == byte(isc_info_sql_describe_vars) {
			i += 2
			if i+2 > len(buf) {
				return stmt_type, nil, fmt.Errorf("firebirdsql: truncated select describe-vars length")
			}
			ln = int(bytes_to_uint16(buf[i : i+2]))
			i += 2
			if ln < 4 || i+ln > len(buf) {
				return stmt_type, nil, fmt.Errorf("firebirdsql: invalid select describe column-count length %d", ln)
			}
			col_len = int(bytes_to_int32(buf[i : i+ln]))
			// col_len drives an allocation; apply the same bound _fetchBindXsqlda uses.
			if col_len < 0 || col_len > 65535 {
				return stmt_type, nil, fmt.Errorf("firebirdsql: invalid select describe column count %d", col_len)
			}
			xsqlda = make([]xSQLVAR, col_len)
			next_index, err = p._parse_select_items(buf[i+ln:], xsqlda)
			if err != nil {
				return stmt_type, nil, err
			}
			for next_index > 0 { // more describe vars
				if err = p.opInfoSql(stmtHandle,
					bytes.Join([][]byte{
						{isc_info_sql_sqlda_start, 2},
						int16_to_bytes(int16(next_index)),
						_INFO_SQL_SELECT_DESCRIBE_VARS(),
					}, nil)); err != nil {
					return stmt_type, nil, err
				}
				_, _, buf, err = p.opResponse()
				if err != nil {
					return stmt_type, nil, err
				}
				if len(buf) < 4 {
					return stmt_type, nil, fmt.Errorf("firebirdsql: short select describe continuation (%d bytes)", len(buf))
				}
				ln = int(bytes_to_int16(buf[2:4]))
				if ln < 0 || 4+ln >= len(buf) {
					return stmt_type, nil, fmt.Errorf("firebirdsql: invalid select describe continuation length")
				}
				next_index, err = p._parse_select_items(buf[4+ln:], xsqlda)
				if err != nil {
					return stmt_type, nil, err
				}
			}
		} else {
			break
		}
	}

	return stmt_type, xsqlda, err
}

// _fetchBindXsqlda retrieves input (bind) parameter metadata for a prepared statement.
func (p *wireProtocol) _fetchBindXsqlda(stmtHandle int32) ([]xSQLVAR, error) {
	err := p.opInfoSql(stmtHandle, _INFO_SQL_BIND_DESCRIBE_VARS())
	if err != nil {
		return nil, err
	}
	_, _, buf, err := p.opResponse()
	if err != nil {
		return nil, err
	}
	if len(buf) < 8 {
		p.debugPrint("_fetchBindXsqlda: short response (%d bytes)", len(buf))
		return nil, nil
	}
	if buf[0] != byte(isc_info_sql_bind) || buf[1] != byte(isc_info_sql_describe_vars) {
		p.debugPrint("_fetchBindXsqlda: unexpected header %02x %02x", buf[0], buf[1])
		return nil, nil
	}
	ln := int(bytes_to_int16(buf[2:4]))
	if ln != 4 || 4+ln > len(buf) {
		p.debugPrint("_fetchBindXsqlda: unexpected ln=%d", ln)
		return nil, nil
	}
	col_len := int(bytes_to_int32(buf[4:8]))
	if col_len < 0 || col_len > 65535 {
		p.debugPrint("_fetchBindXsqlda: invalid col_len=%d", col_len)
		return nil, nil
	}
	inputXsqlda := make([]xSQLVAR, col_len)
	next_index, err := p._parse_select_items(buf[4+ln:], inputXsqlda)
	if err != nil {
		return nil, err
	}
	for next_index > 0 {
		if err = p.opInfoSql(stmtHandle,
			bytes.Join([][]byte{
				{isc_info_sql_sqlda_start, 2},
				int16_to_bytes(int16(next_index)),
				_INFO_SQL_BIND_DESCRIBE_VARS(),
			}, nil)); err != nil {
			return nil, err
		}
		_, _, buf, err = p.opResponse()
		if err != nil {
			return nil, err
		}
		if len(buf) < 4 {
			return nil, fmt.Errorf("firebirdsql: short bind describe continuation (%d bytes)", len(buf))
		}
		ln = int(bytes_to_int16(buf[2:4]))
		if ln < 0 || 4+ln >= len(buf) {
			return nil, fmt.Errorf("firebirdsql: invalid bind describe continuation length")
		}
		next_index, err = p._parse_select_items(buf[4+ln:], inputXsqlda)
		if err != nil {
			return nil, err
		}
	}
	return inputXsqlda, nil
}

func (p *wireProtocol) getBlobSegments(blobId []byte, transHandle int32) ([]byte, error) {
	if id, err := blobIdToInt64(blobId); err == nil && p.inlineBlobCache != nil {
		if data, ok := p.inlineBlobCache.getAndRemove(transHandle, id); ok {
			return data, nil
		}
	}

	suspendBuf := p.suspendBuffer()
	defer p.resumeBuffer(suspendBuf)
	blob := []byte{}
	if err := p.opOpenBlob2(blobId, transHandle); err != nil {
		return nil, err
	}
	blobHandle, _, _, err := p.opResponse()
	if err != nil {
		return nil, err
	}

	var rbuf []byte
	var more_data int32
	more_data = 1
	for more_data != 2 {
		if err = p.opGetSegment(blobHandle); err != nil {
			return nil, err
		}
		more_data, _, rbuf, err = p.opResponse()
		if err != nil {
			// A server-reported error (FbError) arrives in a fully parsed frame, so return
			// it as-is; without this the loop re-issued op_get_segment forever on an error.
			return nil, err
		}
		buf := rbuf
		for len(buf) > 0 {
			// Each segment is a USHORT length followed by data; validate the length before slicing.
			if len(buf) < 2 {
				return nil, fmt.Errorf("firebirdsql: BLOB segment header truncated (%d trailing bytes): %w", len(buf), driver.ErrBadConn)
			}
			ln := int(bytes_to_uint16(buf[0:2]))
			if ln+2 > len(buf) {
				return nil, fmt.Errorf("firebirdsql: BLOB segment length %d exceeds response (%d bytes left): %w", ln, len(buf), driver.ErrBadConn)
			}
			blob = append(blob, buf[2:ln+2]...)
			buf = buf[ln+2:]
		}
	}

	if err = p.opCloseBlob(blobHandle); err != nil {
		return nil, err
	}
	if (p.acceptType & ptype_MASK) == ptype_lazy_send {
		p.lazyResponseCount++
	} else {
		_, _, _, err = p.opResponse()
	}

	return blob, err
}

// advertisedProtocols returns the connect-packet protocol descriptors (one
// 20-byte hex record each) offered to the server. Each record is
// PROTOCOL_VERSION, Arch type (Generic=1), min, max, weight; with wire
// compression enabled the max field of protocol 13+ carries pflag_compress.
func advertisedProtocols(wireCompress bool) []string {
	if wireCompress {
		return []string{
			"0000000a00000001000000000000000500000002", // 10, 1, 0, 5, 2
			"ffff800b00000001000000000000000500000004", // 11, 1, 0, 5, 4
			"ffff800c00000001000000000000000500000006", // 12, 1, 0, 5, 6
			"ffff800d00000001000000000000010500000008", // 13, 1, 0, 0x105, 8
			"ffff800e0000000100000000000001050000000a", // 14, 1, 0, 0x105, 10
			"ffff800f0000000100000000000001050000000c", // 15, 1, 0, 0x105, 12
			"ffff80100000000100000000000001050000000e", // 16, 1, 0, 0x105, 14
			"ffff801100000001000000000000010500000010", // 17, 1, 0, 0x105, 16
			"ffff801200000001000000000000010500000012", // 18, 1, 0, 0x105, 18
			"ffff801300000001000000000000010500000014", // 19, 1, 0, 0x105, 20
		}
	}
	return []string{
		"0000000a00000001000000000000000500000002", // 10, 1, 0, 5, 2
		"ffff800b00000001000000000000000500000004", // 11, 1, 0, 5, 4
		"ffff800c00000001000000000000000500000006", // 12, 1, 0, 5, 6
		"ffff800d00000001000000000000000500000008", // 13, 1, 0, 5, 8
		"ffff800e0000000100000000000000050000000a", // 14, 1, 0, 5, 10
		"ffff800f0000000100000000000000050000000c", // 15, 1, 0, 5, 12
		"ffff80100000000100000000000000050000000e", // 16, 1, 0, 5, 14
		"ffff801100000001000000000000000500000010", // 17, 1, 0, 5, 16
		"ffff801200000001000000000000000500000012", // 18, 1, 0, 5, 18
		"ffff801300000001000000000000000500000014", // 19, 1, 0, 5, 20
	}
}

func (p *wireProtocol) opConnect(dbName string, user string, password string, options map[string]string, clientPublic *big.Int) error {
	p.debugPrint("opConnect")
	mode, err := parseWireCryptMode(options["wire_crypt"])
	if err != nil {
		return err
	}
	// Advertise wire-crypt willingness for any non-disabled policy; required is
	// enforced later in _parse_connect_response.
	wire_crypt := mode != wireCryptDisabled
	wire_compress := wireCompressRequested(options)

	protocols := advertisedProtocols(wire_compress)
	p.packInt(op_connect)
	p.packInt(op_attach)
	p.packInt(3) // CONNECT_VERSION3
	p.packInt(1) // Arch type(GENERIC)
	p.packString(dbName)
	p.packInt(int32(len(protocols)))
	p.packBytes(p.uid(strings.ToUpper(user), password, options["auth_plugin_name"], options["auth_plugin_list"], wire_crypt, clientPublic))
	buf, _ := hex.DecodeString(strings.Join(protocols, ""))
	p.appendBytes(buf)
	_, err = p.sendPackets()
	return err
}

// legacyPasswordHash returns the DES crypt(3) hash without its salt prefix, as
// carried by Legacy_Auth data and the password_enc items. Firebird uses a fixed
// salt and only the first 8 bytes of the password.
func legacyPasswordHash(password string) []byte {
	return []byte(crypt.Crypt(password, "9z")[2:])
}

// passwordItem returns the attach parameter block item that carries the login
// credential, so the password itself stays off the wire. From protocol 13 the
// server authenticates through the auth plugin exchange and discards this item,
// so there is none. Below 13 it's the hash alone: Firebird 2.5 fails a login
// that carries both the plain and the hashed item. The caller passes the tag
// because a DPB and an SPB define their items separately, even where the values
// match.
func (p *wireProtocol) passwordItem(encTag byte, password string) []byte {
	if p.protocolVersion >= PROTOCOL_VERSION13 {
		return nil
	}
	hash := legacyPasswordHash(password)
	return append([]byte{encTag, byte(len(hash))}, hash...)
}

// appendAuthAndTimezone appends auth data and session timezone to a DPB byte slice.
func (p *wireProtocol) appendAuthAndTimezone(dpb []byte) []byte {
	if p.authData != nil {
		dpb = bytes.Join([][]byte{
			dpb,
			{isc_dpb_specific_auth_data, byte(len(p.authData))}, p.authData}, nil)
	}
	if p.timezone != "" {
		tznameBytes := []byte(p.timezone)
		dpb = bytes.Join([][]byte{
			dpb,
			{isc_dpb_session_time_zone, byte(len(tznameBytes))}, tznameBytes}, nil)
	}
	return dpb
}

// appendInlineBlobDPB adds protocol-19 inline blob DPB items when negotiated.
func (p *wireProtocol) appendInlineBlobDPB(dpb []byte) []byte {
	if p.protocolVersion < PROTOCOL_VERSION19 {
		return dpb
	}
	dpb = bytes.Join([][]byte{
		dpb,
		{isc_dpb_max_inline_blob_size, 4}, int32_to_bytes(p.maxInlineBlobSize),
		{isc_dpb_max_blob_cache_size, 4}, int32_to_bytes(p.maxBlobCacheSize),
	}, nil)
	return dpb
}

// appendExecuteTrailers appends protocol 16+ statement timeout, 18+ cursor flags,
// and 19+ inline blob size fields to an op_execute / op_execute2 packet.
func (p *wireProtocol) appendExecuteTrailers() {
	if p.protocolVersion >= PROTOCOL_VERSION16 {
		p.appendBytes(bint32_to_bytes(0)) // p_sqldata_timeout
	}
	if p.protocolVersion >= PROTOCOL_VERSION18 {
		p.appendBytes(bint32_to_bytes(p.cursorFlags))
	}
	if p.protocolVersion >= PROTOCOL_VERSION19 {
		p.appendBytes(bint32_to_bytes(p.maxInlineBlobSize))
	}
}

func (p *wireProtocol) opCreate(dbName string, user string, password string, role string) error {
	p.debugPrint("opCreate")

	p.packInt(op_create)
	p.packInt(0) // Database Object ID
	p.packString(dbName)
	p.packBytes(p.createDPB(user, password, role))
	_, err := p.sendPackets()
	return err
}

// createDPB builds the op_create DPB. isc_dpb_page_size is sent only when
// pageSize is set; otherwise the server uses its default page size.
func (p *wireProtocol) createDPB(user string, password string, role string) []byte {
	encode := []byte(p.charset)
	userBytes := []byte(strings.ToUpper(user))
	roleBytes := []byte(role)
	dpb := bytes.Join([][]byte{
		{isc_dpb_version1},
		{isc_dpb_set_db_charset, byte(len(encode))}, encode,
		{isc_dpb_lc_ctype, byte(len(encode))}, encode,
		{isc_dpb_user_name, byte(len(userBytes))}, userBytes,
		p.passwordItem(isc_dpb_password_enc, password),
		{isc_dpb_sql_role_name, byte(len(roleBytes))}, roleBytes,
		{isc_dpb_sql_dialect, 4}, int32_to_bytes(3),
		{isc_dpb_force_write, 4}, bint32_to_bytes(1),
		{isc_dpb_overwrite, 4}, bint32_to_bytes(1),
	}, nil)
	if p.pageSize > 0 {
		dpb = append(dpb, isc_dpb_page_size, 4)
		dpb = append(dpb, int32_to_bytes(p.pageSize)...)
	}
	dpb = append(dpb, isc_dpb_utf8_filename, 1, 1)

	dpb = p.appendAuthAndTimezone(dpb)
	return p.appendInlineBlobDPB(dpb)
}

// defaultClientVersionValue caches the fallback client version string.
var (
	clientVersionOnce         sync.Once
	defaultClientVersionValue string
)

// defaultClientVersion returns the client version string sent in the attach
// DPB when the client_version connection option is not set: the module
// version when the driver is used as a dependency, or "firebirdsql-go".
func defaultClientVersion() string {
	clientVersionOnce.Do(func() {
		v := "firebirdsql-go"
		if bi, ok := debug.ReadBuildInfo(); ok {
			if bi.Main.Path == "github.com/nakagami/firebirdsql" && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
				v = "firebirdsql-go/" + bi.Main.Version
			}
			for _, d := range bi.Deps {
				if d.Path == "github.com/nakagami/firebirdsql" && d.Version != "" {
					v = "firebirdsql-go/" + d.Version
					break
				}
			}
		}
		defaultClientVersionValue = v
	})
	return defaultClientVersionValue
}

// appendClientInfoDPB adds client identification items (client version, OS
// user, host name) so monitoring tables such as MON$ATTACHMENTS report
// meaningful values for the attachment.
func (p *wireProtocol) appendClientInfoDPB(dpb []byte) []byte {
	for _, item := range []struct {
		tag   byte
		value string
	}{
		{isc_dpb_client_version, p.clientVersion},
		{isc_dpb_os_user, p.osUser},
		{isc_dpb_host_name, p.hostName},
	} {
		if item.value == "" || len(item.value) > 255 {
			continue
		}
		dpb = bytes.Join([][]byte{dpb, {item.tag, byte(len(item.value))}, []byte(item.value)}, nil)
	}
	return dpb
}

func (p *wireProtocol) opAttach(dbName string, user string, password string, role string) error {
	p.debugPrint("opAttach")
	encode := []byte(p.charset)
	userBytes := []byte(strings.ToUpper(user))
	roleBytes := []byte(role)

	processName, err := osext.Executable()
	var processNameBytes []byte
	if err == nil {
		if len(processName) > 255 {
			//limit process name to last 255 symbols
			processName = processName[len(processName)-255:]
		}

		processNameBytes = []byte(processName)
	}
	pid := int32(os.Getpid())

	// Resolve client identification values (DSN options with automatic
	// defaults) so the attach DPB carries them.
	if p.clientVersion == "" {
		p.clientVersion = defaultClientVersion()
	}
	if p.osUser == "" {
		if uid := os.Getuid(); uid >= 0 {
			p.osUser = strconv.Itoa(uid)
		}
	}
	if p.hostName == "" {
		p.hostName, _ = os.Hostname()
	}

	dpb := bytes.Join([][]byte{
		[]byte{isc_dpb_version1},
		[]byte{isc_dpb_sql_dialect, 4}, int32_to_bytes(3),
		[]byte{isc_dpb_lc_ctype, byte(len(encode))}, encode,
		[]byte{isc_dpb_user_name, byte(len(userBytes))}, userBytes,
		p.passwordItem(isc_dpb_password_enc, password),
		[]byte{isc_dpb_sql_role_name, byte(len(roleBytes))}, roleBytes,
		[]byte{isc_dpb_process_id, 4}, int32_to_bytes(pid),
		[]byte{isc_dpb_process_name, byte(len(processNameBytes))}, processNameBytes,
		[]byte{isc_dpb_utf8_filename, 1, 1},
	}, nil)

	dpb = p.appendClientInfoDPB(dpb)
	dpb = p.appendAuthAndTimezone(dpb)
	dpb = p.appendInlineBlobDPB(dpb)

	p.packInt(op_attach)
	p.packInt(0) // Database Object ID
	p.packString(dbName)
	p.packBytes(dpb)
	_, err = p.sendPackets()
	return err
}

// opContAuth sends authData as it is: the caller has it in wire form.
func (p *wireProtocol) opContAuth(authData []byte, authPluginName string, authPluginList string, keys string) error {
	p.debugPrint("opContAuth")
	p.packInt(op_cont_auth)
	p.packBytes(authData)
	p.packString(authPluginName)
	p.packString(authPluginList)
	p.packString(keys)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opCrypt(plugin string) error {
	p.packInt(op_crypt)
	p.packString(plugin)
	p.packString("Symmetric")
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opCryptCallback() error {
	p.debugPrint("opCryptCallback")
	p.packInt(op_crypt_key_callback)
	p.packInt(0)
	p.packInt(int32(BUFFER_LEN))
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opDropDatabase() error {
	p.debugPrint("opDropDatabase")
	p.packInt(op_drop_database)
	p.packInt(p.dbHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opTransaction(tpb []byte) error {
	p.debugPrint("opTransaction")
	p.packInt(op_transaction)
	p.packInt(p.dbHandle)
	p.packBytes(tpb)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opCommit(transHandle int32) error {
	p.debugPrint("opCommit():%d", transHandle)
	p.packInt(op_commit)
	p.packInt(transHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opCommitRetaining(transHandle int32) error {
	p.debugPrint("opCommitRetaining():%d", transHandle)
	p.packInt(op_commit_retaining)
	p.packInt(transHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opRollback(transHandle int32) error {
	p.debugPrint("opRollback():%d", transHandle)
	p.packInt(op_rollback)
	p.packInt(transHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opRollbackRetaining(transHandle int32) error {
	p.debugPrint("opRollbackRetaining():%d", transHandle)
	p.packInt(op_rollback_retaining)
	p.packInt(transHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opAllocateStatement() error {
	p.debugPrint("opAllocateStatement")
	p.packInt(op_allocate_statement)
	p.packInt(p.dbHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opInfoTransaction(transHandle int32, b []byte) error {
	p.debugPrint("opInfoTransaction")
	p.packInt(op_info_transaction)
	p.packInt(transHandle)
	p.packInt(0)
	p.packBytes(b)
	p.packInt(int32(BUFFER_LEN))
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opInfoDatabase(bs []byte) error {
	p.debugPrint("opInfoDatabase")
	p.packInt(op_info_database)
	p.packInt(p.dbHandle)
	p.packInt(0)
	p.packBytes(bs)
	p.packInt(int32(BUFFER_LEN))
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opFreeStatement(stmtHandle int32, mode int32) error {
	p.debugPrint("opFreeStatement:<%v>", stmtHandle)
	p.packInt(op_free_statement)
	p.packInt(stmtHandle)
	p.packInt(mode)
	_, err := p.sendPackets()
	return err
}

// deferFreeStatement queues an op_free_statement to be written in front of
// the next request (see sendPackets), the way fbclient and Jaybird send a
// cursor close: the server's response to it is skipped when the next
// response is read. Only for connections on a lazy-send port type.
func (p *wireProtocol) deferFreeStatement(stmtHandle int32, mode int32) {
	p.debugPrint("deferFreeStatement:<%v>", stmtHandle)
	var pkt [12]byte
	for i, v := range []int32{op_free_statement, stmtHandle, mode} {
		pkt[i*4] = byte(v >> 24)
		pkt[i*4+1] = byte(v >> 16)
		pkt[i*4+2] = byte(v >> 8)
		pkt[i*4+3] = byte(v)
	}
	p.pendingFree = append(p.pendingFree, pkt[:]...)
	p.pendingFreeCount++
}

// dropPendingFree forgets queued frees: for a connection that is being
// closed without another request, the server releases the statements at
// detach.
func (p *wireProtocol) dropPendingFree() {
	p.pendingFree = nil
	p.pendingFreeCount = 0
}

// skipDeferredResponses consumes the op_response packets owed for deferred
// requests that precede the response a reader expects. Server errors from the
// deferred operations are ignored, while wire errors are returned. b is the
// operation code just read; the returned code is the first one that isn't owed.
func (p *wireProtocol) skipDeferredResponses(b []byte) ([]byte, error) {
	var err error
	for bytes_to_bint32(b) == op_response && p.lazyResponseCount > 0 {
		p.lazyResponseCount--
		if _, _, _, err = p._parse_op_response(); err != nil {
			var fbErr *FbError
			if !errors.As(err, &fbErr) {
				return b, err
			}
		}
		if b, err = p.recvPackets(4); err != nil {
			return b, err
		}
	}
	return b, nil
}

// opPrepareStatement sends query, already converted to the connection charset by encodeString.
func (p *wireProtocol) opPrepareStatement(stmtHandle int32, transHandle int32, query []byte) error {
	p.debugPrint("opPrepareStatement():%d,%d", transHandle, stmtHandle)

	bs := bytes.Join([][]byte{
		[]byte{isc_info_sql_stmt_type},
		_INFO_SQL_SELECT_DESCRIBE_VARS(),
	}, nil)
	p.packInt(op_prepare_statement)
	p.packInt(transHandle)
	p.packInt(stmtHandle)
	p.packInt(3) // dialect = 3
	p.packBytes(query)
	p.packBytes(bs)
	p.packInt(int32(BUFFER_LEN))
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opInfoSql(stmtHandle int32, vars []byte) error {
	p.debugPrint("opInfoSql")
	p.packInt(op_info_sql)
	p.packInt(stmtHandle)
	p.packInt(0)
	p.packBytes(vars)
	p.packInt(int32(BUFFER_LEN))
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opExecute(stmt *firebirdsqlStmt, params []driver.Value, inputXsqlda []xSQLVAR) error {
	stmtHandle := stmt.stmtHandle
	transHandle := stmt.fc.tx.transHandle
	p.debugPrint("opExecute():%d,%d,%v", transHandle, stmtHandle, params)
	p.packInt(op_execute)
	p.packInt(stmtHandle)
	p.packInt(transHandle)

	if len(params) == 0 {
		p.packInt(0) // packBytes([])
		p.packInt(0)
		p.packInt(0)
	} else {
		blr, values, err := p.paramsToBlr(transHandle, params, p.protocolVersion, inputXsqlda)
		if err != nil {
			p.buf = p.buf[:0] // drop the packed op_execute2 header (see opExecute)
			return err
		}
		p.packBytes(blr)
		p.packInt(0)
		p.packInt(1)
		p.appendBytes(values)
	}
	p.appendExecuteTrailers()
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opExecute2(stmt *firebirdsqlStmt, params []driver.Value, outputBlr []byte, inputXsqlda []xSQLVAR) error {
	stmtHandle := stmt.stmtHandle
	transHandle := stmt.fc.tx.transHandle
	p.debugPrint("opExecute2")
	p.packInt(op_execute2)
	p.packInt(stmtHandle)
	p.packInt(transHandle)

	if len(params) == 0 {
		p.packInt(0) // packBytes([])
		p.packInt(0)
		p.packInt(0)
	} else {
		blr, values, err := p.paramsToBlr(transHandle, params, p.protocolVersion, inputXsqlda)
		if err != nil {
			// Nothing was sent, but the op_execute header is already in the
			// packet buffer — drop it or the next statement desyncs the wire.
			p.buf = p.buf[:0]
			return err
		}
		p.packBytes(blr)
		p.packInt(0)
		p.packInt(1)
		p.appendBytes(values)
	}

	p.packBytes(outputBlr)
	p.packInt(0)

	p.appendExecuteTrailers()

	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opFetch(stmtHandle int32, blr []byte) error {
	p.debugPrint("opFetch")
	p.packInt(op_fetch)
	p.packInt(stmtHandle)
	p.packBytes(blr)
	p.packInt(0)
	p.packInt(fetchRowBatchSize)
	_, err := p.sendPackets()
	return err
}

// opGetSlice fetches one array slice (op_get_slice → op_slice) and returns
// the slice data in element-wise wire encoding.
func (p *wireProtocol) opGetSlice(transHandle int32, arrayID int64, meta *ArrayMeta) ([]byte, error) {
	appLen := arraySliceGetLength(meta, meta.Dimensions)
	if appLen <= 0 || appLen > maxWirePayload {
		return nil, fmt.Errorf("firebirdsql: array slice length %d out of range", appLen)
	}
	p.debugPrint("opGetSlice():%d,%d", transHandle, arrayID)
	p.packInt(op_get_slice)
	p.packInt(transHandle)
	p.buf = append(p.buf, bint64_to_bytes(arrayID)...)
	p.packInt(int32(appLen))
	p.packBytes(generateSDL(meta, meta.Dimensions, true))
	p.packBytes(nil)
	p.packBytes(nil)
	if _, err := p.sendPackets(); err != nil {
		return nil, err
	}
	return p.opSliceResponse(meta)
}

// opPutSlice stores one array slice (op_put_slice) and returns the array id
// the server assigned (carried in the op_response object id, like a blob id).
// Both p_slc_length fields carry the application-buffer length (elements ×
// stride); the slice itself is appended element-wise in wire encoding. The
// element count the server derives is length/stride, so a short data buffer
// encodes the driver's partial-write semantics (missing tail elements stored
// as zeros).
//
// Like createBlob, this runs while an op_execute packet is partially packed:
// suspend the pending buffer, round-trip the slice, then resume packing.
func (p *wireProtocol) opPutSlice(transHandle int32, meta *ArrayMeta, data []byte, elementCount int) (int64, error) {
	appLen := arraySliceAppLength(meta, meta.Dimensions)
	if appLen <= 0 || appLen > maxWirePayload || len(data) > maxWirePayload {
		return 0, fmt.Errorf("firebirdsql: array slice length %d out of range", appLen)
	}
	wire := padSliceWire(meta, data, elementCount)
	p.debugPrint("opPutSlice():%d,%d,%d", transHandle, appLen, len(wire))
	buf := p.suspendBuffer()
	p.packInt(op_put_slice)
	p.packInt(transHandle)
	p.buf = append(p.buf, bint64_to_bytes(0)...)
	p.packInt(int32(appLen))
	p.packBytes(generateSDL(meta, meta.Dimensions, false))
	p.packBytes(nil)
	p.packInt(int32(appLen))
	p.buf = append(p.buf, wire...) // element-wise wire form; every element is 4-aligned
	if _, err := p.sendPackets(); err != nil {
		p.resumeBuffer(buf)
		return 0, err
	}
	_, oid, _, err := p.opResponse()
	if err != nil {
		p.resumeBuffer(buf)
		return 0, err
	}
	p.resumeBuffer(buf)
	arrayID := bytes_to_bint64(oid)
	if arrayID == 0 {
		return 0, fmt.Errorf("firebirdsql: array put failed: server returned array id 0")
	}
	return arrayID, nil
}

// opSliceResponse parses an op_slice response: two lengths (p_slr_length and
// the slice lstr_length, both in application-buffer units) followed by the
// element-wise wire data. The element count is lstr_length divided by the
// application element stride; each element is read in its wire form and the
// result is returned as the flat element-wise buffer decodeSliceElements
// consumes. Encoding verified against Firebird's remote/protocol.cpp
// (xdr_slice) and common/xdr.cpp (xdr_datum).
func (p *wireProtocol) opSliceResponse(meta *ArrayMeta) ([]byte, error) {
	b, err := p.recvPackets(4)
	if err != nil {
		return nil, err
	}
	for bytes_to_bint32(b) == op_dummy {
		b, err = p.recvPackets(4)
		if err != nil {
			return nil, err
		}
	}
	if b, err = p.skipDeferredResponses(b); err != nil {
		return nil, err
	}
	switch bytes_to_bint32(b) {
	case op_slice_response:
		// fall through to the parser below
	case op_response:
		_, _, buf, err := p._parse_op_response()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("firebirdsql: array slice request failed: %s", buf)
	default:
		return nil, NewErrOpResonse(bytes_to_bint32(b))
	}

	b, err = p.recvPackets(8)
	if err != nil {
		return nil, err
	}
	slrLen := int(bytes_to_bint32(b[0:4]))
	lstrLen := int(bytes_to_bint32(b[4:8]))
	if lstrLen < 0 || slrLen < 0 || lstrLen > maxWirePayload {
		return nil, fmt.Errorf("firebirdsql: slice length %d/%d out of range: %w", slrLen, lstrLen, driver.ErrBadConn)
	}
	if lstrLen == 0 {
		return nil, nil
	}

	stride := arrayGetElementStride(meta)
	if stride < 1 {
		return nil, fmt.Errorf("firebirdsql: invalid array element stride %d", stride)
	}
	count := lstrLen / stride
	if max := allElementsCount(meta.Dimensions); max > 0 && count > max {
		return nil, fmt.Errorf("firebirdsql: slice reports %d elements, column declares %d: %w", count, max, driver.ErrBadConn)
	}

	elemLen, varying := sliceWireElementSize(meta)
	data := make([]byte, 0, count*elemLen)
	for i := 0; i < count; i++ {
		if varying {
			lenBuf, err := p.recvPackets(4) // XDR-encoded element length
			if err != nil {
				return nil, err
			}
			l := int(bytes_to_bint32(lenBuf))
			if l < 0 || l > int(meta.FieldBytes) || l > maxWirePayload {
				return nil, fmt.Errorf("firebirdsql: array varchar element length %d out of range: %w", l, driver.ErrBadConn)
			}
			elemData, err := p.recvPacketsAlignment(l)
			if err != nil {
				return nil, err
			}
			data = append(data, lenBuf...)
			data = append(data, elemData...)
			continue
		}
		chunk, err := p.recvPacketsAlignment(elemLen)
		if err != nil {
			return nil, err
		}
		data = append(data, chunk...)
	}
	return data, nil
}

// opFetchScroll sends op_fetch_scroll (protocol 18+) for a scrollable cursor.
func (p *wireProtocol) opFetchScroll(stmtHandle int32, blr []byte, orientation int32, offset int32, count int32) error {
	p.debugPrint("opFetchScroll")
	p.packInt(op_fetch_scroll)
	p.packInt(stmtHandle)
	p.packBytes(blr)
	p.packInt(0) // message number
	p.packInt(count)
	p.packInt(orientation)
	p.packInt(offset)
	_, err := p.sendPackets()
	return err
}

// readRow decodes a single row from the wire. Pre-V13 protocols interleave
// per-column null flags; V13+ uses a leading null bitmap.
func (p *wireProtocol) readRow(xsqlda []xSQLVAR) ([]driver.Value, error) {
	r := make([]driver.Value, len(xsqlda))
	if p.protocolVersion < PROTOCOL_VERSION13 {
		for i, x := range xsqlda {
			var ln int
			if x.ioLength() < 0 {
				b, err := p.recvPackets(4)
				if err != nil {
					return nil, err
				}
				ln = int(bytes_to_bint32(b))
			} else {
				ln = x.ioLength()
			}
			// ln comes from the wire (variable-length columns) or the describe (fixed ones).
			// Reject rather than clamp: this is a streaming read, so under-consuming desyncs the wire.
			if ln < 0 || ln > maxWirePayload {
				return nil, fmt.Errorf("firebirdsql: column data length %d out of range: %w", ln, driver.ErrBadConn)
			}
			rawValue, err := p.recvPacketsAlignment(ln)
			if err != nil {
				return nil, err
			}
			nullFlag, err := p.recvPackets(4)
			if err != nil {
				return nil, err
			}
			if bytes_to_bint32(nullFlag) == 0 { // Not NULL
				r[i], err = x.value(rawValue, p.timezone, p.charset)
				if err != nil {
					return nil, err
				}
			}
		}
	} else { // V13+ sends a null bitmap upfront instead of per-column null flags
		n := (len(xsqlda) + 7) / 8
		nullBytes, err := p.recvPacketsAlignment(n)
		if err != nil {
			return nil, err
		}
		for i, x := range xsqlda {
			if nullBytes[i/8]&(1<<(i%8)) != 0 {
				continue
			}
			var ln int
			if x.ioLength() < 0 {
				b, err := p.recvPackets(4)
				if err != nil {
					return nil, err
				}
				ln = int(bytes_to_bint32(b))
			} else {
				ln = x.ioLength()
			}
			// Same guard as the branch above.
			if ln < 0 || ln > maxWirePayload {
				return nil, fmt.Errorf("firebirdsql: column data length %d out of range: %w", ln, driver.ErrBadConn)
			}
			rawValue, err := p.recvPacketsAlignment(ln)
			if err != nil {
				return nil, err
			}
			r[i], err = x.value(rawValue, p.timezone, p.charset)
			if err != nil {
				return nil, err
			}
		}
	}
	return r, nil
}

// opFetchResponse reads rows from a fetch response, returning them as a slice.
func (p *wireProtocol) opFetchResponse(stmtHandle int32, transHandle int32, xsqlda []xSQLVAR) ([][]driver.Value, bool, error) {
	p.debugPrint("opFetchResponse")
	b, err := p.recvPackets(4)
	if err != nil {
		return nil, false, fmt.Errorf("firebirdsql: reading fetch response header: %w", errors.Join(err, driver.ErrBadConn))
	}
	for bytes_to_bint32(b) == op_dummy {
		if b, err = p.recvPackets(4); err != nil {
			return nil, false, fmt.Errorf("firebirdsql: reading fetch response header: %w", errors.Join(err, driver.ErrBadConn))
		}
	}

	if b, err = p.skipDeferredResponses(b); err != nil {
		return nil, false, fmt.Errorf("firebirdsql: reading fetch response header: %w", errors.Join(err, driver.ErrBadConn))
	}
	b, err = p.consumeInlineBlobsStarting(b)
	if err != nil {
		return nil, false, err
	}
	if bytes_to_bint32(b) != op_fetch_response {
		if bytes_to_bint32(b) == op_response {
			_, _, _, parseErr := p._parse_op_response()
			if parseErr != nil {
				return nil, false, parseErr
			}
			// op_response with an empty status vector is still unexpected here.
			return nil, false, errors.New("opFetchResponse:Internal Error")
		}
		return nil, false, errors.New("opFetchResponse:Internal Error")
	}
	b, err = p.recvPackets(8)
	if err != nil {
		return nil, false, err
	}
	status := bytes_to_bint32(b[:4])
	count := int(bytes_to_bint32(b[4:8]))
	if count < 0 {
		return nil, false, fmt.Errorf("firebirdsql: fetch response row count %d out of range: %w", count, driver.ErrBadConn)
	}
	// Cap the pre-allocation at fetchRowBatchSize (the rows one op_fetch requests).
	// The append loop is data-driven, so this bounds only initial capacity, not the result.
	rows := make([][]driver.Value, 0, min(count, fetchRowBatchSize))

	for count > 0 {
		r, err2 := p.readRow(xsqlda)
		if err2 != nil {
			return nil, false, err2
		}
		rows = append(rows, r)

		// Read the next packet opcode before committing to a 12-byte read.
		// Firebird can send op_response (an error) here instead of another
		// op_fetch_response continuation header, which would desynchronise
		// the protocol if we consumed the bytes blindly.
		b, err = p.recvPackets(4)
		if err != nil {
			return nil, false, err
		}
		b, err = p.consumeInlineBlobsStarting(b)
		if err != nil {
			return nil, false, err
		}
		nextOp := bytes_to_bint32(b)
		if nextOp == op_response {
			// An error occurred mid-batch; parse it and surface it.
			_, _, _, parseErr := p._parse_op_response()
			if parseErr != nil {
				return nil, false, parseErr
			}
			return nil, false, errors.New("opFetchResponse:Internal Error")
		}
		if nextOp != op_fetch_response {
			return nil, false, fmt.Errorf("opFetchResponse: unexpected op %d", nextOp)
		}
		b, err = p.recvPackets(8)
		if err != nil {
			return nil, false, err
		}
		status = bytes_to_bint32(b[:4])
		count = int(bytes_to_bint32(b[4:8]))
	}

	return rows, status != 100, err
}

func (p *wireProtocol) opDetach() error {
	p.debugPrint("opDetach")
	p.packInt(op_detach)
	p.packInt(p.dbHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opOpenBlob(blobId []byte, transHandle int32) error {
	p.debugPrint("opOpenBlob")
	p.packInt(op_open_blob)
	p.packInt(transHandle)
	p.appendBytes(blobId)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opOpenBlob2(blobId []byte, transHandle int32) error {
	p.debugPrint("opOpenBlob2")
	p.packInt(op_open_blob2)
	p.packInt(0)
	p.packInt(transHandle)
	p.appendBytes(blobId)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opCreateBlob2(transHandle int32) error {
	p.debugPrint("opCreateBlob2")
	p.packInt(op_create_blob2)
	p.packInt(0)
	p.packInt(transHandle)
	p.packInt(0)
	p.packInt(0)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opGetSegment(blobHandle int32) error {
	p.debugPrint("opGetSegment")
	p.packInt(op_get_segment)
	p.packInt(blobHandle)
	p.packInt(int32(BLOB_SEGMENT_SIZE))
	p.packInt(0)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opPutSegment(blobHandle int32, seg_data []byte) error {
	p.debugPrint("opPutSegment")
	ln := len(seg_data)
	p.packInt(op_put_segment)
	p.packInt(blobHandle)
	p.packInt(int32(ln))
	p.packInt(int32(ln))
	p.appendBytes(seg_data)
	padding := [3]byte{0x0, 0x0, 0x0}
	p.appendBytes(padding[:((4 - ln) & 3)])
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opCloseBlob(blobHandle int32) error {
	p.debugPrint("opCloseBlob")
	p.packInt(op_close_blob)
	p.packInt(blobHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opResponse() (int32, []byte, []byte, error) {
	p.debugPrint("opResponse")
	b, err := p.recvPackets(4)
	if err != nil {
		return 0, nil, nil, err
	}
	for bytes_to_bint32(b) == op_dummy {
		if b, err = p.recvPackets(4); err != nil {
			return 0, nil, nil, err
		}
	}
	for bytes_to_bint32(b) == op_crypt_key_callback {

		err = p.opCryptCallback()
		if err != nil {
			return 0, nil, nil, err
		}

		if _, err = p.recvPackets(12); err != nil {
			return 0, nil, nil, err
		}
		if b, err = p.recvPackets(4); err != nil {
			return 0, nil, nil, err
		}

	}
	if b, err = p.skipDeferredResponses(b); err != nil {
		return 0, nil, nil, err
	}

	if bytes_to_bint32(b) != op_response {
		if bytes_to_bint32(b) == op_cont_auth {
			// Its body is left unread: see opAttachResponse.
			return 0, nil, nil, errLoginRefused
		}
		return 0, nil, nil, NewErrOpResonse(bytes_to_bint32(b))
	}
	return p._parse_op_response()
}

// abandonReadTimeout bounds a blocking op_response read on a connection that is being
// abandoned (cancel-ack drain or teardown). See opResponseTimeout. It is a var (not a const)
// only so tests can shorten it; production code never reassigns it.
var abandonReadTimeout = 10 * time.Second

// opResponseTimeout reads an op_response bounded by a fixed OS-level deadline (relative to
// now, no context). It is used where the connection is effectively being abandoned and a
// silent wire must not hang the caller: cancelAndDrain's cancel-ack read, and the teardown
// reads (statement/cursor close, autocommit commit-retaining, rollback, detach) that
// database/sql's awaitDone goroutine can reach automatically when a QueryContext deadline
// fires mid-fetch. The deadline is cleared on return regardless. On timeout the response
// is still owed on the wire, so the protocol is marked desynced: IsValid then reports the
// connection as unusable and database/sql discards it instead of pooling it.
func (p *wireProtocol) opResponseTimeout(d time.Duration) (int32, []byte, []byte, error) {
	p.conn.SetDeadline(time.Now().Add(d))
	defer p.conn.SetDeadline(time.Time{})
	h, oid, buf, err := p.opResponse()
	if errors.Is(err, os.ErrDeadlineExceeded) {
		p.desynced.Store(true)
	}
	return h, oid, buf, err
}

func (p *wireProtocol) opSqlResponse(xsqlda []xSQLVAR) ([]driver.Value, error) {
	p.debugPrint("opSqlResponse")
	b, err := p.recvPackets(4)
	if err != nil {
		return nil, err
	}
	for bytes_to_bint32(b) == op_dummy {
		b, err = p.recvPackets(4)
		if err != nil {
			return nil, err
		}
	}
	if b, err = p.skipDeferredResponses(b); err != nil {
		return nil, err
	}
	b, err = p.consumeInlineBlobsStarting(b)
	if err != nil {
		return nil, err
	}

	if bytes_to_bint32(b) != op_sql_response {
		return nil, errors.New("Error op_sql_response")
	}

	b, err = p.recvPackets(4)
	if err != nil {
		return nil, err
	}
	count := int(bytes_to_bint32(b))
	if count == 0 {
		return nil, nil
	}

	return p.readRow(xsqlda)
}

func (p *wireProtocol) createBlob(value []byte, transHandle int32) ([]byte, error) {
	buf := p.suspendBuffer()
	p.opCreateBlob2(transHandle)
	blobHandle, blobId, _, err := p.opResponse()
	if err != nil {
		p.resumeBuffer(buf)
		return blobId, err
	}

	for i := 0; i < len(value); i += BLOB_SEGMENT_SIZE {
		end := i + BLOB_SEGMENT_SIZE
		if end > len(value) {
			end = len(value)
		}
		if err = p.opPutSegment(blobHandle, value[i:end]); err != nil {
			p.resumeBuffer(buf)
			return blobId, err
		}
		_, _, _, err = p.opResponse()
		if err != nil {
			p.resumeBuffer(buf)
			return blobId, err
		}
	}

	if err = p.opCloseBlob(blobHandle); err != nil {
		p.resumeBuffer(buf)
		return nil, err
	}
	_, _, _, err = p.opResponse()

	p.resumeBuffer(buf)
	return blobId, err
}

// isArrayParamNull reports whether a bound parameter value represents a SQL
// NULL array (an explicit nil, or an ArrayValue with no elements).
func isArrayParamNull(param driver.Value) bool {
	if param == nil {
		return true
	}
	av, ok := param.(ArrayValue)
	return ok && av.Elements == nil
}

// paramsToBlr converts parameters to BLR type descriptors and serialized values for the wire protocol.
// inputXsqlda contains the server-reported types for bind parameters (from isc_info_sql_bind).
// It is used to select the correct encoding for time.Time values: TIMESTAMP/TIME (without TZ)
// columns are encoded as local wall clock time to preserve round-trip correctness when time.Local != UTC.
func (p *wireProtocol) paramsToBlr(transHandle int32, params []driver.Value, protocolVersion int32, inputXsqlda []xSQLVAR) ([]byte, []byte, error) {
	var v, blr []byte

	ln := len(params) * 2
	// Each param contributes a type descriptor + null indicator pair, plus a header and terminator entry.
	blrList := make([][]byte, 0, len(params)*2+2)
	// Each param contributes a value entry; pre-v13 also adds a null flag per param.
	valuesList := make([][]byte, 0, len(params)*2)
	blrList = append(blrList, []byte{5, 2, 4, 0, byte(ln & 255), byte(ln >> 8)})

	if protocolVersion >= PROTOCOL_VERSION13 {
		n := (len(params) + 7) / 8
		if n%4 != 0 { // padding
			n += 4 - n%4
		}
		nullBytes := make([]byte, n)
		for i, param := range params {
			if isArrayParamNull(param) {
				nullBytes[i/8] |= 1 << (i % 8)
			}
		}
		valuesList = append(valuesList, nullBytes)
	}

	for i, param := range params {
		if isArrayParamNull(param) {
			param = nil
		}
		switch f := param.(type) {
		case string:
			b, err := p.encodeString(f)
			if err != nil {
				return nil, nil, fmt.Errorf("firebirdsql: parameter %d: %w", i+1, err)
			}
			if len(b) < MAX_CHAR_LENGTH {
				blr, v = _bytesToBlr(b)
			} else {
				v, _ = p.createBlob(b, transHandle)
				blr = []byte{9, 0}
			}
		case int:
			blr, v = _int32ToBlr(int32(f))
		case int16:
			blr, v = _int32ToBlr(int32(f))
		case int32:
			blr, v = _int32ToBlr(f)
		case int64:
			blr, v = _int64ToBlr(int64(f))
		case float64:
			blr, v = _float64ToBlr(float64(f))
		case time.Time:
			var bindType int
			if i < len(inputXsqlda) {
				bindType = inputXsqlda[i].sqltype
			}
			switch bindType {
			case SQL_TYPE_TIME:
				blr, v = _timeToBlrNoTZ(f)
			case SQL_TYPE_DATE:
				blr, v = _dateToBlr(f)
			case SQL_TYPE_TIMESTAMP:
				blr, v = _timestampToBlrNoTZ(f)
			case SQL_TYPE_TIME_TZ:
				blr, v = _timeToBlr(f, protocolVersion, p.timezone)
			case SQL_TYPE_TIMESTAMP_TZ:
				blr, v = _timestampToBlr(f, protocolVersion, p.timezone)
			default:
				// no bind metadata: fall back to Year()==0 heuristic
				if f.Year() == 0 {
					blr, v = _timeToBlr(f, protocolVersion, p.timezone)
				} else {
					blr, v = _timestampToBlr(f, protocolVersion, p.timezone)
				}
			}
		case bool:
			if f {
				v = []byte{1, 0, 0, 0}
			} else {
				v = []byte{0, 0, 0, 0}
			}
			blr = []byte{23}
		case nil:
			v = []byte{}
			blr = []byte{14, 0, 0}
		case []byte:
			if len(f) < MAX_CHAR_LENGTH {
				blr, v = _bytesToBlr(f)
			} else {
				v, _ = p.createBlob(f, transHandle)
				blr = []byte{9, 0}
			}
		case ArrayValue:
			// The column metadata resolved at prepare time is authoritative:
			// it names the target column for the slice descriptor and carries
			// the declared dimensions.
			var meta *ArrayMeta
			if i < len(inputXsqlda) {
				meta = inputXsqlda[i].arrayMeta
			}
			if meta == nil {
				return nil, nil, fmt.Errorf("firebirdsql: array parameter %d: column metadata unavailable", i+1)
			}
			data, err := p.encodeSliceElements(meta, f.Elements)
			if err != nil {
				return nil, nil, fmt.Errorf("firebirdsql: array parameter %d: %w", i+1, err)
			}
			arrayID, err := p.opPutSlice(transHandle, meta, data, len(f.Elements))
			if err != nil {
				return nil, nil, fmt.Errorf("firebirdsql: array parameter %d: %w", i+1, err)
			}
			blr = []byte{9, 0} // quad: the 8-byte array id
			v = bint64_to_bytes(arrayID)
		default:
			// can't convert directory
			b := str_to_bytes(fmt.Sprintf("%v", f))
			if len(b) < MAX_CHAR_LENGTH {
				blr, v = _bytesToBlr(b)
			} else {
				v, _ = p.createBlob(b, transHandle)
				blr = []byte{9, 0}
			}
		}
		valuesList = append(valuesList, v)
		if protocolVersion < PROTOCOL_VERSION13 {
			if param == nil {
				valuesList = append(valuesList, []byte{0xff, 0xff, 0xff, 0xff})
			} else {
				valuesList = append(valuesList, []byte{0, 0, 0, 0})
			}
		}
		blrList = append(blrList, blr)
		blrList = append(blrList, []byte{7, 0})
	}
	blrList = append(blrList, []byte{255, 76}) // [blr_end, blr_eoc]

	blr = bytes.Join(blrList, nil)
	v = bytes.Join(valuesList, nil)

	return blr, v, nil
}

func (p *wireProtocol) debugPrint(s string, a ...interface{}) {
	if os.Getenv("FB_DEBUG") == "" {
		return
	}
	if len(a) > 0 {
		for i, arg := range a {
			if b, ok := arg.([]byte); ok && len(b) > 64 {
				a[i] = fmt.Sprintf("(%d bytes) %v...", len(b), b[:64])
			}
		}
		s = fmt.Sprintf(s, a...)
	}
	fmt.Fprintf(os.Stderr, "[fb-debug] %s\n", s)
}

func (p *wireProtocol) opConnectRequest() error {
	p.debugPrint("opConnectRequest()")
	p.packInt(op_connect_request)
	p.packInt(p_req_async)
	p.packInt(p.dbHandle)
	p.packInt(partner_identification)
	_, err := p.sendPackets()
	if err == nil {
		err = p.conn.Flush()
	}
	return err
}

func (p *wireProtocol) opQueEvents(auxHandle int32, epb []byte, eventId int32) error {
	p.debugPrint("opQueEvents():%d %d", auxHandle, eventId)
	p.packInt(op_que_events)
	p.packInt(auxHandle)
	p.packBytes(epb)
	p.packInt(address_of_ast_routine)
	p.packInt(argument_to_ast_routine)
	p.packInt(eventId)
	_, err := p.sendPackets()
	if err == nil {
		err = p.conn.Flush()
	}
	return err
}

func (p *wireProtocol) opCancelEvents(eventID int32) error {
	p.debugPrint("opCancelEvents():%d", eventID)
	p.packInt(op_cancel_events)
	p.packInt(p.dbHandle)
	p.packInt(eventID)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opCancel(kind int) error {
	p.debugPrint("opCancel")
	// Out-of-band cancel may run from withCancelWatcher concurrently with a
	// main-goroutine read (including op_crypt_key_callback writes), so encode on
	// the stack and serialize through writeBytesAndFlush without touching p.buf,
	// pendingFree, or lazyResponseCount.
	var pkt [8]byte
	binary.BigEndian.PutUint32(pkt[0:4], uint32(op_cancel))
	binary.BigEndian.PutUint32(pkt[4:8], uint32(kind))
	_, err := p.writeBytesAndFlush(pkt[:])
	return err
}

// encodeString converts str to the connection charset. Call it before packing a
// request: an error must not leave half a packet in the buffer.
func (p *wireProtocol) encodeString(str string) ([]byte, error) {
	b, err := encodeCharset(str, p.charset)
	if errors.Is(err, errUnsupportedCharset) {
		return []byte(str), nil // UTF8, NONE or no converter: send as is
	}
	return b, err
}

func (p *wireProtocol) opServiceAttach() error {
	p.debugPrint("opServiceAttach()")
	p.packInt(op_service_attach)
	p.packInt(0)
	p.packString("service_mgr")

	userBytes := []byte(p.user)
	spb := bytes.Join([][]byte{
		{isc_spb_version, isc_spb_current_version},
		{isc_spb_user_name, byte(len(userBytes))}, userBytes,
		p.passwordItem(isc_spb_password_enc, p.password),
		{isc_spb_utf8_filename, 1, 1},
	}, nil)
	if p.authData != nil {
		spb = bytes.Join([][]byte{
			spb,
			{isc_spb_specific_auth_data, byte(len(p.authData))}, p.authData}, nil)
	}
	p.packBytes(spb)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opServiceDetach() error {
	p.debugPrint("opServiceDetach()")
	p.packInt(op_service_detach)
	p.packInt(p.dbHandle)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opServiceInfo(spb []byte, srb []byte, bufferLength int32) error {
	p.debugPrint("opServiceInfo(%v, %v, %v)", spb, srb, bufferLength)
	if bufferLength <= 0 {
		bufferLength = BUFFER_LEN
	}
	p.packInt(op_service_info)
	p.packInt(p.dbHandle)
	p.packInt(0)
	p.packBytes(spb)
	p.packBytes(srb)
	p.packInt(bufferLength)
	_, err := p.sendPackets()
	return err
}

func (p *wireProtocol) opServiceStart(spb []byte) error {
	p.debugPrint("opServiceStart(%v)", spb)
	p.packInt(op_service_start)
	p.packInt(p.dbHandle)
	p.packInt(0)
	p.packBytes(spb)
	_, err := p.sendPackets()
	return err
}
