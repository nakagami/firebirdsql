/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2013-2019 Hajime Nakagami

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
	"errors"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"time"
)

type firebirdsqlConn struct {
	wp                 *wireProtocol
	tx                 *firebirdsqlTx
	dsn                *firebirdDsn
	columnNameToLower  bool
	isAutocommit       bool
	clientPublic       *big.Int
	clientSecret       *big.Int
	transactionSet     map[*firebirdsqlTx]struct{}
	resolvingArrayMeta bool // guards the internal array-metadata queries against recursion
}

var valuerType = reflect.TypeOf((*driver.Valuer)(nil)).Elem()

// CheckNamedValue implements driver.NamedValueChecker. It lets ArrayValue
// through untouched (it is encoded during parameter packing, where the column
// metadata is available), resolves driver.Valuer arguments, and converts Go
// slices and arrays into array values. Byte sequences are the exception:
// []byte, named byte slices (json.RawMessage, net.IP) and fixed-size byte
// arrays (a sha256 sum) are binary arguments. Everything else goes to the
// standard converter.
func (fc *firebirdsqlConn) CheckNamedValue(nv *driver.NamedValue) error {
	if av, ok := nv.Value.(ArrayValue); ok {
		nv.Value = av
		return nil
	}
	if v, ok := nv.Value.(driver.Valuer); ok {
		// Like the standard converter: a nil pointer whose Value method has a
		// value receiver is NULL; calling it would panic.
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() &&
			rv.Type().Elem().Implements(valuerType) {
			nv.Value = nil
			return nil
		}
		resolved, err := v.Value()
		if err != nil {
			return err
		}
		if av, ok := resolved.(ArrayValue); ok {
			nv.Value = av
			return nil
		}
		cv, err := driver.DefaultParameterConverter.ConvertValue(resolved)
		if err != nil {
			return err
		}
		nv.Value = cv
		return nil
	}
	rv := reflect.ValueOf(nv.Value)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		// A byte sequence is a binary argument, not an array: []byte and
		// named byte slices (json.RawMessage, net.IP, sql.RawBytes) go to the
		// standard converter, fixed-size byte arrays (a sha256 sum) are
		// copied into a []byte.
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			if rv.Kind() == reflect.Array {
				b := make([]byte, rv.Len())
				for i := range b {
					b[i] = byte(rv.Index(i).Uint())
				}
				nv.Value = b
				return nil
			}
			break
		}
		getter, err := getArrayEncodeType(nv.Value)
		if err != nil {
			return err
		}
		elements, _, err := elementsFromGetter(getter, nil)
		if err != nil {
			return err
		}
		nv.Value = ArrayValue{Elements: elements}
		return nil
	}
	cv, err := driver.DefaultParameterConverter.ConvertValue(nv.Value)
	if err != nil {
		return err
	}
	nv.Value = cv
	return nil
}

// WireCipher returns the name of the wire-encryption cipher negotiated for this
// connection ("ChaCha64", "ChaCha", or "Arc4"), or an empty string when the
// connection is unencrypted (plaintext). Because the concrete connection type
// is unexported, applications reach it through the database/sql layer by
// asserting sql.Conn.Raw to an interface:
//
//	conn.Raw(func(dc any) error {
//	    cipher := dc.(interface{ WireCipher() string }).WireCipher()
//	    ...
//	})
func (fc *firebirdsqlConn) WireCipher() string {
	return fc.wp.conn.plugin
}

// ProtocolVersion returns the negotiated Firebird wire protocol version
// (for example 13, 18, or 19). Reach it through sql.Conn.Raw the same way as WireCipher.
func (fc *firebirdsqlConn) ProtocolVersion() int {
	return int(fc.wp.protocolVersion)
}

// IsValid implements driver.Validator. database/sql calls it before returning
// the connection to the pool: a connection whose wire was left mid-exchange (a
// bounded read gave up, a context ended during a round-trip, or a batch request's
// replies could not be read in full) is discarded instead of serving the next query
// with the previous exchange's late response. So is a connection that ran out of
// server handles, which would fail every later prepare.
// Unlike driver.ErrBadConn this does not make database/sql retry the statement.
func (fc *firebirdsqlConn) IsValid() bool {
	return !fc.wp.desynced.Load() && !fc.wp.handlesExhausted.Load()
}

// errConnDesynced is returned instead of writing to a connection whose wire is desynced.
// It wraps driver.ErrBadConn so a held sql.Conn is closed.
var errConnDesynced = fmt.Errorf("firebirdsql: connection is out of step with the server: %w", driver.ErrBadConn)

// checkWire returns errConnDesynced when the wire is desynced.
func (fc *firebirdsqlConn) checkWire() error {
	if fc.wp.desynced.Load() {
		return errConnDesynced
	}
	return nil
}

// beginIfNeeded verifies the wire is synced and begins the lazy transaction if
// needed, promoting pre-execution wire desyncs to driver.ErrBadConn.
func (fc *firebirdsqlConn) beginIfNeeded() error {
	if err := fc.checkWire(); err != nil {
		return err
	}
	if !fc.tx.needBegin {
		return nil
	}
	return fc.wp.preExecErr(fc.tx.begin())
}

// ============ driver.Conn implementation

func (fc *firebirdsqlConn) begin(isolationLevel int) (driver.Tx, error) {
	if err := fc.checkWire(); err != nil {
		return nil, err
	}
	tx, err := newFirebirdsqlTx(fc, isolationLevel, false, true)
	if err != nil {
		// fc.tx stays as it is. After a server error the connection is still
		// usable; anything else left the wire in an unknown state.
		if !isServerError(err) {
			fc.wp.desynced.Store(true)
		}
		return nil, fc.wp.preExecErr(err)
	}
	tx.prev = fc.tx
	fc.tx = tx
	return driver.Tx(tx), nil
}

// Begin starts and returns a new transaction.
//
// Deprecated: Drivers should implement ConnBeginTx instead (or additionally).
// -> is implemented in driver_go18.go with BeginTx()
func (fc *firebirdsqlConn) Begin() (driver.Tx, error) {
	return fc.begin(ISOLATION_LEVEL_READ_COMMITED)
}

// Close invalidates and potentially stops any current
// prepared statements and transactions, marking this
// connection as no longer in use.
//
// Because the sql package maintains a free pool of
// connections and only calls Close when there's a surplus of
// idle connections, it shouldn't be necessary for drivers to
// do their own connection caching.
func (fc *firebirdsqlConn) Close() (err error) {
	defer func() {
		closeErr := fc.wp.closeConn()
		if err == nil {
			err = closeErr
		}
	}()
	if fc.wp.desynced.Load() {
		// Rollback/detach would read the abandoned exchange's response (or wait
		// out abandonReadTimeout each on a silent wire); database/sql runs this
		// Close in the caller's goroutine. Dropping the socket makes the server
		// roll back and release the attachment.
		fc.wp.clearAllInlineBlobCache()
		fc.wp.dropPendingFree()
		return nil
	}
	for tx := range fc.transactionSet {
		_ = tx.Rollback()
		if fc.wp.desynced.Load() {
			break
		}
	}

	fc.wp.clearAllInlineBlobCache()
	if fc.wp.desynced.Load() {
		fc.wp.dropPendingFree()
		return nil
	}

	if err = fc.wp.opDetach(); err != nil {
		return err
	}
	// Teardown read: bounded so pool eviction (database/sql closing a conn flagged
	// ErrBadConn) cannot hang on a silent wire.
	_, _, _, err = fc.wp.opResponseTimeout(abandonReadTimeout)
	return err
}

func (fc *firebirdsqlConn) prepare(ctx context.Context, query string) (driver.Stmt, error) {
	if fc.tx == nil {
		return nil, driver.ErrBadConn
	}
	if err := fc.checkWire(); err != nil {
		return nil, err
	}
	var stmt *firebirdsqlStmt
	err := fc.wp.withContextDeadlineBadConn(ctx, func() error {
		if fc.tx.needBegin {
			if err := fc.tx.begin(); err != nil {
				return err
			}
		}
		var err error
		stmt, err = newFirebirdsqlStmt(fc, query)
		return err
	})
	if err != nil {
		return nil, err
	}
	return stmt, nil
}

// Prepare returns a prepared statement, bound to this connection.
func (fc *firebirdsqlConn) Prepare(query string) (driver.Stmt, error) {
	return fc.prepare(context.Background(), query)
}

// ============ driver.Tx implementation

func (fc *firebirdsqlConn) exec(ctx context.Context, query string, args []driver.Value) (result driver.Result, err error) {
	stmt, err := fc.prepare(ctx, query)
	if err != nil {
		return
	}
	defer stmt.Close()
	return stmt.(*firebirdsqlStmt).exec(ctx, args)
}

func (fc *firebirdsqlConn) Exec(query string, args []driver.Value) (result driver.Result, err error) {
	return fc.exec(context.Background(), query, args)
}

func (fc *firebirdsqlConn) query(ctx context.Context, query string, args []driver.Value) (rows driver.Rows, err error) {

	stmt, err := fc.prepare(ctx, query)
	if err != nil {
		return
	}
	rows, err = stmt.(*firebirdsqlStmt).query(ctx, args)
	if err != nil {
		// a bad connection is thrown away with its statements
		if !errors.Is(err, driver.ErrBadConn) && fc.checkWire() == nil {
			_ = stmt.Close()
		}
		return nil, err
	}
	rows.(*firebirdsqlRows).closeStmtOnClose = true
	return
}

func (fc *firebirdsqlConn) Query(query string, args []driver.Value) (rows driver.Rows, err error) {
	return fc.query(context.Background(), query, args)
}

// openFirebirdsqlConn dials, authenticates and runs dbOp (attach or create)
// bounded by ctx (see withContextDeadline). On failure the socket is closed
// instead of being left to the garbage collector.
func openFirebirdsqlConn(ctx context.Context, dsn *firebirdDsn, dbOp func(*wireProtocol) error) (*firebirdsqlConn, error) {
	wp, err := newWireProtocolDial(ctx, dsn.dial, dsn.addr, dsn.options["timezone"], dsn.options["charset"])
	if err != nil {
		return nil, err
	}
	var fc *firebirdsqlConn
	err = wp.withContextDeadline(ctx, func() error {
		var err error
		fc, err = handshakeFirebirdsqlConn(wp, dsn, dbOp)
		return err
	})
	if err != nil {
		_ = wp.closeConn()
		return nil, err
	}
	return fc, nil
}

func openFirebirdsqlConnWithWire(dsn *firebirdDsn, dbOp func(*wireProtocol) error, wire func(string, string, string) (*wireProtocol, error)) (*firebirdsqlConn, error) {
	wp, err := wire(dsn.addr, dsn.options["timezone"], dsn.options["charset"])
	if err != nil {
		return nil, err
	}
	return handshakeFirebirdsqlConn(wp, dsn, dbOp)
}

func handshakeFirebirdsqlConn(wp *wireProtocol, dsn *firebirdDsn, dbOp func(*wireProtocol) error) (*firebirdsqlConn, error) {
	columnNameToLower := convertToBool(dsn.options["column_name_to_lower"], false)
	clientPublic, clientSecret, err := getClientSeed()
	if err != nil {
		return nil, err
	}

	wp.clientVersion = dsn.options["client_version"]
	wp.osUser = dsn.options["os_user"]
	wp.hostName = dsn.options["host_name"]
	wp.maxInlineBlobSize = int32(parseOptionInt(dsn.options["max_inline_blob_size"], 65536))
	wp.maxBlobCacheSize = int32(parseOptionInt(dsn.options["max_blob_cache_size"], 10485760))
	wp.inlineBlobCache = newInlineBlobCache(int(wp.maxBlobCacheSize))
	wp.cancelHardDrop = convertToBool(dsn.options["cancel_hard_drop"], false)
	wp.cancelHardDropGrace = time.Duration(parseOptionInt(dsn.options["cancel_hard_drop_grace"], 3000)) * time.Millisecond
	wp.pageSize, _ = parsePageSize(dsn.options["page_size"]) // validated in parseDSN

	if err = wp.opConnect(dsn.dbName, dsn.user, dsn.passwd, dsn.options, clientPublic); err != nil {
		return nil, err
	}
	if err = wp._parse_connect_response(dsn.user, dsn.passwd, dsn.options, clientPublic, clientSecret); err != nil {
		return nil, err
	}
	if err = dbOp(wp); err != nil {
		return nil, err
	}
	wp.dbHandle, err = wp.opAttachResponse()
	if err != nil {
		return nil, err
	}

	fc := &firebirdsqlConn{
		transactionSet:    make(map[*firebirdsqlTx]struct{}),
		wp:                wp,
		dsn:               dsn,
		columnNameToLower: columnNameToLower,
		isAutocommit:      true,
		clientPublic:      clientPublic,
		clientSecret:      clientSecret,
	}
	fc.tx, err = newFirebirdsqlTx(fc, ISOLATION_LEVEL_READ_COMMITED, fc.isAutocommit, false)
	if err != nil {
		return nil, err
	}
	return fc, nil
}

func attachFirebirdsqlConn(ctx context.Context, dsn *firebirdDsn) (*firebirdsqlConn, error) {
	return openFirebirdsqlConn(ctx, dsn, func(wp *wireProtocol) error {
		return wp.opAttach(dsn.dbName, dsn.user, dsn.passwd, dsn.options["role"])
	})
}

func createFirebirdsqlConn(ctx context.Context, dsn *firebirdDsn) (*firebirdsqlConn, error) {
	return openFirebirdsqlConn(ctx, dsn, func(wp *wireProtocol) error {
		return wp.opCreate(dsn.dbName, dsn.user, dsn.passwd, dsn.options["role"])
	})
}

// withContextDeadline bounds fn, a run of wire round-trips that the server
// cannot cancel (connect/auth/attach, op_transaction, op_allocate/op_prepare,
// commit), by ctx: ctx's deadline is mirrored onto the socket and cancelling ctx
// expires it at once. Without this those reads block until the OS gives up on the
// socket, which is never when the peer keeps the TCP connection open but stops
// answering.
//
// Socket write/read errors already mark the wire desynced in writeBytesAndFlush
// and recvPackets; os.ErrDeadlineExceeded marks it desynced here because the
// exchange was interrupted mid-flight. Local non-wire errors (such as charset
// encoding failures before any packet is sent) and complete server *FbError
// replies leave the wire valid. The watcher is joined before the deadline is
// cleared, so a late cancellation cannot leave an expired deadline on a pooled
// connection.
func (p *wireProtocol) withContextDeadline(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ctx.Done() == nil {
		// Context can never be canceled; skip the watcher goroutine entirely.
		err := fn()
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				p.desynced.Store(true)
			}
			return wrapContextErr(ctx, err)
		}
		return nil
	}
	if dl, ok := ctx.Deadline(); ok {
		p.conn.SetDeadline(dl)
	}
	stop := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			p.conn.SetDeadline(time.Now())
		case <-stop:
		}
		close(watcherDone)
	}()
	defer func() {
		close(stop)
		<-watcherDone
		p.conn.SetDeadline(time.Time{})
	}()
	err := fn()
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			p.desynced.Store(true)
		}
		return wrapContextErr(ctx, err)
	}
	return nil
}

// withContextDeadlineBadConn is withContextDeadline for pre-execution paths
// where any wire desync promotes the error to wrap driver.ErrBadConn.
func (p *wireProtocol) withContextDeadlineBadConn(ctx context.Context, fn func() error) error {
	return p.preExecErr(p.withContextDeadline(ctx, fn))
}
