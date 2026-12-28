package firebirdsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Feed database/sql two physical connections, each with its own scripted replies.
type handleTestConnector struct {
	conns []*firebirdsqlConn
}

func (c *handleTestConnector) Driver() driver.Driver { return &firebirdsqlDriver{} }
func (c *handleTestConnector) Connect(context.Context) (driver.Conn, error) {
	if len(c.conns) == 0 {
		return nil, errors.New("unexpected reconnect")
	}
	fc := c.conns[0]
	c.conns = c.conns[1:]
	fc.wp.conn.conn = &pingFakeConn{} // supports Close and SetDeadline
	return fc, nil
}

func handleTestPool(t *testing.T, failed *firebirdsqlConn) (*sql.DB, *packetLog) {
	t.Helper()
	var f acceptFrame
	f.opResponseFrame(0, nil) // ping
	f.opResponseFrame(0, nil) // rollback on close
	f.opResponseFrame(0, nil) // detach
	fresh, log := batchTestConn(f.bytes())
	db := sql.OpenDB(&handleTestConnector{conns: []*firebirdsqlConn{failed, fresh}})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db, log
}

func TestHandleErrorEvictsWithoutRetry(t *testing.T) {
	for _, code := range []int{ISCBadReqHandle, ISCTooManyHandles} {
		t.Run(errmsgs(code), func(t *testing.T) {
			var f acceptFrame
			f.opResponseFrame(42, nil) // allocate
			f.opResponseFrame(0, nil)  // prepare
			f.opResponseFrame(0, nil, isc_arg_gds, ISCDsqlError, isc_arg_gds, int32(code))
			f.opResponseFrame(0, nil) // drop
			f.opResponseFrame(0, nil) // commit retaining
			f.opResponseFrame(0, nil) // rollback on close
			f.opResponseFrame(0, nil) // detach
			failed, first := batchTestConn(f.bytes())
			db, second := handleTestPool(t, failed)

			_, err := db.Exec("update sample set id = id + 1")
			requireGDSError(t, err, ISCDsqlError, code)
			require.NotErrorIs(t, err, driver.ErrBadConn)
			require.True(t, first.sent(op_execute))
			require.Empty(t, second.packets, "must not replay the update")
			require.Zero(t, db.Stats().OpenConnections)
			require.NoError(t, db.Ping())
			require.True(t, second.sent(op_info_database))
		})
	}
}

// A lazy allocation and prepare are sent together. Either reply can reveal
// exhaustion, even when the caller only sees the error from the other reply.
func TestHandleErrorLazyPrepare(t *testing.T) {
	for _, tc := range []struct {
		name              string
		allocate, prepare int32
	}{
		{"allocation", ISCTooManyHandles, ISCDsqlError},
		{"prepare", ISCDsqlError, ISCBadReqHandle},
		{"both", ISCTooManyHandles, ISCBadReqHandle},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f acceptFrame
			f.opResponseFrame(5, nil) // begin
			f.opResponseFrame(0, nil, isc_arg_gds, tc.allocate)
			f.opResponseFrame(0, nil, isc_arg_gds, tc.prepare)
			f.opResponseFrame(0, nil) // rollback
			f.opResponseFrame(0, nil) // rollback base transaction on close
			f.opResponseFrame(0, nil) // detach
			failed, _ := batchTestConn(f.bytes())
			failed.wp.acceptType = ptype_lazy_send
			db, second := handleTestPool(t, failed)

			tx, err := db.Begin()
			require.NoError(t, err)
			_, err = tx.Prepare("select id from sample")
			require.NotErrorIs(t, err, driver.ErrBadConn)
			requireGDSError(t, err, int(tc.allocate))
			require.False(t, failed.wp.desynced.Load(), "a complete error reply leaves the wire in sync")
			require.NoError(t, tx.Rollback())
			require.Zero(t, db.Stats().OpenConnections)
			require.NoError(t, db.Ping())
			require.True(t, second.sent(op_info_database))
		})
	}
}

func TestHandleErrorIgnoresWarningsAndOrdinaryErrors(t *testing.T) {
	var f acceptFrame
	f.opResponseFrame(0, nil, isc_arg_gds, ISCNoPriv)
	f.opResponseFrame(0, nil, isc_arg_warning, ISCBadReqHandle, isc_arg_warning, ISCTooManyHandles)
	fc, _ := batchTestConn(f.bytes())
	_, _, _, err := fc.wp.opResponse()
	requireGDSError(t, err, ISCNoPriv)
	require.True(t, fc.IsValid())
	_, _, _, err = fc.wp.opResponse()
	require.NoError(t, err)
	require.True(t, fc.IsValid())
}

// The caller never gets a statement whose prepare failed, so it is dropped, also
// after an error found on the client. It never ran, so nothing is committed.
func TestFailedPrepareDropsStatementWithoutCommit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply func(f *acceptFrame)
	}{
		{"server error", func(f *acceptFrame) { f.opResponseFrame(0, nil, isc_arg_gds, ISCDsqlError) }},
		{"malformed description", func(f *acceptFrame) {
			f.opResponseFrame(0, []byte{isc_info_sql_select, isc_info_sql_describe_vars, 0, 0})
		}},
	} {
		for _, acceptType := range []int32{0, ptype_lazy_send} {
			t.Run(fmt.Sprintf("%s/accept type %d", tc.name, acceptType), func(t *testing.T) {
				var f acceptFrame
				f.opResponseFrame(42, nil) // allocate
				tc.reply(&f)               // prepare
				f.opResponseFrame(0, nil)  // drop
				f.opResponseFrame(7, nil)  // the next request
				fc, log := batchTestConn(f.bytes())
				fc.wp.acceptType = acceptType
				_, err := fc.Prepare("select 1 from t")
				require.Error(t, err)
				require.True(t, log.sent(op_free_statement), "statement left on the server")
				require.False(t, log.sent(op_commit_retaining), "a failed prepare committed")
				require.True(t, fc.IsValid())
				h, _, _, err := fc.wp.opResponse()
				require.NoError(t, err)
				require.EqualValues(t, 7, h, "the next request read the reply to the drop")
			})
		}
	}
}

// When the allocate fails and the prepare reply never arrives, that reply is still
// owed: the wire must be marked, or the next request would read it as its own.
func TestAllocateErrorKeepsLostPrepareReply(t *testing.T) {
	client, server := net.Pipe()
	var f acceptFrame
	f.opResponseFrame(0, nil, isc_arg_gds, ISCTooManyHandles)
	done := make(chan struct{})
	defer func() { server.Close(); <-done }()
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		_, _ = server.Read(buf) // allocate
		_, _ = server.Read(buf) // prepare
		_, _ = server.Write(f.bytes())
	}()
	fc := newTestConn(t, client)
	fc.wp.acceptType = ptype_lazy_send
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := fc.prepare(ctx, "select 1 from t")
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.ErrorIs(t, fc.checkWire(), driver.ErrBadConn)
}

// An allocate reply that can't be parsed leaves the prepare reply unread.
func TestMalformedAllocateReplyRetiresConnection(t *testing.T) {
	for _, acceptType := range []int32{0, ptype_lazy_send} {
		var f acceptFrame
		f.int32(op_accept) // not a response
		f.opResponseFrame(0, nil)
		fc, _ := batchTestConn(f.bytes())
		fc.wp.acceptType = acceptType
		_, err := fc.Prepare("select 1 from t")
		require.Error(t, err)
		require.False(t, fc.IsValid(), "accept type %d", acceptType)
	}
}

// Without lazy send the drop waits for its reply, but not forever.
func TestFailedPrepareDropIsBounded(t *testing.T) {
	defer func(orig time.Duration) { abandonReadTimeout = orig }(abandonReadTimeout)
	abandonReadTimeout = 100 * time.Millisecond
	var f acceptFrame
	f.opResponseFrame(42, nil)                           // allocate
	f.opResponseFrame(0, nil, isc_arg_gds, ISCDsqlError) // prepare
	client, server := net.Pipe()
	done := make(chan struct{})
	defer func() { client.Close(); server.Close(); <-done }()
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		_, _ = server.Read(buf) // allocate
		_, _ = server.Write(f.bytes())
		for { // then read on without answering
			if _, err := server.Read(buf); err != nil {
				return
			}
		}
	}()
	fc := newTestConn(t, client)
	errc := make(chan error, 1)
	go func() {
		_, err := fc.Prepare("select 1 from t")
		errc <- err
	}()
	select {
	case err := <-errc:
		requireGDSError(t, err, ISCDsqlError)
		require.False(t, fc.IsValid())
	case <-time.After(5 * time.Second):
		t.Fatal("prepare still waits for the reply to the drop")
	}
}
