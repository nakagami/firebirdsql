package firebirdsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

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
