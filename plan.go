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
COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*******************************************************************************/

package firebirdsql

import (
	"context"
	"errors"
	"strings"
)

// isc_info_sql_explain_plan asks for the detailed, tree-shaped plan (Firebird 3+).
const isc_info_sql_explain_plan = 26

// planBufferLimit caps the info buffer. The plan item has a 16-bit length,
// so the server never returns more than 64 KB of plan.
const planBufferLimit = 0xFFFF

var errPlanResponse = errors.New("firebirdsql: malformed plan response")

// ErrPlanTruncated is returned by Plan, together with the part it got, when
// the plan does not fit in the 64 KB the server can return.
var ErrPlanTruncated = errors.New("firebirdsql: plan is truncated")

// Plan prepares query in the connection's current transaction and returns its
// execution plan without executing it. With detailed set it returns the
// explained (tree) plan of Firebird 3+, otherwise the classic PLAN (...) text.
// The leading newline the server puts before the plan is removed. A plan
// longer than 64 KB is returned cut, with ErrPlanTruncated; Firebird 2.5
// sends no plan for it, so the result is empty.
//
// Because the concrete connection type is unexported, reach it through
// sql.Conn.Raw, the same way as WireCipher:
//
//	err := conn.Raw(func(dc any) error {
//	    p, ok := dc.(interface {
//	        Plan(ctx context.Context, query string, detailed bool) (string, error)
//	    })
//	    if !ok {
//	        return errors.New("plans are not available")
//	    }
//	    plan, err = p.Plan(ctx, "SELECT ...", false)
//	    return err
//	})
//
// Inside an explicit transaction begun on the same sql.Conn the statement is
// prepared in that transaction, so it sees its uncommitted metadata.
func (fc *firebirdsqlConn) Plan(ctx context.Context, query string, detailed bool) (plan string, err error) {
	if err := fc.checkWire(); err != nil {
		return "", err
	}
	item := byte(isc_info_sql_get_plan)
	if detailed {
		item = isc_info_sql_explain_plan
	}

	err = fc.wp.withContextDeadline(ctx, func() error {
		if fc.tx.needBegin {
			if err := fc.tx.begin(); err != nil {
				return err
			}
		}
		stmt, err := newFirebirdsqlStmt(fc, query)
		if err != nil {
			return err
		}
		defer stmt.Close()

		for size := 4 * BUFFER_LEN; ; size = min(size*2, planBufferLimit) {
			if err := fc.wp.opInfoSqlBuffer(stmt.stmtHandle, []byte{item}, size); err != nil {
				return err
			}
			_, _, buf, err := fc.wp.opResponse()
			if err != nil {
				return err
			}
			var truncated bool
			plan, truncated, err = decodePlan(buf, item)
			if err != nil || !truncated {
				return err
			}
			if size >= planBufferLimit {
				return ErrPlanTruncated
			}
		}
	})
	return plan, err
}

// decodePlan reads the plan item of an op_info_sql response. A statement
// without a plan (DDL, for one) gives an empty string. When the plan does not
// fit, truncated is set and plan holds the part that came.
func decodePlan(buf []byte, item byte) (plan string, truncated bool, err error) {
	if len(buf) == 0 {
		return "", false, errPlanResponse
	}
	switch buf[0] {
	case isc_info_truncated:
		return "", true, nil
	case isc_info_end:
		return "", false, nil
	case item:
	default:
		return "", false, errPlanResponse
	}
	if len(buf) < 3 {
		return "", false, errPlanResponse
	}
	size := int(bytes_to_uint16(buf[1:3]))
	if size > len(buf)-3 {
		return strings.TrimLeft(string(buf[3:]), "\n"), true, nil
	}
	plan = strings.TrimLeft(string(buf[3:3+size]), "\n")
	// A plan that does not fit is cut by the server, which then puts
	// isc_info_truncated after it.
	if rest := buf[3+size:]; len(rest) > 0 && rest[0] == isc_info_truncated {
		return plan, true, nil
	}
	return plan, false, nil
}
