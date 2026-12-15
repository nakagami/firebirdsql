/*******************************************************************************
The MIT License (MIT)

Copyright (c) 2026 Alexey Kovyazin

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
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"time"
)

// batchTextLength is the declared length of the parameters that travel as text.
const batchTextLength = 128

// batchMessageVars returns the parameters as the batch message declares them. INT128 and
// DECFLOAT are declared as VARCHAR: the server converts the text, as it does for Exec.
func batchMessageVars(xsqlda []xSQLVAR) []xSQLVAR {
	vars := make([]xSQLVAR, len(xsqlda))
	for i, x := range xsqlda {
		switch x.sqltype {
		case SQL_TYPE_INT128, SQL_TYPE_DEC64, SQL_TYPE_DEC128:
			x.batchInt128 = x.sqltype == SQL_TYPE_INT128
			x.sqltype = SQL_TYPE_VARYING
			x.sqlscale = 0
			x.sqlsubtype = 0
			x.sqllen = batchTextLength
		}
		vars[i] = x
	}
	return vars
}

// batchTextPad returns the byte that pads a CHAR value: zero for OCTETS, else a space.
func (x *xSQLVAR) batchTextPad() byte {
	if x.sqlsubtype == 1 { // OCTETS
		return 0
	}
	return ' '
}

// batchMaxIndirections bounds batchArg: a pointer that points to itself never ends.
const batchMaxIndirections = 32

// batchArg resolves arg as Exec does: a driver.Valuer to its value, a pointer to what it points
// to, a nil pointer to nil (NULL), and a byte slice or array (net.IP, a sha256 sum) to []byte.
// A pointer to a struct such as *big.Int is itself the value and stays.
func batchArg(arg driver.Value) (driver.Value, error) {
	switch arg.(type) {
	case nil, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64,
		float32, float64, bool, []byte, string, time.Time:
		return arg, nil // as it is: a conversion would allocate
	}
	for range batchMaxIndirections {
		rv := reflect.ValueOf(arg)
		isNil := rv.Kind() == reflect.Pointer && rv.IsNil()
		if v, ok := arg.(driver.Valuer); ok {
			// calling a value receiver through a nil pointer would panic
			if isNil && rv.Type().Elem().Implements(valuerType) {
				return nil, nil
			}
			resolved, err := v.Value()
			if err != nil {
				return nil, err
			}
			return driver.DefaultParameterConverter.ConvertValue(resolved)
		}
		switch rv.Kind() {
		case reflect.Pointer:
		case reflect.Bool, reflect.String, reflect.Float32, reflect.Float64,
			reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			if rv.CanUint() && rv.Uint() > math.MaxInt64 {
				return rv.Uint(), nil // Exec refuses it, but INT128 can hold it
			}
			return driver.DefaultParameterConverter.ConvertValue(arg)
		default:
			return batchBytes(rv, arg), nil
		}
		if isNil {
			return nil, nil
		}
		e := rv.Type().Elem()
		if e.Kind() == reflect.Struct && e != reflect.TypeOf(time.Time{}) {
			return arg, nil
		}
		arg = rv.Elem().Interface()
	}
	return nil, fmt.Errorf("cannot resolve %T: more than %d pointers", arg, batchMaxIndirections)
}

// batchBytes returns a byte slice or array as []byte, as CheckNamedValue does, and any other
// value as it is.
func batchBytes(rv reflect.Value, arg driver.Value) driver.Value {
	if (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) || rv.Type().Elem().Kind() != reflect.Uint8 {
		return arg
	}
	if rv.Kind() == reflect.Slice {
		return rv.Bytes()
	}
	b := make([]byte, rv.Len())
	for i := range b {
		b[i] = byte(rv.Index(i).Uint())
	}
	return b
}

// batchText returns the text of a value from batchArg, where a basic kind has its built-in
// type: time.Duration is a number, as in Exec. A String method gives the text of other types
// (*big.Int). A type without a text form (a slice, a struct) is an error: toString would store
// its Go representation.
func batchText(arg driver.Value) (string, error) {
	switch v := arg.(type) {
	case string:
		return v, nil
	case int:
		return strconv.FormatInt(int64(v), 10), nil
	case int8:
		return strconv.FormatInt(int64(v), 10), nil
	case int16:
		return strconv.FormatInt(int64(v), 10), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case uint:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint64:
		return strconv.FormatUint(v, 10), nil
	case float32: // widened, as in Exec
		return strconv.FormatFloat(float64(v), 'g', -1, 64), nil
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), nil
	case bool: // as the server writes it
		if v {
			return "TRUE", nil
		}
		return "FALSE", nil
	case time.Time:
		return batchTimeText(v), nil
	case *big.Float: // its String method rounds to 10 digits
		return v.Text('g', -1), nil
	case fmt.Stringer:
		return v.String(), nil
	}
	return "", fmt.Errorf("cannot convert %T to text", arg)
}

// batchIntegralFloat returns all digits of a float without a fraction in the INT128 range.
// The shortest text of float64(1<<60) is 1.152921504606847e+18, another integer.
func batchIntegralFloat(arg driver.Value) (string, bool) {
	var f float64
	switch v := arg.(type) {
	case float64:
		f = v
	case float32:
		f = float64(v)
	case *big.Float:
		if !v.IsInt() || v.MantExp(nil) > 128 {
			return "", false
		}
		return v.Text('f', 0), true
	default:
		return "", false
	}
	if f != math.Trunc(f) || math.Abs(f) > 1<<127 {
		return "", false
	}
	return strconv.FormatFloat(f, 'f', 0, 64), true
}

// batchTimeText returns t as text that the server can cast back to the same instant. A value
// without a date (time.Parse gives year 0) is a time of day.
func batchTimeText(t time.Time) string {
	layout := "2006-01-02 15:04:05.0000"
	if t.Year() == 0 {
		layout = "15:04:05.0000"
		t = time.Date(timeTzBaseDate.Year(), timeTzBaseDate.Month(), timeTzBaseDate.Day(),
			t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location())
	}
	if _, offset := t.Zone(); offset != 0 {
		if _, ok := encodableOffsetID(offset); !ok { // the server does not take this offset
			t = t.UTC()
		}
	}
	if t.Location() == time.UTC {
		return t.Format(layout + " UTC")
	}
	return t.Format(layout + " -07:00")
}

func calculateBatchMessageLength(xsqlda []xSQLVAR) int {
	length := 0
	for _, x := range xsqlda {
		fieldLength := x.sqllen
		align := 1
		switch x.sqltype {
		case SQL_TYPE_TEXT, SQL_TYPE_NULL, SQL_TYPE_BOOLEAN:
			align = 1
		case SQL_TYPE_SHORT:
			align = 2
		case SQL_TYPE_VARYING:
			align = 2
			fieldLength += 2
		case SQL_TYPE_FLOAT, SQL_TYPE_LONG, SQL_TYPE_DATE, SQL_TYPE_TIME, SQL_TYPE_TIMESTAMP,
			SQL_TYPE_BLOB, SQL_TYPE_ARRAY, SQL_TYPE_QUAD, SQL_TYPE_TIMESTAMP_TZ, SQL_TYPE_TIME_TZ:
			align = 4
		case SQL_TYPE_DOUBLE, SQL_TYPE_D_FLOAT, SQL_TYPE_INT64, SQL_TYPE_DEC64, SQL_TYPE_DEC128, SQL_TYPE_INT128:
			align = 8
		default:
			align = 4
		}
		if align > 1 {
			length = (length + align - 1) & ^(align - 1)
		}
		length += fieldLength
		length = ((length + 1) & ^1) + 2
	}
	return length
}

func (p *wireProtocol) encodeBatchRow(xsqlda []xSQLVAR, args []driver.Value) ([]byte, error) {
	if len(args) != len(xsqlda) {
		return nil, fmt.Errorf("firebirdsql: expected %d batch args, got %d", len(xsqlda), len(args))
	}
	n := (len(xsqlda) + 7) / 8
	if n%4 != 0 {
		n += 4 - n%4
	}
	nullBytes := make([]byte, n)
	fieldBufs := make([][]byte, len(args))
	for i, arg := range args {
		arg, err := batchArg(arg)
		if err != nil {
			return nil, fmt.Errorf("firebirdsql: parameter %d: %w", i+1, err)
		}
		if arg == nil {
			nullBytes[i/8] |= 1 << (uint(i) % 8)
			continue
		}
		b, err := p.encodeBatchField(xsqlda[i], arg)
		if err != nil {
			return nil, fmt.Errorf("firebirdsql: parameter %d: %w", i+1, err)
		}
		fieldBufs[i] = b
	}

	var out bytes.Buffer
	out.Write(nullBytes)
	for i, x := range xsqlda {
		if nullBytes[i/8]&(1<<(uint(i)%8)) != 0 {
			continue
		}
		if x.sqltype == SQL_TYPE_NULL {
			continue
		}
		fb := fieldBufs[i]
		switch x.sqltype {
		case SQL_TYPE_VARYING:
			out.Write(bint32_to_bytes(int32(len(fb))))
			out.Write(fb)
			pad := (4 - len(fb)) & 3
			if pad > 0 {
				out.Write(bytes.Repeat([]byte{0x20}, pad))
			}
		case SQL_TYPE_TEXT:
			need := x.sqllen
			out.Write(fb)
			if len(fb) < need {
				out.Write(bytes.Repeat([]byte{x.batchTextPad()}, need-len(fb)))
			}
			pad := (4 - need) & 3
			if pad > 0 {
				out.Write(bytes.Repeat([]byte{0x20}, pad))
			}
		case SQL_TYPE_BOOLEAN:
			out.Write(fb)
			pad := (4 - len(fb)) & 3
			if pad > 0 {
				out.Write(make([]byte, pad))
			}
		default:
			out.Write(fb)
		}
	}
	return out.Bytes(), nil
}

func (p *wireProtocol) encodeBatchField(x xSQLVAR, arg driver.Value) ([]byte, error) {
	switch x.sqltype {
	case SQL_TYPE_SHORT, SQL_TYPE_LONG:
		v, err := toStoredInt(arg, x)
		if err != nil {
			return nil, err
		}
		return bint32_to_bytes(int32(v)), nil
	case SQL_TYPE_INT64, SQL_TYPE_QUAD:
		v, err := toStoredInt(arg, x)
		if err != nil {
			return nil, err
		}
		return bint64_to_bytes(v), nil
	case SQL_TYPE_FLOAT:
		f, err := toFloat64(arg)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, 4)
		binary.BigEndian.PutUint32(buf, math.Float32bits(float32(f)))
		return buf, nil
	case SQL_TYPE_DOUBLE:
		f, err := toFloat64(arg)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, math.Float64bits(f))
		return buf, nil
	case SQL_TYPE_BOOLEAN:
		b, err := toBool(arg)
		if err != nil {
			return nil, err
		}
		if b {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case SQL_TYPE_TEXT, SQL_TYPE_VARYING:
		b, ok := arg.([]byte) // bytes are sent as they are
		if !ok {
			var s string
			var err error
			if x.batchInt128 {
				s, ok = batchIntegralFloat(arg)
			}
			if !ok {
				if s, err = batchText(arg); err != nil {
					return nil, err
				}
			}
			if b, err = p.encodeString(s); err != nil {
				return nil, err
			}
		}
		if len(b) > x.sqllen {
			// like the server, drop padding but never data
			if len(bytes.TrimRight(b[x.sqllen:], string(x.batchTextPad()))) > 0 {
				return nil, fmt.Errorf("text of %d bytes is too long, the limit is %d", len(b), x.sqllen)
			}
			b = b[:x.sqllen]
		}
		return b, nil
	case SQL_TYPE_DATE:
		t, err := toTime(arg)
		if err != nil {
			return nil, err
		}
		return _convert_date(t), nil
	case SQL_TYPE_TIME:
		t, err := toTime(arg)
		if err != nil {
			return nil, err
		}
		return _convert_time(t), nil
	case SQL_TYPE_TIMESTAMP:
		t, err := toTime(arg)
		if err != nil {
			return nil, err
		}
		return _convert_timestamp(t), nil
	case SQL_TYPE_TIME_TZ:
		t, err := toTime(arg)
		if err != nil {
			return nil, err
		}
		return _convert_time_tz(t, resolveTimezoneFor(t, p.timezone)), nil
	case SQL_TYPE_TIMESTAMP_TZ:
		t, err := toTime(arg)
		if err != nil {
			return nil, err
		}
		return _convert_timestamp_tz(t, resolveTimezoneFor(t, p.timezone)), nil
	case SQL_TYPE_NULL: // "? IS NULL": only the NULL flag is sent
		return nil, nil
	case SQL_TYPE_BLOB, SQL_TYPE_ARRAY:
		return nil, fmt.Errorf("blob and array parameters are not supported")
	default:
		return nil, fmt.Errorf("type %d is not supported", x.sqltype)
	}
}

func toInt64(v driver.Value) (int64, error) {
	switch t := v.(type) {
	case int:
		return int64(t), nil
	case int8:
		return int64(t), nil
	case int16:
		return int64(t), nil
	case int32:
		return int64(t), nil
	case int64:
		return t, nil
	case uint:
		if uint64(t) > math.MaxInt64 {
			return 0, fmt.Errorf("%d is out of range for int64", t)
		}
		return int64(t), nil
	case uint8:
		return int64(t), nil
	case uint16:
		return int64(t), nil
	case uint32:
		return int64(t), nil
	case uint64:
		if t > math.MaxInt64 {
			return 0, fmt.Errorf("%d is out of range for int64", t)
		}
		return int64(t), nil
	case float64:
		return int64(t), nil
	case float32:
		return int64(t), nil
	case string:
		return strconv.ParseInt(t, 10, 64)
	case []byte:
		return strconv.ParseInt(string(t), 10, 64)
	default:
		rv := reflect.ValueOf(v)
		switch rv.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			return rv.Int(), nil
		}
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}

func toFloat64(v driver.Value) (float64, error) {
	switch t := v.(type) {
	case float32:
		return float64(t), nil
	case float64:
		return t, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		n, err := toInt64(v)
		return float64(n), err
	case string:
		return strconv.ParseFloat(t, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float64", v)
	}
}

func toBool(v driver.Value) (bool, error) {
	switch t := v.(type) {
	case bool:
		return t, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		n, err := toInt64(v)
		return n != 0, err
	default:
		return false, fmt.Errorf("cannot convert %T to bool", v)
	}
}

// encodeText converts v to the connection charset. []byte is sent as is, as in paramsToBlr.
func (p *wireProtocol) encodeText(v driver.Value) ([]byte, error) {
	if b, ok := v.([]byte); ok {
		return b, nil
	}
	s, err := toString(v)
	if err != nil {
		return nil, err
	}
	return p.encodeString(s)
}

func toString(v driver.Value) (string, error) {
	switch t := v.(type) {
	case string:
		return t, nil
	case []byte:
		return string(t), nil
	case fmt.Stringer:
		return t.String(), nil
	default:
		return fmt.Sprintf("%v", v), nil
	}
}

func toTime(v driver.Value) (time.Time, error) {
	switch t := v.(type) {
	case time.Time:
		return t, nil
	default:
		return time.Time{}, fmt.Errorf("cannot convert %T to time.Time", v)
	}
}
