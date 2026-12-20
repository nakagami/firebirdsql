/*
******************************************************************************
The MIT License (MIT)

# Copyright (c) 2026 Hajime Nakagami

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
******************************************************************************
*/
package firebirdsql

import (
	"database/sql/driver"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
)

var errNumberSyntax = fmt.Errorf("cannot parse text as a number: %w", strconv.ErrSyntax)

// toStoredInt converts a batch argument to the integer that a SMALLINT, INTEGER or BIGINT
// based column stores: NUMERIC(9,2) stores 12.34 as 1234. Extra digits are rounded half
// away from zero, and a value out of the column range is an error, as in Exec.
//
// It differs from Exec in four ways: text with more digits or a larger exponent than the
// server accepts is rounded, hex text is refused, NaN is refused, and a float64 whose stored
// integer has magnitude in [2^52, 2^53) is kept exact, where the server rounds it away from
// zero by one.
func toStoredInt(arg driver.Value, x xSQLVAR) (int64, error) {
	if x.sqlscale < -maxDecimalScale || x.sqlscale > maxDecimalScale {
		return 0, fmt.Errorf("scale %d out of range", x.sqlscale)
	}
	var v int64
	var ok bool
	var err error
	switch a := arg.(type) {
	case string:
		v, ok, err = parseScaledInt(a, x.sqlscale)
	case []byte:
		v, ok, err = parseScaledInt(string(a), x.sqlscale)
	case float32:
		v, ok = scaleFloat(float64(a), x.sqlscale)
	case float64:
		v, ok = scaleFloat(a, x.sqlscale)
	case uint:
		v, ok = scaleUint(uint64(a), x.sqlscale)
	case uint64:
		v, ok = scaleUint(a, x.sqlscale)
	default:
		if v, err = toInt64(arg); err != nil {
			return 0, err
		}
		v, ok = scaleInt(v, x.sqlscale)
	}
	if err != nil {
		return 0, err
	}
	switch x.sqltype {
	case SQL_TYPE_SHORT:
		ok = ok && v >= math.MinInt16 && v <= math.MaxInt16
	case SQL_TYPE_LONG:
		ok = ok && v >= math.MinInt32 && v <= math.MaxInt32
	}
	if !ok {
		return 0, fmt.Errorf("%s with scale %d: %w", x.typename(), x.sqlscale, strconv.ErrRange)
	}
	return v, nil
}

// scaleInt returns n / 10^scale, rounded half away from zero. ok is false if the result does
// not fit int64.
func scaleInt(n int64, scale int) (v int64, ok bool) {
	if scale == 0 {
		return n, true
	}
	if scale > 0 || scale < -18 { // 10^18 is the largest power of ten in int64
		return scaleBig(big.NewInt(n), scale)
	}
	p := int64(1)
	for ; scale < 0; scale++ {
		p *= 10
	}
	v = n * p
	return v, v/p == n
}

// scaleUint is scaleInt for a uint64.
func scaleUint(n uint64, scale int) (v int64, ok bool) {
	if n > math.MaxInt64 {
		return scaleBig(new(big.Int).SetUint64(n), scale)
	}
	return scaleInt(int64(n), scale)
}

// scaleBig is scaleInt for a big.Int.
func scaleBig(n *big.Int, scale int) (v int64, ok bool) {
	if scale <= 0 {
		n = new(big.Int).Mul(n, pow10(-scale))
		return n.Int64(), n.IsInt64()
	}
	div := pow10(scale)
	half := new(big.Int).Rsh(div, 1)
	if n.Sign() < 0 {
		half.Neg(half)
	}
	n = new(big.Int).Add(n, half)
	n.Quo(n, div)
	return n.Int64(), n.IsInt64()
}

// scaleFloat is scaleInt for a float64. Like the server, it adds a little more than a half, so
// that 1.005, which is just under it in binary, is 1.01 with two digits. ok is also false for
// NaN and infinity.
func scaleFloat(f float64, scale int) (v int64, ok bool) {
	const eps = 1e-14 // eps_double in the server's cvt.cpp
	if scale > 0 {
		f /= math.Pow10(scale)
	} else if scale < 0 {
		f = float64(f * math.Pow10(-scale)) // the conversion prevents a fused multiply-add
	}
	if math.Abs(f) < 1<<52 { // larger values have no fraction
		f += math.Copysign(0.5+eps, f)
	}
	// 2^63 is the first float64 above the int64 range; NaN fails both comparisons
	if !(f >= -(1<<63) && f < 1<<63) {
		return 0, false
	}
	return int64(f), true
}

// parseScaledInt is scaleInt for a decimal number in text ("-12.34", "1.5e3"), without going
// through float64. ok is false if s is a number but the result does not fit int64; err is set
// if s is not a number.
func parseScaledInt(s string, scale int) (v int64, ok bool, err error) {
	const maxExponent = 10000 // far beyond any column, and the sums below can't overflow
	// like the server, skip spaces but not tabs or newlines
	mantissa, exponent := strings.Trim(s, " "), 0
	if i := strings.IndexAny(mantissa, "eE"); i >= 0 {
		if exponent, err = strconv.Atoi(mantissa[i+1:]); err != nil || exponent < -maxExponent || exponent > maxExponent {
			return 0, false, errNumberSyntax
		}
		mantissa = mantissa[:i]
	}
	negative := strings.HasPrefix(mantissa, "-")
	if negative || strings.HasPrefix(mantissa, "+") {
		mantissa = mantissa[1:]
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := whole + fraction
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return 0, false, errNumberSyntax
	}
	if digits = strings.TrimLeft(digits, "0"); digits == "" {
		return 0, true, nil
	}

	// The value is digits * 10^shift. Its magnitude decides the extreme cases, so that the
	// text can't ask for a huge power of ten.
	shift := exponent - len(fraction) - scale
	magnitude := len(digits) + shift
	switch {
	case magnitude > 19: // the int64 range has 19 digits
		return 0, false, nil
	case magnitude < 0: // below 0.1
		return 0, true, nil
	}
	// Only the first digit below the result decides the rounding, so a long fraction is cut
	// before the big.Int arithmetic.
	if keep := magnitude + 1; len(digits) > keep {
		shift += len(digits) - keep
		digits = digits[:keep]
	}
	n, _ := new(big.Int).SetString(digits, 10)
	if negative {
		n.Neg(n)
	}
	v, ok = scaleBig(n, -shift)
	return v, ok, nil
}

func pow10(n int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}
