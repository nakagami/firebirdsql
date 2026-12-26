package firebirdsql

import (
	"bufio"
	"bytes"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"testing"
)

// ---------------------------------------------------------------------------
// Unit tests — no live Firebird server required
// ---------------------------------------------------------------------------

// testProtocol returns a wireProtocol whose reader is backed by the provided
// bytes. Writes are discarded, so request/response round trips can be tested
// by laying out the expected responses back to back in data.
func testProtocol(data []byte) *wireProtocol {
	p := &wireProtocol{}
	p.conn.reader = bufio.NewReader(bytes.NewReader(data))
	p.conn.writer = bufio.NewWriter(io.Discard)
	return p
}

// statusBuf is a helper to build synthetic Firebird status-vector byte sequences.
type statusBuf struct{ buf bytes.Buffer }

func (s *statusBuf) tag(t int32) { s.int32(t) }
func (s *statusBuf) end()        { s.tag(isc_arg_end) }
func (s *statusBuf) int32(v int32) {
	_ = binary.Write(&s.buf, binary.BigEndian, v)
}
func (s *statusBuf) gds(code int)         { s.tag(isc_arg_gds); s.int32(int32(code)) }
func (s *statusBuf) warning(code int)     { s.tag(isc_arg_warning); s.int32(int32(code)) }
func (s *statusBuf) num(v int32)          { s.tag(isc_arg_number); s.int32(v) }
func (s *statusBuf) str(v string)         { s.tagged(isc_arg_string, v) }
func (s *statusBuf) interpreted(v string) { s.tagged(isc_arg_interpreted, v) }
func (s *statusBuf) sqlState(st string)   { s.tagged(isc_arg_sql_state, st) }
func (s *statusBuf) tagged(t int32, v string) {
	s.tag(t)
	s.int32(int32(len(v)))
	s.buf.WriteString(v)
	if pad := (4 - len(v)%4) % 4; pad > 0 {
		s.buf.Write(make([]byte, pad))
	}
}
func (s *statusBuf) bytes() []byte { return s.buf.Bytes() }

func TestParseStatusVector_Params(t *testing.T) {
	var sb statusBuf
	// Unique key violation: GDS code with two string params + SQLSTATE
	sb.gds(335544665) // isc_unique_key_violation
	sb.str("INTEG_1") // @1 constraint name
	sb.str("T")       // @2 table name
	sb.sqlState("23000")
	sb.end()

	sv, err := testProtocol(sb.bytes())._parse_status_vector()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !slices.Equal(sv.gdsCodes, []int{335544665}) {
		t.Errorf("gdsCodes: got %v, want [335544665]", sv.gdsCodes)
	}
	if sv.sqlState != "23000" {
		t.Errorf("sqlState: got %q, want %q", sv.sqlState, "23000")
	}
	if len(sv.params) == 0 || !slices.Equal(sv.params[0], []string{"INTEG_1", "T"}) {
		t.Errorf("params[0]: got %v, want [INTEG_1 T]", sv.params)
	}
	if !bytes.Contains([]byte(sv.message), []byte("INTEG_1")) {
		t.Errorf("message should contain INTEG_1, got: %q", sv.message)
	}
}

func TestParseStatusVector_Warning(t *testing.T) {
	var sb statusBuf
	// Warning followed by a real error — verifies no stream desync
	sb.warning(335544788) // arbitrary warning code
	sb.gds(335544336)     // deadlock — the actual error
	sb.end()

	sv, err := testProtocol(sb.bytes())._parse_status_vector()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !slices.Equal(sv.warnings, []int{335544788}) {
		t.Errorf("warnings: got %v, want [335544788]", sv.warnings)
	}
	if !slices.Equal(sv.gdsCodes, []int{335544336}) {
		t.Errorf("gdsCodes: got %v, want [335544336]", sv.gdsCodes)
	}
}

func TestParseStatusVector_MultiChain(t *testing.T) {
	var sb statusBuf
	// Two chained GDS codes, each with their own params — verifies per-code Params alignment
	sb.gds(335544665) // code A
	sb.str("CON_A")   // @1 for A
	sb.gds(335544349) // code B (follow-up detail)
	sb.str("val=X")   // @1 for B
	sb.end()

	sv, err := testProtocol(sb.bytes())._parse_status_vector()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(sv.gdsCodes) != 2 {
		t.Fatalf("gdsCodes: got %v, want 2 entries", sv.gdsCodes)
	}
	if !slices.Equal(sv.params[0], []string{"CON_A"}) {
		t.Errorf("params[0]: got %v, want [CON_A]", sv.params[0])
	}
	if !slices.Equal(sv.params[1], []string{"val=X"}) {
		t.Errorf("params[1]: got %v, want [val=X]", sv.params[1])
	}
}

// TestParseStatusVector_Message checks how the messages of a status vector are
// joined: one newline between messages and none at the end, the way the C client
// returns one message per fb_interpret call.
func TestParseStatusVector_Message(t *testing.T) {
	cases := []struct {
		name  string
		build func(*statusBuf)
		want  string
	}{
		{
			name: "single code",
			build: func(sb *statusBuf) {
				sb.gds(ISCUniqueKeyViolation)
				sb.str("INTEG_1")
				sb.str("T")
			},
			want: "violation of PRIMARY or UNIQUE KEY constraint INTEG_1 on table T",
		},
		{
			name: "several codes with string and number params",
			build: func(sb *statusBuf) {
				sb.gds(ISCDsqlError)
				sb.gds(ISCSqlerr)
				sb.num(-104)
				sb.gds(ISCDsqlTokenUnkErr)
				sb.num(1)
				sb.num(1)
				sb.gds(ISCRandom)
				sb.str("incorrect")
			},
			want: "Dynamic SQL Error\nSQL error code = -104\nToken unknown - line 1, column 1\nincorrect",
		},
		{
			name: "unknown code followed by a known one",
			build: func(sb *statusBuf) {
				sb.gds(335599999) // not in the message table
				sb.gds(ISCDeadlock)
			},
			want: "unknown gds_code: 335599999\ndeadlock",
		},
		{
			name: "interpreted text between messages",
			build: func(sb *statusBuf) {
				sb.gds(ISCDsqlError)
				sb.interpreted("text from the server")
				sb.gds(ISCDeadlock)
			},
			want: "Dynamic SQL Error\ntext from the server\ndeadlock",
		},
		{
			name: "interpreted text first",
			build: func(sb *statusBuf) {
				sb.interpreted("text from the server")
				sb.gds(ISCDeadlock)
			},
			want: "text from the server\ndeadlock",
		},
		{
			name: "warnings are left out",
			build: func(sb *statusBuf) {
				sb.warning(ISCAdmTaskDenied) // before the error
				sb.str("ignored")
				sb.gds(ISCDeadlock)
				sb.warning(ISCAdmTaskDenied) // and after it
				sb.interpreted("ignored")
			},
			want: "deadlock",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var sb statusBuf
			c.build(&sb)
			sb.end()
			sv, err := testProtocol(sb.bytes())._parse_status_vector()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if sv.message != c.want {
				t.Errorf("message = %q, want %q", sv.message, c.want)
			}
		})
	}
}

func TestParseStatusVector_SQLCodeFallback(t *testing.T) {
	var sb statusBuf
	// Minimal vector with no isc_arg_sql_state and no isc_sqlerr — both values must come from fallback maps
	sb.gds(335544665) // isc_unique_key_violation: sqlcode=-803, sqlstate="23000" in maps
	sb.end()

	sv, err := testProtocol(sb.bytes())._parse_status_vector()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Simulate _parse_op_response fallback logic
	sqlState := sv.sqlState
	if sqlState == "" && len(sv.gdsCodes) > 0 {
		sqlState = gdsToSQLState(sv.gdsCodes[0])
	}
	sqlCode := sv.sqlCode
	if sqlCode == 0 && len(sv.gdsCodes) > 0 {
		sqlCode = gdsToSQLCode(sv.gdsCodes[0])
	}
	if sqlState != "23000" {
		t.Errorf("fallback sqlState: got %q, want %q", sqlState, "23000")
	}
	if sqlCode != -803 {
		t.Errorf("fallback sqlCode: got %d, want -803", sqlCode)
	}
}

// TestGdsToSQLStateTable mirrors Jaybird's MessageTemplateTest spot checks:
// representative GDS codes must map to the SQLSTATE classes documented by
// Firebird, and unmapped codes yield an empty string (the caller then treats
// it as "no fallback available").
func TestGdsToSQLStateTable(t *testing.T) {
	cases := []struct {
		gdsCode int
		want    string
	}{
		{335544321, "22000"}, // isc_arith_except
		{335544336, "40001"}, // isc_deadlock → serialization failure
		{335544349, "23000"}, // integrity constraint violation
		{335544466, "23000"}, // foreign key violation
		{335544558, "23000"}, // check constraint violation
		{335544665, "23000"}, // unique key violation
		{999999999, ""},      // unmapped code
	}
	for _, c := range cases {
		if got := gdsToSQLState(c.gdsCode); got != c.want {
			t.Errorf("gdsToSQLState(%d) = %q, want %q", c.gdsCode, got, c.want)
		}
	}
}

// TestGdsToSQLCodeTable mirrors Jaybird's MessageTemplateTest SQLCODE checks.
func TestGdsToSQLCodeTable(t *testing.T) {
	cases := []struct {
		gdsCode int
		want    int32
	}{
		{335544321, -802}, // arithmetic exception → numeric value out of range
		{335544336, -913}, // deadlock → deadlock
		{335544349, -803}, // integrity violation → uniqueness constraint
		{335544466, -530}, // foreign key violation
		{335544558, -297}, // check constraint violation
		{335544665, -803}, // unique key violation
		{999999999, 0},    // unmapped code
	}
	for _, c := range cases {
		if got := gdsToSQLCode(c.gdsCode); got != c.want {
			t.Errorf("gdsToSQLCode(%d) = %d, want %d", c.gdsCode, got, c.want)
		}
	}
}

// ---------------------------------------------------------------------------
// Integration tests — require a live Firebird server
// ---------------------------------------------------------------------------

func TestFbErrorCodes(t *testing.T) {
	dsn := GetTestDSN("test_error_codes_")
	conn, err := sql.Open("firebirdsql_createdb", dsn)
	if err != nil {
		t.Fatalf("Error creating database: %v", err)
	}
	defer conn.Close()

	setupQueries := []string{
		`CREATE TABLE parent (
			id INTEGER NOT NULL PRIMARY KEY,
			uniq_col VARCHAR(20) UNIQUE
		)`,
		`CREATE TABLE child (
			id INTEGER NOT NULL PRIMARY KEY,
			parent_id INTEGER,
			check_col INTEGER,
			CONSTRAINT fk_child_parent FOREIGN KEY (parent_id) REFERENCES parent(id),
			CONSTRAINT chk_positive CHECK (check_col > 0)
		)`,
	}
	for _, q := range setupQueries {
		if _, err := conn.Exec(q); err != nil {
			t.Fatalf("setup: %v", err)
		}
	}
	if _, err := conn.Exec("INSERT INTO parent (id, uniq_col) VALUES (1, 'unique')"); err != nil {
		t.Fatalf("insert seed: %v", err)
	}

	tests := []struct {
		name         string
		query        string
		wantGdsCode  int
		wantSQLCode  int32
		wantSQLState string
	}{
		{
			name:         "Primary Key Violation",
			query:        "INSERT INTO parent (id, uniq_col) VALUES (1, 'another')",
			wantGdsCode:  335544665,
			wantSQLCode:  -803,
			wantSQLState: "23000",
		},
		{
			name:         "Unique Key Violation",
			query:        "INSERT INTO parent (id, uniq_col) VALUES (2, 'unique')",
			wantGdsCode:  335544665,
			wantSQLCode:  -803,
			wantSQLState: "23000",
		},
		{
			name:         "Foreign Key Violation",
			query:        "INSERT INTO child (id, parent_id, check_col) VALUES (1, 999, 10)",
			wantGdsCode:  335544466,
			wantSQLCode:  -530,
			wantSQLState: "23000",
		},
		{
			name:         "Check Constraint Violation",
			query:        "INSERT INTO child (id, parent_id, check_col) VALUES (2, 1, -5)",
			wantGdsCode:  335544558,
			wantSQLCode:  -297,
			wantSQLState: "23000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, execErr := conn.Exec(tt.query)
			if execErr == nil {
				t.Fatal("expected error, got nil")
			}

			var fbErr *FbError
			if !errors.As(execErr, &fbErr) {
				t.Fatalf("expected *FbError, got %T: %v", execErr, execErr)
			}

			// GDSCodes backward-compat assertion
			if !slices.Contains(fbErr.GDSCodes, tt.wantGdsCode) {
				t.Errorf("GDSCodes %v does not contain %d", fbErr.GDSCodes, tt.wantGdsCode)
			}
			// New enriched fields
			if fbErr.SQLCode != tt.wantSQLCode {
				t.Errorf("SQLCode: got %d, want %d", fbErr.SQLCode, tt.wantSQLCode)
			}
			if fbErr.SQLState != tt.wantSQLState {
				t.Errorf("SQLState: got %q, want %q", fbErr.SQLState, tt.wantSQLState)
			}
			// Params: at least the primary GDS code should have params
			if len(fbErr.Params) == 0 {
				t.Errorf("Params: expected at least one param set, got none")
			}
		})
	}
}

func TestHandleErrorsRetireConnection(t *testing.T) {
	response := func(status func(sb *statusBuf)) []byte {
		var sb statusBuf
		sb.int32(op_response)
		for i := 0; i < 4; i++ { // handle, object id, empty buffer
			sb.int32(0)
		}
		status(&sb)
		sb.end()
		return sb.bytes()
	}
	ok := response(func(*statusBuf) {})
	gds := func(code int) []byte { return response(func(sb *statusBuf) { sb.gds(code) }) }

	for _, tc := range []struct {
		name     string
		data     []byte
		deferred int
		wantErr  bool
		valid    bool
	}{
		{name: "success", data: ok, valid: true},
		{name: "other error", data: gds(ISCNoPriv), wantErr: true, valid: true},
		{name: "too many handles", data: gds(ISCTooManyHandles), wantErr: true},
		{name: "bad request handle", data: gds(ISCBadReqHandle), wantErr: true},
		{name: "warning", data: response(func(sb *statusBuf) { sb.warning(ISCTooManyHandles) }), valid: true},
		{name: "deferred", data: append(gds(ISCTooManyHandles), ok...), deferred: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testProtocol(tc.data)
			p.lazyResponseCount = tc.deferred
			_, _, _, err := p.opResponse()
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, want error %v", err, tc.wantErr)
			}
			if got := (&firebirdsqlConn{wp: p}).IsValid(); got != tc.valid {
				t.Errorf("IsValid() = %v, want %v", got, tc.valid)
			}
			if p.desynced {
				t.Error("the wire is in step, but marked desynced")
			}
		})
	}
}
