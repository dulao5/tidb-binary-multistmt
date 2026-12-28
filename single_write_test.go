package binarymultistmt

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
)

// These tests pin down the "one Write per pipeline" behaviour of
// Conn.execute: BEGIN (when used) and every COM_STMT_EXECUTE of a batch are
// encoded into one buffer and handed to the socket in a single Write call,
// COMMIT is a separate Write afterwards, and an encoding failure puts
// nothing on the wire at all.

// recordingConn wraps a net.Conn and records the bytes of every Write call
// separately, so a test can assert how many Write calls were made and
// exactly what each one carried. If failWrite is set and returns true for a
// Write's bytes, that Write fails without sending anything.
type recordingConn struct {
	net.Conn
	mu        sync.Mutex
	writes    [][]byte
	failWrite func(p []byte) bool
}

func (r *recordingConn) Write(p []byte) (int, error) {
	r.mu.Lock()
	r.writes = append(r.writes, append([]byte(nil), p...))
	fail := r.failWrite != nil && r.failWrite(p)
	r.mu.Unlock()
	if fail {
		return 0, errors.New("injected write failure")
	}
	return r.Conn.Write(p)
}

// nonPrepareWrites returns every recorded Write except the COM_STMT_PREPARE
// ones (prepare() always sends its own packet in its own Write and waits for
// the answer, which is unchanged behaviour and not what these tests are
// about).
func (r *recordingConn) nonPrepareWrites() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out [][]byte
	for _, w := range r.writes {
		if len(w) > 4 && w[4] == comStmtPrepare {
			continue
		}
		out = append(out, w)
	}
	return out
}

// splitPackets parses one Write's bytes as a sequence of complete MySQL
// packets, failing the test if there are leftover or truncated bytes. It
// also checks every packet's sequence id is 0 (each one starts a new
// command).
func splitPackets(t *testing.T, b []byte) [][]byte {
	t.Helper()
	var pkts [][]byte
	for len(b) > 0 {
		if len(b) < 4 {
			t.Fatalf("truncated packet header: % x", b)
		}
		n := int(b[0]) | int(b[1])<<8 | int(b[2])<<16
		if b[3] != 0 {
			t.Fatalf("packet #%d: sequence id = %d, want 0", len(pkts), b[3])
		}
		if len(b) < 4+n {
			t.Fatalf("packet #%d: header says %d bytes, only %d left", len(pkts), n, len(b)-4)
		}
		pkts = append(pkts, b[4:4+n])
		b = b[4+n:]
	}
	return pkts
}

func newTestConn(raw net.Conn) *Conn {
	return &Conn{raw: raw, stmtCache: make(map[string]*list.Element), stmtLRU: list.New()}
}

// serveResult carries anything the fake server goroutine wants to report
// back (it must not call t.Fatalf itself).
type serveResult struct {
	firstAfterPrepare []byte // first command packet seen after the prepares
	err               error
}

// TestExecute_PipelineIsOneWrite: a 3-statement transaction (two INSERTs
// and a SELECT, with int/string/NULL arguments) must reach the socket as
// exactly two non-PREPARE Write calls: [BEGIN + EXECUTE×3] and [COMMIT].
// The first Write's packets must be byte-for-byte what BEGIN and
// buildExecutePayload produce, in queue order. Running the same batch a
// second time (statements now cached, so no PREPARE at all) must again
// produce exactly those two Writes — this is the "one round trip, then
// COMMIT" steady state.
func TestExecute_PipelineIsOneWrite(t *testing.T) {
	client, server := pipePair(t)
	rc := &recordingConn{Conn: client}

	stmts := []struct {
		sql  string
		args []any
		cols uint16
	}{
		{"INSERT INTO t (a, b) VALUES (?, ?)", []any{int64(1), "x"}, 0},
		{"SELECT a FROM t WHERE b = ?", []any{"x"}, 1},
		{"UPDATE t SET b = ? WHERE a = ?", []any{nil, int64(1)}, 0},
	}

	done := make(chan error, 1)
	go func() {
		done <- func() error {
			for round := 0; round < 2; round++ {
				if round == 0 {
					for i, s := range stmts {
						if _, err := readPacket(server); err != nil {
							return err
						}
						writeRawPacket(server, 0, buildPrepareOKPacket(uint32(i+1), s.cols, 0))
						if s.cols > 0 {
							writeRawPacket(server, 0, buildColumnDefPacket("a", colTypeLongLong, false))
							writeRawPacket(server, 0, []byte{0xFE, 0x00, 0x00})
						}
					}
				}
				for i := 0; i < 1+len(stmts); i++ { // BEGIN + EXECUTEs
					if _, err := readPacket(server); err != nil {
						return err
					}
				}
				writeRawPacket(server, 0, []byte{0x00}) // BEGIN OK
				writeRawPacket(server, 0, []byte{0x00}) // INSERT OK
				writeRawPacket(server, 0, []byte{0x01}) // SELECT: 1 column, 1 row
				writeRawPacket(server, 0, buildColumnDefPacket("a", colTypeLongLong, false))
				writeRawPacket(server, 0, []byte{0xFE, 0x00, 0x00})
				writeRawPacket(server, 0, buildBinaryRowPacket([]any{int64(1)}, encodeInt64Row))
				writeRawPacket(server, 0, []byte{0xFE, 0x00, 0x00})
				writeRawPacket(server, 0, []byte{0x00})       // UPDATE OK
				if _, err := readPacket(server); err != nil { // COMMIT
					return err
				}
				writeRawPacket(server, 0, []byte{0x00})
			}
			return nil
		}()
	}()

	c := newTestConn(rc)
	for round := 0; round < 2; round++ {
		before := len(rc.nonPrepareWrites())

		var got []any
		b := NewBatch()
		for _, s := range stmts {
			if s.cols > 0 {
				b.Add(s.sql, s.args, func(sr *StatementResult) { got = sr.Rows.Next() })
			} else {
				b.Add(s.sql, s.args, nil)
			}
		}
		res, err := c.Execute(context.Background(), b)
		if err != nil {
			t.Fatalf("round %d: Execute: %v", round, err)
		}
		if !res.AllSucceeded {
			t.Fatalf("round %d: expected AllSucceeded", round)
		}
		if len(got) != 1 || got[0].(int64) != 1 {
			t.Fatalf("round %d: SELECT callback got %v, want [1]", round, got)
		}

		writes := rc.nonPrepareWrites()[before:]
		if len(writes) != 2 {
			t.Fatalf("round %d: expected exactly 2 Write calls (pipeline, COMMIT), got %d", round, len(writes))
		}

		pkts := splitPackets(t, writes[0])
		if len(pkts) != 1+len(stmts) {
			t.Fatalf("round %d: pipeline Write carried %d packets, want %d (BEGIN + %d EXECUTEs)", round, len(pkts), 1+len(stmts), len(stmts))
		}
		if !bytes.Equal(pkts[0], append([]byte{comQuery}, "BEGIN"...)) {
			t.Fatalf("round %d: first packet = %q, want COM_QUERY BEGIN", round, pkts[0])
		}
		for i, s := range stmts {
			want, err := buildExecutePayload(uint32(i+1), s.args)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(pkts[1+i], want) {
				t.Fatalf("round %d: EXECUTE #%d bytes differ from buildExecutePayload\n got % x\nwant % x", round, i, pkts[1+i], want)
			}
		}

		commit := splitPackets(t, writes[1])
		if len(commit) != 1 || !bytes.Equal(commit[0], append([]byte{comQuery}, "COMMIT"...)) {
			t.Fatalf("round %d: second Write should be exactly COMMIT, got %q", round, commit)
		}
	}
	if err := <-done; err != nil {
		t.Fatalf("fake server: %v", err)
	}
}

// TestExecuteAutoCommit_PipelineIsOneWrite: without a transaction there is
// no BEGIN and no COMMIT, so the whole batch is exactly one Write holding
// SET autocommit=1, the EXECUTE packets, and SET autocommit=0. The two SET
// responses must not shift statement indexes: a mid-batch failure and a
// row-returning statement are reported to the right callbacks.
func TestExecuteAutoCommit_PipelineIsOneWrite(t *testing.T) {
	client, server := pipePair(t)
	rc := &recordingConn{Conn: client}

	done := make(chan error, 1)
	go func() {
		done <- func() error {
			if _, err := readPacket(server); err != nil { // PREPARE INSERT
				return err
			}
			writeRawPacket(server, 0, buildPrepareOKPacket(7, 0, 0))
			if _, err := readPacket(server); err != nil { // PREPARE SELECT
				return err
			}
			writeRawPacket(server, 0, buildPrepareOKPacket(8, 1, 0))
			writeRawPacket(server, 0, buildColumnDefPacket("a", colTypeLongLong, false))
			writeRawPacket(server, 0, []byte{0xFE, 0x00, 0x00})
			for i := 0; i < 2+4; i++ {
				if _, err := readPacket(server); err != nil {
					return err
				}
			}
			writeRawPacket(server, 0, []byte{0x00})                // SET autocommit=1
			writeRawPacket(server, 0, []byte{0x00})                // #0 INSERT
			writeRawPacket(server, 0, buildErrPacket(1062, "dup")) // #1 INSERT
			writeRawPacket(server, 0, []byte{0x00})                // #2 INSERT
			writeRawPacket(server, 0, []byte{0x01})                // #3 SELECT
			writeRawPacket(server, 0, buildColumnDefPacket("a", colTypeLongLong, false))
			writeRawPacket(server, 0, []byte{0xFE, 0x00, 0x00})
			writeRawPacket(server, 0, buildBinaryRowPacket([]any{int64(42)}, encodeInt64Row))
			writeRawPacket(server, 0, []byte{0xFE, 0x00, 0x00})
			writeRawPacket(server, 0, []byte{0x00}) // SET autocommit=0
			return nil
		}()
	}()

	c := newTestConn(rc)
	type seen struct {
		idx int
		err error
		row []any
	}
	var calls []seen
	b := NewBatch()
	for i := 0; i < 3; i++ {
		b.Add("INSERT INTO t VALUES (?)", []any{int64(i)}, func(sr *StatementResult) {
			calls = append(calls, seen{idx: sr.Index, err: sr.Err})
		})
	}
	b.Add("SELECT a FROM t", nil, func(sr *StatementResult) {
		calls = append(calls, seen{idx: sr.Index, err: sr.Err, row: sr.Rows.Next()})
	})
	res, err := c.ExecuteAutoCommit(context.Background(), b)
	if err != nil {
		t.Fatalf("ExecuteAutoCommit: %v", err)
	}
	if res.AllSucceeded || res.TxnAborted {
		t.Fatalf("expected AllSucceeded=false, TxnAborted=false, got %+v", res)
	}
	if err := <-done; err != nil {
		t.Fatalf("fake server: %v", err)
	}
	if len(calls) != 4 {
		t.Fatalf("expected 4 callbacks, got %+v", calls)
	}
	for i, cl := range calls {
		if cl.idx != i {
			t.Fatalf("callback #%d got Index %d", i, cl.idx)
		}
		if (cl.err != nil) != (i == 1) {
			t.Fatalf("callback #%d: unexpected Err %v", i, cl.err)
		}
	}
	if len(calls[3].row) != 1 || calls[3].row[0].(int64) != 42 {
		t.Fatalf("SELECT callback got row %v, want [42]", calls[3].row)
	}
	if c.needsRollback {
		t.Fatalf("a failed ExecuteAutoCommit leaves nothing to roll back")
	}

	writes := rc.nonPrepareWrites()
	if len(writes) != 1 {
		t.Fatalf("expected exactly 1 Write call, got %d", len(writes))
	}
	pkts := splitPackets(t, writes[0])
	if len(pkts) != 2+4 {
		t.Fatalf("expected SET + 4 EXECUTEs + SET in the Write, got %d packets", len(pkts))
	}
	if string(pkts[0]) != "\x03SET autocommit=1" || string(pkts[5]) != "\x03SET autocommit=0" {
		t.Fatalf("pipeline must be wrapped in SET autocommit=1 / SET autocommit=0, got first %q last %q", pkts[0], pkts[5])
	}
	for i := 0; i < 3; i++ {
		want, _ := buildExecutePayload(7, []any{int64(i)})
		if !bytes.Equal(pkts[1+i], want) {
			t.Fatalf("EXECUTE #%d bytes differ\n got % x\nwant % x", i, pkts[1+i], want)
		}
	}
	if want, _ := buildExecutePayload(8, nil); !bytes.Equal(pkts[4], want) {
		t.Fatalf("EXECUTE #3 bytes differ\n got % x\nwant % x", pkts[4], want)
	}
}

// TestExecute_LargeBatchIsStillOneWrite: a batch far larger than one TCP
// segment (500 statements, ~150 KB) is still handed to the socket in one
// Write call; splitting it into segments is left to the kernel. Every
// statement's response is still matched to the right statement.
func TestExecute_LargeBatchIsStillOneWrite(t *testing.T) {
	const n = 500
	client, server := pipePair(t)
	rc := &recordingConn{Conn: client}

	done := make(chan error, 1)
	go func() {
		done <- func() error {
			if _, err := readPacket(server); err != nil {
				return err
			}
			writeRawPacket(server, 0, buildPrepareOKPacket(1, 0, 0))
			for i := 0; i < 1+n; i++ {
				if _, err := readPacket(server); err != nil {
					return err
				}
			}
			writeRawPacket(server, 0, []byte{0x00}) // BEGIN
			for i := 0; i < n; i++ {
				if i == 321 {
					writeRawPacket(server, 0, buildErrPacket(1062, "dup 321"))
				} else {
					writeRawPacket(server, 0, []byte{0x00})
				}
			}
			return nil
		}()
	}()

	c := newTestConn(rc)
	var failed []int
	b := NewBatch()
	pad := strings.Repeat("p", 300)
	for i := 0; i < n; i++ {
		i := i
		b.Add("INSERT INTO t VALUES (?, ?)", []any{int64(i), pad}, func(sr *StatementResult) {
			if sr.Index != i {
				t.Errorf("callback for statement %d got Index %d", i, sr.Index)
			}
			if sr.Err != nil {
				failed = append(failed, i)
			}
		})
	}
	res, err := c.Execute(context.Background(), b)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.AllSucceeded {
		t.Fatalf("expected AllSucceeded=false (statement 321 failed)")
	}
	if len(failed) != 1 || failed[0] != 321 {
		t.Fatalf("expected only statement 321 to fail, got %v", failed)
	}
	if err := <-done; err != nil {
		t.Fatalf("fake server: %v", err)
	}

	// The statement failed, so no COMMIT is sent: one Write total.
	writes := rc.nonPrepareWrites()
	if len(writes) != 1 {
		t.Fatalf("expected exactly 1 Write call, got %d", len(writes))
	}
	if len(writes[0]) < 100*1024 {
		t.Fatalf("test batch too small to be meaningful: %d bytes", len(writes[0]))
	}
	if got := len(splitPackets(t, writes[0])); got != 1+n {
		t.Fatalf("expected %d packets in the Write, got %d", 1+n, got)
	}
}

// TestExecute_EncodeErrorSendsNothingAndConnStaysUsable: if any statement's
// arguments can't be encoded (here statement #2 of 3), Execute must fail
// before anything — not even BEGIN or the earlier EXECUTEs — is written.
// The Conn must not be marked broken, and the next batch on the same Conn
// must work, with the server seeing BEGIN as the very first packet after
// the PREPAREs (any leftover bytes from the failed batch would show up
// there instead).
func TestExecute_EncodeErrorSendsNothingAndConnStaysUsable(t *testing.T) {
	cases := []struct {
		name    string
		badArg  any
		wantErr string
	}{
		{"unsupported argument type", struct{}{}, "encode exec #2"},
		{"payload over the 16 MiB packet limit", strings.Repeat("x", maxPacketPayload), "encode exec #2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, server := pipePair(t)
			rc := &recordingConn{Conn: client}

			sqls := []string{"INSERT INTO a VALUES (?)", "INSERT INTO b VALUES (?)", "INSERT INTO c VALUES (?)"}
			results := make(chan serveResult, 1)
			go func() {
				var r serveResult
				defer func() { results <- r }()
				for i := range sqls {
					if _, err := readPacket(server); err != nil {
						r.err = err
						return
					}
					writeRawPacket(server, 0, buildPrepareOKPacket(uint32(i+1), 0, 0))
				}
				// The failed batch must send nothing; the next thing on the
				// wire must be the second batch's BEGIN.
				first, err := readPacket(server)
				if err != nil {
					r.err = err
					return
				}
				r.firstAfterPrepare = first
				for range sqls {
					if _, err := readPacket(server); err != nil {
						r.err = err
						return
					}
				}
				for i := 0; i < 1+len(sqls); i++ {
					writeRawPacket(server, 0, []byte{0x00})
				}
				if _, err := readPacket(server); err != nil { // COMMIT
					r.err = err
					return
				}
				writeRawPacket(server, 0, []byte{0x00})
			}()

			c := newTestConn(rc)
			called := false
			bad := NewBatch().
				Add(sqls[0], []any{int64(1)}, func(*StatementResult) { called = true }).
				Add(sqls[1], []any{int64(2)}, func(*StatementResult) { called = true }).
				Add(sqls[2], []any{tc.badArg}, func(*StatementResult) { called = true })
			_, err := c.Execute(context.Background(), bad)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected an error containing %q, got %v", tc.wantErr, err)
			}
			if w := rc.nonPrepareWrites(); len(w) != 0 {
				t.Fatalf("expected nothing written after the PREPAREs, got %d Write calls (first: % x)", len(w), w[0][:min(len(w[0]), 32)])
			}
			if c.broken {
				t.Fatalf("Conn must not be marked broken by an encoding error — nothing was sent")
			}
			if called {
				t.Fatalf("no callback should fire when the batch was never sent")
			}

			good := NewBatch()
			for i, s := range sqls {
				good.Add(s, []any{int64(i)}, nil)
			}
			res, err := c.Execute(context.Background(), good)
			if err != nil || !res.AllSucceeded {
				t.Fatalf("next batch on the same Conn: res=%+v err=%v", res, err)
			}
			r := <-results
			if r.err != nil {
				t.Fatalf("fake server: %v", r.err)
			}
			if !bytes.Equal(r.firstAfterPrepare, append([]byte{comQuery}, "BEGIN"...)) {
				t.Fatalf("first packet after the failed batch should be the next batch's BEGIN, got % x", r.firstAfterPrepare[:min(len(r.firstAfterPrepare), 32)])
			}
		})
	}
}

// TestExecute_WriteFailureMarksConnBroken: if the single pipeline Write
// itself fails, Execute returns an error, fires no callbacks, and marks the
// Conn broken (we can't know how much of the pipeline reached the server).
func TestExecute_WriteFailureMarksConnBroken(t *testing.T) {
	client, server := pipePair(t)
	rc := &recordingConn{Conn: client, failWrite: func(p []byte) bool {
		return len(p) > 4 && p[4] != comStmtPrepare
	}}
	go func() {
		readPacket(server)
		writeRawPacket(server, 0, buildPrepareOKPacket(1, 0, 0))
	}()

	c := newTestConn(rc)
	called := false
	b := NewBatch().Add("INSERT INTO t VALUES (?)", []any{int64(1)}, func(*StatementResult) { called = true })
	_, err := c.Execute(context.Background(), b)
	if err == nil || !strings.Contains(err.Error(), "write pipeline") {
		t.Fatalf("expected a write pipeline error, got %v", err)
	}
	if !c.broken {
		t.Fatalf("expected Conn to be marked broken after a failed pipeline Write")
	}
	if called {
		t.Fatalf("no callback should fire when the pipeline was never sent")
	}
	if n := len(rc.nonPrepareWrites()); n != 1 {
		t.Fatalf("expected exactly 1 (failed) pipeline Write attempt, got %d", n)
	}
}
