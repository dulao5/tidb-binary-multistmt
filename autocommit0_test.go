package binarymultistmt

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
)

// These tests pin down how the package keeps ROLLBACK all-or-nothing:
// sessions run with autocommit=0, a failed batch that was never rolled back
// gets a ROLLBACK prepended to the next pipeline (same Write), and a
// statement failing with a whole-transaction-aborting error (deadlock) is
// surfaced as ExecuteResult.TxnAborted.

func comQueryPkt(text string) string { return "\x03" + text }

// TestExecute_ForgottenRollbackIsPrependedToNextPipeline: batch 1 fails
// (statement #1 gets 1062) and the caller does not call Rollback. Batch 2
// must still be exactly two Writes, the first being
// [ROLLBACK, BEGIN, EXECUTE×2] — ROLLBACK before BEGIN, because BEGIN would
// otherwise implicitly commit batch 1's leftovers. Batch 3 (after batch 2
// committed) must not carry a ROLLBACK any more. A forgotten rollback before
// ExecuteAutoCommit is likewise prepended ahead of SET autocommit=1, which
// would also implicitly commit.
func TestExecute_ForgottenRollbackIsPrependedToNextPipeline(t *testing.T) {
	client, server := pipePair(t)
	rc := &recordingConn{Conn: client}

	sqls := []string{"INSERT INTO a VALUES (?)", "INSERT INTO b VALUES (?)"}
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			for i := range sqls {
				if _, err := readPacket(server); err != nil {
					return err
				}
				writeRawPacket(server, 0, buildPrepareOKPacket(uint32(i+1), 0, 0))
			}
			read := func(n int) error {
				for i := 0; i < n; i++ {
					if _, err := readPacket(server); err != nil {
						return err
					}
				}
				return nil
			}
			ok := func(n int) {
				for i := 0; i < n; i++ {
					writeRawPacket(server, 0, []byte{0x00})
				}
			}
			// Batch 1: BEGIN, EXEC, EXEC(fails). No COMMIT.
			if err := read(3); err != nil {
				return err
			}
			ok(2)
			writeRawPacket(server, 0, buildErrPacket(1062, "dup"))
			// Batch 2: ROLLBACK, BEGIN, EXEC, EXEC, then COMMIT.
			if err := read(4); err != nil {
				return err
			}
			ok(4)
			if err := read(1); err != nil {
				return err
			}
			ok(1)
			// Batch 3: BEGIN, EXEC, EXEC (fails again), no COMMIT.
			if err := read(3); err != nil {
				return err
			}
			ok(2)
			writeRawPacket(server, 0, buildErrPacket(1062, "dup"))
			// Batch 4 (ExecuteAutoCommit): ROLLBACK, SET 1, EXEC, EXEC, SET 0.
			if err := read(5); err != nil {
				return err
			}
			ok(5)
			return nil
		}()
	}()

	c := newTestConn(rc)
	batch := func() *Batch {
		b := NewBatch()
		for i, s := range sqls {
			b.Add(s, []any{int64(i)}, nil)
		}
		return b
	}
	ctx := context.Background()

	res, err := c.Execute(ctx, batch())
	if err != nil || res.AllSucceeded {
		t.Fatalf("batch 1: expected a statement failure, got res=%+v err=%v", res, err)
	}
	if !c.needsRollback {
		t.Fatalf("batch 1: a failed batch must be marked as needing rollback")
	}

	before := len(rc.nonPrepareWrites())
	res, err = c.Execute(ctx, batch())
	if err != nil || !res.AllSucceeded {
		t.Fatalf("batch 2: res=%+v err=%v", res, err)
	}
	writes := rc.nonPrepareWrites()[before:]
	if len(writes) != 2 {
		t.Fatalf("batch 2: expected exactly 2 Writes (pipeline, COMMIT), got %d", len(writes))
	}
	pkts := splitPackets(t, writes[0])
	if len(pkts) != 4 || string(pkts[0]) != comQueryPkt("ROLLBACK") || string(pkts[1]) != comQueryPkt("BEGIN") {
		t.Fatalf("batch 2: expected [ROLLBACK, BEGIN, EXECUTE×2] in one Write, got %q", pkts)
	}
	if c.needsRollback {
		t.Fatalf("batch 2: needsRollback must be cleared once the prepended ROLLBACK succeeded")
	}

	before = len(rc.nonPrepareWrites())
	if res, err = c.Execute(ctx, batch()); err != nil || res.AllSucceeded {
		t.Fatalf("batch 3: expected a statement failure, got res=%+v err=%v", res, err)
	}
	writes = rc.nonPrepareWrites()[before:]
	if pkts := splitPackets(t, writes[0]); string(pkts[0]) != comQueryPkt("BEGIN") {
		t.Fatalf("batch 3: no ROLLBACK expected after a committed batch, first packet %q", pkts[0])
	}

	before = len(rc.nonPrepareWrites())
	if res, err = c.ExecuteAutoCommit(ctx, batch()); err != nil || !res.AllSucceeded {
		t.Fatalf("batch 4: res=%+v err=%v", res, err)
	}
	writes = rc.nonPrepareWrites()[before:]
	if len(writes) != 1 {
		t.Fatalf("batch 4: expected exactly 1 Write, got %d", len(writes))
	}
	pkts = splitPackets(t, writes[0])
	if len(pkts) != 5 || string(pkts[0]) != comQueryPkt("ROLLBACK") || string(pkts[1]) != comQueryPkt("SET autocommit=1") || string(pkts[4]) != comQueryPkt("SET autocommit=0") {
		t.Fatalf("batch 4: expected [ROLLBACK, SET autocommit=1, EXECUTE×2, SET autocommit=0], got %q", pkts)
	}
	if c.needsRollback {
		t.Fatalf("batch 4: needsRollback must be cleared")
	}
	if err := <-done; err != nil {
		t.Fatalf("fake server: %v", err)
	}
}

// TestExecute_TxnAbortingErrorMarksResult: a statement failing with 1213
// (deadlock) or 8147 (lazy uniqueness check) is reported via TxnAborted /
// AbortedAt (the first such statement), its *SQLError carries the code, and
// the batch still needs a Rollback. Any other error (1062 here) must not
// set TxnAborted. An explicit Rollback clears the pending-rollback state so
// the next pipeline starts with BEGIN.
func TestExecute_TxnAbortingErrorMarksResult(t *testing.T) {
	cases := []struct {
		name        string
		code        uint16
		wantAborted bool
	}{
		{"deadlock 1213", 1213, true},
		{"lazy uniqueness check 8147", 8147, true},
		{"duplicate key 1062", 1062, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, server := pipePair(t)
			rc := &recordingConn{Conn: client}
			const n = 4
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
						switch i {
						case 2:
							writeRawPacket(server, 0, buildErrPacket(tc.code, "boom"))
						case 3:
							// A later statement failing with the same code
							// must not move AbortedAt.
							writeRawPacket(server, 0, buildErrPacket(tc.code, "again"))
						default:
							writeRawPacket(server, 0, []byte{0x00})
						}
					}
					if _, err := readPacket(server); err != nil { // ROLLBACK
						return err
					}
					writeRawPacket(server, 0, []byte{0x00})
					return nil
				}()
			}()

			c := newTestConn(rc)
			var codes []uint16
			b := NewBatch()
			for i := 0; i < n; i++ {
				b.Add("UPDATE t SET v = v + 1 WHERE id = ?", []any{int64(i)}, func(sr *StatementResult) {
					var se *SQLError
					if errors.As(sr.Err, &se) {
						codes = append(codes, se.Number)
					}
				})
			}
			res, err := c.Execute(context.Background(), b)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.AllSucceeded {
				t.Fatalf("expected AllSucceeded=false")
			}
			if res.TxnAborted != tc.wantAborted {
				t.Fatalf("TxnAborted = %v, want %v", res.TxnAborted, tc.wantAborted)
			}
			if tc.wantAborted && res.AbortedAt != 2 {
				t.Fatalf("AbortedAt = %d, want 2", res.AbortedAt)
			}
			if len(codes) != 2 || codes[0] != tc.code {
				t.Fatalf("expected *SQLError.Number %d on statements #2 and #3, got %v", tc.code, codes)
			}
			if !c.needsRollback {
				t.Fatalf("expected the batch to need a rollback")
			}
			if err := c.Rollback(context.Background()); err != nil {
				t.Fatalf("Rollback: %v", err)
			}
			if c.needsRollback {
				t.Fatalf("Rollback must clear needsRollback")
			}
			if err := <-done; err != nil {
				t.Fatalf("fake server: %v", err)
			}
			if w := rc.nonPrepareWrites(); len(w) != 2 {
				t.Fatalf("expected 2 Writes (pipeline, ROLLBACK), got %d", len(w))
			}
		})
	}
}

// TestExecuteAutoCommit_SetRejectedMarksConnBroken: if SET autocommit=1 is
// rejected, the statements ran in an implicit, uncommitted transaction —
// that must not be reported as a normal outcome. Every response is still
// read (callbacks fire, with correct indexes) but the Conn is marked broken
// so Close discards it (and with it the transaction).
func TestExecuteAutoCommit_SetRejectedMarksConnBroken(t *testing.T) {
	client, server := pipePair(t)
	go func() {
		readPacket(server)
		writeRawPacket(server, 0, buildPrepareOKPacket(1, 0, 0))
		for i := 0; i < 4; i++ {
			readPacket(server)
		}
		writeRawPacket(server, 0, buildErrPacket(1105, "nope")) // SET autocommit=1
		writeRawPacket(server, 0, []byte{0x00})
		writeRawPacket(server, 0, []byte{0x00})
		writeRawPacket(server, 0, []byte{0x00}) // SET autocommit=0
	}()

	c := newTestConn(client)
	var idx []int
	b := NewBatch()
	for i := 0; i < 2; i++ {
		b.Add("INSERT INTO t VALUES (?)", []any{int64(i)}, func(sr *StatementResult) { idx = append(idx, sr.Index) })
	}
	_, err := c.ExecuteAutoCommit(context.Background(), b)
	if err == nil || !strings.Contains(err.Error(), "SET autocommit=1") {
		t.Fatalf("expected a SET autocommit=1 error, got %v", err)
	}
	if !c.broken {
		t.Fatalf("expected Conn to be marked broken")
	}
	if len(idx) != 2 || idx[0] != 0 || idx[1] != 1 {
		t.Fatalf("expected callbacks for #0 and #1, got %v", idx)
	}
}

// TestBeginFailed_NeedsRollback: when BEGIN is rejected, the statements
// behind it ran in an implicit (autocommit=0) transaction that must never
// be committed, so the Conn must be marked as needing a rollback.
func TestBeginFailed_NeedsRollback(t *testing.T) {
	client, server := pipePair(t)
	go func() {
		readPacket(server)
		writeRawPacket(server, 0, buildPrepareOKPacket(1, 0, 0))
		readPacket(server)
		readPacket(server)
		writeRawPacket(server, 0, buildErrPacket(1105, "begin rejected"))
		writeRawPacket(server, 0, []byte{0x00})
	}()
	c := newTestConn(client)
	_, err := c.Execute(context.Background(), NewBatch().Add("INSERT INTO t VALUES (1)", nil, nil))
	var be *BeginFailedError
	if !errors.As(err, &be) {
		t.Fatalf("expected *BeginFailedError, got %v", err)
	}
	if !c.needsRollback {
		t.Fatalf("expected needsRollback after a rejected BEGIN")
	}
}

// TestPoolRelease_PendingRollbackDestroysConn: a pooled Conn closed while a
// failed batch is still open must not go back to the idle list (it would
// keep holding the transaction's locks while idle); it is destroyed.
func TestPoolRelease_PendingRollbackDestroysConn(t *testing.T) {
	client, _ := pipePair(t)
	db := &DB{notify: make(chan struct{}), total: 1}
	c := newTestConn(client)
	c.pool = db
	c.needsRollback = true
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(db.idle) != 0 || db.total != 0 {
		t.Fatalf("expected the Conn to be destroyed, got idle=%d total=%d", len(db.idle), db.total)
	}
	if _, err := client.Write([]byte{0}); err == nil {
		t.Fatalf("expected the raw connection to be closed")
	}
}

// TestSessionDSN: the hijack DSN always carries autocommit=0 and routes tcp
// through the dial hook; a DSN asking for autocommit on is rejected rather
// than silently overridden.
func TestSessionDSN(t *testing.T) {
	ok := []string{
		"root@tcp(127.0.0.1:4000)/test",
		"root:pw@tcp(127.0.0.1:4000)/test?autocommit=0&parseTime=true",
		"root@tcp(127.0.0.1:4000)/test?AutoCommit=OFF",
		"root@tcp(127.0.0.1:4000)/test?autocommit='false'",
	}
	for _, dsn := range ok {
		got, err := sessionDSN(dsn, "tbmsX")
		if err != nil {
			t.Fatalf("%s: %v", dsn, err)
		}
		cfg, err := mysql.ParseDSN(got)
		if err != nil {
			t.Fatalf("%s: reparse %q: %v", dsn, got, err)
		}
		if cfg.Net != "tbmsX" || cfg.Addr != "127.0.0.1:4000" {
			t.Fatalf("%s: net/addr = %s/%s", dsn, cfg.Net, cfg.Addr)
		}
		n := 0
		for k, v := range cfg.Params {
			if strings.EqualFold(k, "autocommit") {
				n++
				if k != "autocommit" || v != "0" {
					t.Fatalf("%s: got param %s=%s, want autocommit=0", dsn, k, v)
				}
			}
		}
		if n != 1 {
			t.Fatalf("%s: expected exactly one autocommit param in %q", dsn, got)
		}
	}
	for _, dsn := range []string{
		"root@tcp(127.0.0.1:4000)/test?autocommit=1",
		"root@tcp(127.0.0.1:4000)/test?AUTOCOMMIT=ON",
		"root@tcp(127.0.0.1:4000)/test?autocommit=true",
	} {
		if _, err := sessionDSN(dsn, "tbmsX"); err == nil || !strings.Contains(err.Error(), "not supported") {
			t.Fatalf("%s: expected rejection, got %v", dsn, err)
		}
	}
}
