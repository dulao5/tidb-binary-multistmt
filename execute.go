package binarymultistmt

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"
)

// SQLError distinguishes a server-reported SQL-level failure (an ERR packet
// for one statement — Execute keeps draining the rest of the batch's
// responses) from a connection/protocol-level failure (Execute aborts
// immediately and the Conn must be discarded).
type SQLError struct {
	// Number is the server's error code from the ERR packet (e.g. 1062 for
	// a duplicate key, 1213 for a deadlock).
	Number uint16
	msg    string
}

func (e *SQLError) Error() string { return e.msg }

func newSQLError(errPacket []byte) *SQLError {
	return &SQLError{Number: errPacketCode(errPacket), msg: errPacketText(errPacket)}
}

// Server error codes after which TiDB rolls back the whole pessimistic
// transaction, not just the failing statement (see ExecuteResult.TxnAborted).
const (
	errCodeDeadlock                 = 1213 // ER_LOCK_DEADLOCK
	errCodeLazyUniquenessCheckFails = 8147 // tidb_constraint_check_in_place_pessimistic=OFF
)

func abortsTxn(err error) bool {
	var sqlErr *SQLError
	if !errors.As(err, &sqlErr) {
		return false
	}
	return sqlErr.Number == errCodeDeadlock || sqlErr.Number == errCodeLazyUniquenessCheckFails
}

// CommitError reports that COMMIT itself was rejected by the server after
// every statement in the batch individually reported success — as opposed
// to one of the batch's statements failing (that always surfaces as a
// *SQLError delivered to that statement's own Callback instead). This can
// happen even though this package only supports pessimistic transactions —
// e.g. a prewrite-time write conflict, a concurrent schema change
// invalidating the transaction, or the GC lifetime being exceeded.
//
// TiDB/MySQL already aborts the transaction server-side when this happens:
// verified empirically (two sessions racing an optimistic-mode write
// conflict) that a session whose COMMIT was just rejected behaves exactly
// as if ROLLBACK had already run — a fresh statement on it immediately
// succeeds under autocommit, with no explicit Rollback call needed or
// correct. c itself is unaffected by a *CommitError and stays usable; do
// not Close it, and do not call Rollback, because of one alone.
type CommitError struct {
	// Err is the underlying error COMMIT's response reported — typically a
	// *SQLError.
	Err error
}

func (e *CommitError) Error() string { return fmt.Sprintf("commit failed: %v", e.Err) }
func (e *CommitError) Unwrap() error { return e.Err }

// BeginFailedStatement is one batch statement's outcome as reported by a
// *BeginFailedError — see that type's doc comment.
type BeginFailedStatement struct {
	Index int
	SQL   string
	Args  []any
	// Err is nil if this statement succeeded (under autocommit), or its
	// error (typically a *SQLError) if it failed.
	Err error
}

// BeginFailedError reports that BEGIN itself was rejected by the server —
// vanishingly rare (see Execute's doc comment on how BEGIN is pipelined),
// but by the time the rejection is read, every statement in the batch has
// already been written right behind BEGIN in the same pipeline, so every
// one of them has already reached the server and been processed outside
// the transaction Execute's caller asked for. Because this package runs
// every session with autocommit=0 (see Dial), they ran inside an implicit
// transaction that is never committed: call Rollback to discard it (if the
// caller doesn't, the next Execute/ExecuteAutoCommit on c rolls it back
// first, and Close on a pooled Conn discards the connection).
//
// Unlike a true in-doubt/undetermined outcome (e.g. a network failure
// during COMMIT, where the client genuinely cannot tell whether the server
// committed), this is fully determined: the wire never desynced (BEGIN's
// own ERR response was read cleanly, and every EXECUTE that follows it is
// still a well-formed, independently readable response), so this package
// reads every one of them before returning and reports each statement's
// actual outcome in Statements, in batch order. c itself stays usable —
// there was no protocol-level failure, only a semantic one.
//
// This package reports every statement's outcome and leaves what to do
// about it entirely to the caller (or whatever reads this from a log line,
// since Error() renders every statement's SQL, args, and status) — even
// when every Statements entry succeeded. Nothing in the batch is committed
// either way; a caller that wants the batch applied must run it again.
type BeginFailedError struct {
	// Err is BEGIN's own rejection (typically a *SQLError).
	Err        error
	Statements []BeginFailedStatement
}

func (e *BeginFailedError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "BEGIN failed: %v; %d statement(s) already ran outside the requested transaction because they were already pipelined behind BEGIN (in an implicit transaction that is not committed; Rollback discards it)", e.Err, len(e.Statements))
	for _, s := range e.Statements {
		status := "OK"
		if s.Err != nil {
			status = fmt.Sprintf("ERROR: %v", s.Err)
		}
		fmt.Fprintf(&b, "; #%d %s args=%v: %s", s.Index, s.SQL, s.Args, status)
	}
	return b.String()
}

func (e *BeginFailedError) Unwrap() error { return e.Err }

// StatementResult is one Batch statement's outcome, delivered to its
// Callback — see Statement.Callback. There is no other way to read a
// statement's result: Conn.Execute keeps no per-statement record after the
// batch finishes, on purpose, so there's exactly one place to look.
type StatementResult struct {
	Index int
	SQL   string
	// HasResultSet reports whether this statement is row-returning, per the
	// server's own COM_STMT_PREPARE response (see prepare()) — not a
	// caller-supplied flag.
	HasResultSet bool
	// Err is nil on success, or the error for this statement (typically a
	// *SQLError for a server-reported failure).
	Err error
	// Rows is non-nil only while Callback runs for a statement with
	// HasResultSet true and Err nil: a forward-only iterator reading rows
	// directly off the wire, so Execute never buffers a result set in
	// memory. Do not retain or use it after Callback returns. A statement
	// queued with a nil Callback still has its rows drained (to keep the
	// pipelined stream in sync for later statements) — they are simply
	// never decoded or exposed anywhere.
	Rows *RowIterator
}

// RowIterator streams one row-returning statement's rows directly off the
// wire, one at a time, instead of Conn.Execute buffering the whole result
// set up front. Only valid for the duration of the Callback call that
// receives it via StatementResult.Rows.
type RowIterator struct {
	cols  []Column
	raw   io.Reader
	err   error
	done  bool
	count int
}

// Columns returns this result set's column list.
func (it *RowIterator) Columns() []Column { return it.cols }

// Next decodes and returns the next row (one value per Columns(), nil for
// SQL NULL), or nil when there are no more rows — call Err afterward to tell
// a clean end-of-result-set apart from a failure partway through.
func (it *RowIterator) Next() []any {
	if it.done {
		return nil
	}
	row, err := readPacket(it.raw)
	if err != nil {
		it.err = err
		it.done = true
		return nil
	}
	if len(row) == 0 {
		it.err = fmt.Errorf("empty row packet")
		it.done = true
		return nil
	}
	if row[0] == 0xFF {
		it.err = newSQLError(row)
		it.done = true
		return nil
	}
	if row[0] == 0xFE && len(row) < 9 {
		it.done = true // terminal EOF, not an error
		return nil
	}
	values, err := decodeBinaryRow(row, it.cols)
	if err != nil {
		it.err = fmt.Errorf("row %d: %w", it.count, err)
		it.done = true
		return nil
	}
	it.count++
	return values
}

// Err reports the error that stopped iteration, or nil if Next returned nil
// because the result set was exhausted normally.
func (it *RowIterator) Err() error { return it.err }

// ExecuteResult is what Conn.Execute returns.
type ExecuteResult struct {
	// AllSucceeded reports whether every statement in the batch succeeded.
	// When true, Execute has already sent COMMIT. When false, Execute has
	// NOT sent ROLLBACK — the transaction is left open on this Conn for the
	// caller to explicitly call Rollback (or decide something else). See
	// the package doc comment.
	AllSucceeded bool

	// TxnAborted reports that, inside Execute's transaction, a statement
	// failed with an error after which TiDB rolls back the whole
	// transaction rather than only that statement: a deadlock (error 1213)
	// or, with tidb_constraint_check_in_place_pessimistic=OFF, a lazy
	// uniqueness check failure (error 8147). AbortedAt is that statement's
	// batch index (the first one, if several). The statements before it were
	// already discarded by the server. The statements after it had already
	// been pipelined and still ran, in a new implicit transaction (sessions
	// run with autocommit=0 — see Dial), which Rollback discards like any
	// other failed batch. Always false for ExecuteAutoCommit, where such an
	// error only affects its own statement.
	TxnAborted bool
	AbortedAt  int
}

// prepare sends COM_STMT_PREPARE for sqlText (unless already cached on this
// connection) and drains the param-definition/column-definition/EOF packets
// that follow the OK. Whether sqlText is row-returning is read straight off
// the wire — the OK packet's own column-count field, authoritative per the
// MySQL binary protocol (0 for a non-row-returning statement) — rather than
// taken on faith from the caller.
//
// A newly prepared statement past c.stmtCacheLimit evicts the
// least-recently-used entry, sending COM_STMT_CLOSE for it so the server's
// own prepared-statement table (and the plan cache entry keyed off it)
// doesn't grow unbounded right along with this Conn's lifetime — see
// defaultStmtCacheLimit.
func (c *Conn) prepare(sqlText string) (preparedStmt, error) {
	if el, ok := c.stmtCache[sqlText]; ok {
		c.stmtLRU.MoveToFront(el)
		return el.Value.(*stmtCacheEntry).stmt, nil
	}

	if err := writePacket(c.raw, append([]byte{comStmtPrepare}, sqlText...)); err != nil {
		return preparedStmt{}, err
	}
	resp, err := readPacket(c.raw)
	if err != nil {
		return preparedStmt{}, err
	}
	if len(resp) == 0 {
		return preparedStmt{}, fmt.Errorf("prepare %q: empty response packet", sqlText)
	}
	if resp[0] == 0xFF {
		return preparedStmt{}, fmt.Errorf("prepare %q failed: %s", sqlText, errPacketText(resp))
	}
	if resp[0] != 0x00 {
		return preparedStmt{}, fmt.Errorf("prepare %q: unexpected first byte 0x%02x", sqlText, resp[0])
	}
	if len(resp) < 9 {
		return preparedStmt{}, fmt.Errorf("prepare %q: OK packet too short (%d bytes, want at least 9)", sqlText, len(resp))
	}
	id := binary.LittleEndian.Uint32(resp[1:5])
	columnCount := int(binary.LittleEndian.Uint16(resp[5:7]))
	paramCount := int(binary.LittleEndian.Uint16(resp[7:9]))

	for i := 0; i < paramCount; i++ {
		if _, err := readPacket(c.raw); err != nil {
			return preparedStmt{}, err
		}
	}
	if paramCount > 0 {
		if _, err := readPacket(c.raw); err != nil { // EOF after param defs
			return preparedStmt{}, err
		}
	}
	for i := 0; i < columnCount; i++ {
		if _, err := readPacket(c.raw); err != nil {
			return preparedStmt{}, err
		}
	}
	if columnCount > 0 {
		if _, err := readPacket(c.raw); err != nil { // EOF after column defs
			return preparedStmt{}, err
		}
	}

	ps := preparedStmt{id: id, paramCount: paramCount, hasResultSet: columnCount > 0}
	c.stmtCache[sqlText] = c.stmtLRU.PushFront(&stmtCacheEntry{sqlText: sqlText, stmt: ps})

	if c.stmtCacheLimit > 0 {
		for c.stmtLRU.Len() > c.stmtCacheLimit {
			oldest := c.stmtLRU.Back()
			c.stmtLRU.Remove(oldest)
			evicted := oldest.Value.(*stmtCacheEntry)
			delete(c.stmtCache, evicted.sqlText)
			if err := writeComStmtClose(c.raw, evicted.stmt.id); err != nil {
				c.broken = true
				return preparedStmt{}, fmt.Errorf("evict cached statement for %q: %w", evicted.sqlText, err)
			}
		}
	}

	return ps, nil
}

// writeComStmtClose sends COM_STMT_CLOSE for stmtID. Per the MySQL binary
// protocol this command gets no response at all — not even an OK packet —
// so this is a fire-and-forget write; the caller must not try to read
// anything back for it.
func writeComStmtClose(w io.Writer, stmtID uint32) error {
	var payload [5]byte
	payload[0] = comStmtClose
	binary.LittleEndian.PutUint32(payload[1:], stmtID)
	return writePacket(w, payload[:])
}

// binTimeLayout is how time.Time args are sent: as a fieldString-typed
// value, not MySQL's native packed DATE/DATETIME/TIMESTAMP binary struct.
// The server accepts a string in this position for a date/time column (it
// parses it the same way it would a text-protocol literal), which is far
// simpler than implementing the packed struct and costs nothing in
// practice for this package's use case.
const binTimeLayout = "2006-01-02 15:04:05.000000"

// appendIntValue appends v as a signed fieldLongLong value/type pair.
func appendIntValue(types, values []byte, v int64) ([]byte, []byte) {
	types = append(types, fieldLongLong, 0x00)
	values = binary.LittleEndian.AppendUint64(values, uint64(v))
	return types, values
}

// appendUintValue appends v as an unsigned fieldLongLong value/type pair
// (the unsigned flag is OR'd into the type's high byte, per the protocol).
func appendUintValue(types, values []byte, v uint64) ([]byte, []byte) {
	types = append(types, fieldLongLong, fieldUnsignedFlag)
	values = binary.LittleEndian.AppendUint64(values, v)
	return types, values
}

// appendBytesValue appends v as a fieldString-typed, length-encoded value —
// used for both string and []byte args (MySQL's binary protocol doesn't
// distinguish them in parameter position; the column's own declared type on
// the server side governs how the bytes are interpreted).
func appendBytesValue(types, values []byte, v []byte) ([]byte, []byte) {
	types = append(types, fieldString, 0x00)
	values = appendLenEncInt(values, uint64(len(v)))
	values = append(values, v...)
	return types, values
}

// valueOf resolves a driver.Valuer to its underlying value before the type
// switch below sees it, same as database/sql itself does.
func valueOf(a any) (any, error) {
	if dv, ok := a.(driver.Valuer); ok {
		v, err := dv.Value()
		if err != nil {
			return nil, fmt.Errorf("driver.Valuer.Value: %w", err)
		}
		return v, nil
	}
	return a, nil
}

// buildExecutePayload encodes a COM_STMT_EXECUTE for stmtID, binding args in
// order. Supports nil, bool, every sized int/uint (unsigned gets the
// protocol's unsigned type flag), float32/64, string, []byte (both encoded
// as length-prefixed fieldString values — see appendBytesValue), time.Time
// (encoded as a formatted string — see binTimeLayout), and driver.Valuer.
//
// String/[]byte values are length-encoded per the real MySQL protocol
// integer encoding (appendLenEncInt) rather than capped at a fixed size;
// the only hard ceiling is writePacket's maxPacketPayload, since this
// package doesn't implement COM_STMT_SEND_LONG_DATA.
func buildExecutePayload(stmtID uint32, args []any) ([]byte, error) {
	head := make([]byte, 0, 9)
	var b4 [4]byte
	head = append(head, comStmtExecute)
	binary.LittleEndian.PutUint32(b4[:], stmtID)
	head = append(head, b4[:]...)
	head = append(head, 0x00) // flags: CURSOR_TYPE_NO_CURSOR
	binary.LittleEndian.PutUint32(b4[:], 1)
	head = append(head, b4[:]...) // iteration_count = 1

	if len(args) == 0 {
		return head, nil
	}

	nullMask := make([]byte, (len(args)+7)/8)
	types := make([]byte, 0, len(args)*2)
	values := make([]byte, 0, 64)

	for i, a := range args {
		v, err := valueOf(a)
		if err != nil {
			return nil, fmt.Errorf("arg %d: %w", i, err)
		}
		switch x := v.(type) {
		case nil:
			nullMask[i/8] |= 1 << uint(i%8)
			types = append(types, fieldNULL, 0x00)
		case bool:
			types = append(types, fieldTiny, 0x00)
			if x {
				values = append(values, 0x01)
			} else {
				values = append(values, 0x00)
			}
		case int:
			types, values = appendIntValue(types, values, int64(x))
		case int8:
			types, values = appendIntValue(types, values, int64(x))
		case int16:
			types, values = appendIntValue(types, values, int64(x))
		case int32:
			types, values = appendIntValue(types, values, int64(x))
		case int64:
			types, values = appendIntValue(types, values, x)
		case uint:
			types, values = appendUintValue(types, values, uint64(x))
		case uint8:
			types, values = appendUintValue(types, values, uint64(x))
		case uint16:
			types, values = appendUintValue(types, values, uint64(x))
		case uint32:
			types, values = appendUintValue(types, values, uint64(x))
		case uint64:
			types, values = appendUintValue(types, values, x)
		case float32:
			types = append(types, fieldDouble, 0x00)
			values = binary.LittleEndian.AppendUint64(values, math.Float64bits(float64(x)))
		case float64:
			types = append(types, fieldDouble, 0x00)
			values = binary.LittleEndian.AppendUint64(values, math.Float64bits(x))
		case string:
			types, values = appendBytesValue(types, values, []byte(x))
		case []byte:
			if x == nil {
				nullMask[i/8] |= 1 << uint(i%8)
				types = append(types, fieldNULL, 0x00)
				continue
			}
			types, values = appendBytesValue(types, values, x)
		case time.Time:
			types, values = appendBytesValue(types, values, []byte(x.Format(binTimeLayout)))
		default:
			return nil, fmt.Errorf("arg %d: unsupported type %T (not in database/sql/driver.Value's set and doesn't implement driver.Valuer)", i, a)
		}
	}

	payload := make([]byte, 0, len(head)+len(nullMask)+1+len(types)+len(values))
	payload = append(payload, head...)
	payload = append(payload, nullMask...)
	payload = append(payload, 0x01) // new_params_bound_flag
	payload = append(payload, types...)
	payload = append(payload, values...)
	return payload, nil
}

// drainExecuteResponse reads exactly one EXECUTE's response off the wire —
// a single OK/ERR packet for a non-row-returning statement, or (for one
// that returns rows) the column-count/column-defs/EOF header followed by
// its rows.
//
// Rows are never buffered here. For a row-returning statement, cb (if
// non-nil) is invoked exactly once, synchronously, with a RowIterator that
// reads directly off raw as the caller calls Next(); if cb is nil, the rows
// are simply never decoded into anything a caller can see. Either way, any
// rows cb (or the caller) didn't consume are drained automatically before
// this function returns, so raw is correctly positioned at the next
// statement's response regardless of how much of the result set was
// actually read.
func drainExecuteResponse(raw io.Reader, hasResultSet bool, cb func(*RowIterator)) error {
	resp, err := readPacket(raw)
	if err != nil {
		return err
	}
	if len(resp) == 0 {
		return fmt.Errorf("empty response packet")
	}
	if resp[0] == 0xFF {
		return newSQLError(resp)
	}
	if !hasResultSet {
		if resp[0] != 0x00 {
			return fmt.Errorf("expected OK, got first byte 0x%02x", resp[0])
		}
		return nil
	}

	// columnCount comes straight off the wire — do not use it to pre-size
	// cols (make([]Column, 0, columnCount) panics with "cap out of range"
	// for a maliciously/accidentally huge value; found by FuzzDrainExecuteResponse).
	// It's still safe as the loop bound below: a bogus huge count just
	// means the loop runs until the next readPacket call hits EOF/an error
	// on the exhausted stream, same as any other truncated-input case.
	columnCount := readLenEncInt(resp)
	var cols []Column
	for i := uint64(0); i < columnCount; i++ {
		defPkt, err := readPacket(raw)
		if err != nil {
			return err
		}
		col, err := decodeColumnDef(defPkt)
		if err != nil {
			return fmt.Errorf("column %d: %w", i, err)
		}
		cols = append(cols, col)
	}
	if columnCount > 0 {
		if _, err := readPacket(raw); err != nil { // EOF after column defs
			return err
		}
	}

	it := &RowIterator{cols: cols, raw: raw}
	if cb != nil {
		cb(it)
	}
	for it.Next() != nil { // drain whatever cb (or no one) left unread
	}
	return it.err
}

func writeComQuery(w io.Writer, text string) error {
	return writePacket(w, append([]byte{comQuery}, text...))
}

// readOKorErr reads one OK/ERR-only response (used for BEGIN/COMMIT/
// ROLLBACK, none of which return rows). An ERR packet is a *SQLError — the
// wire protocol round-tripped fine, the server just rejected the command —
// distinguishable via errors.As from a connection/protocol-level failure
// (a read error, or a malformed/unexpected packet).
func readOKorErr(raw io.Reader) error {
	resp, err := readPacket(raw)
	if err != nil {
		return err
	}
	if len(resp) == 0 {
		return fmt.Errorf("empty response packet")
	}
	if resp[0] == 0xFF {
		return newSQLError(resp)
	}
	if resp[0] != 0x00 {
		return fmt.Errorf("expected OK, got first byte 0x%02x", resp[0])
	}
	return nil
}

// Execute sends BEGIN, writes every statement in b's EXECUTE packet
// back-to-back (preparing any not-yet-cached SQL text first), then reads
// all responses. If every statement succeeded, Execute sends COMMIT itself
// before returning. If any statement failed, Execute does NOT send
// ROLLBACK — the transaction is left open on c, and the caller must
// explicitly call c.Rollback (or otherwise resolve it) before reusing c.
// If the caller forgets, the next Execute/ExecuteAutoCommit on c sends
// ROLLBACK first, in the same write as the new batch, so a failed batch's
// leftovers are never committed; Close on a pooled Conn in that state
// destroys the connection instead of idling it.
//
// If a statement fails with a deadlock (or another error after which TiDB
// rolls back the whole transaction), the statements pipelined after it
// still run, but in a new implicit transaction rather than under
// autocommit; Rollback discards them too. See ExecuteResult.TxnAborted.
//
// If every statement succeeded but COMMIT itself is then rejected by the
// server, Execute returns a non-nil *CommitError (check with errors.As)
// alongside an ExecuteResult with AllSucceeded false — see CommitError's
// doc comment for why c stays healthy and reusable in that case, and why
// Rollback neither applies nor is needed.
//
// A connection/protocol-level failure (as opposed to a per-statement
// SQL-level ERR or a *CommitError) returns a non-nil error and leaves c
// unusable — the caller must Close it and Dial a new one.
//
// BEGIN is pipelined together with the batch's EXECUTEs (see the package
// doc comment); in the vanishingly rare case that BEGIN itself is rejected,
// Execute returns a non-nil *BeginFailedError (check with errors.As) — c
// stays usable (the wire didn't desync, only the transaction never
// started), and BeginFailedError.Statements reports every statement's real
// outcome, since each one already ran under autocommit instead of inside a
// transaction. See BeginFailedError's doc comment for how to tell an
// all-succeeded (nothing to repair) outcome from a partially-applied one.
//
// Only pessimistic transactions make sense here: a mid-pipeline failure
// does not stop already-written EXECUTEs from running (each is an
// independent command to the server — it has no idea they're "one batch"),
// so row locks must already be held as each statement runs, not deferred to
// commit, for "any failure → roll back everything" to stay correct.
// Optimistic transactions defer conflict detection to COMMIT (prewrite)
// time — a conflict there fails the whole transaction at once, with no way
// to attribute it back to the one statement that actually collided, which
// defeats the per-statement Callback this package is built around. This
// package does not support optimistic transactions and has no plans to.
func (c *Conn) Execute(ctx context.Context, b *Batch) (*ExecuteResult, error) {
	return c.execute(ctx, b, true)
}

// ExecuteAutoCommit pipelines every statement in b exactly like Execute —
// preparing any not-yet-cached SQL text, writing every EXECUTE back-to-back,
// then reading all responses — but never sends BEGIN or COMMIT. Each
// statement commits on its own as it executes, the same as issuing them one
// at a time with no explicit transaction (MySQL's session-default
// autocommit behavior). Since sessions otherwise run with autocommit=0 (see
// Dial), the pipeline is wrapped in SET autocommit=1 ... SET autocommit=0
// within the same single write; their responses are read separately and
// never shift a statement's Index. There is no transaction to roll back
// afterward —
// whatever already executed is already durable, successful or not — so
// calling Rollback after ExecuteAutoCommit is unnecessary, though harmless
// (it's a no-op with nothing open to roll back).
//
// This trades away the one thing Execute's BEGIN/COMMIT round trips buy —
// all-or-nothing atomicity across the batch — for two fewer round trips per
// call. It fits a read-only batch, or one where a partial/failed write
// genuinely doesn't need undoing (e.g. best-effort logging); anything that
// needs "every statement in this batch lands, or none do" must use Execute
// instead.
func (c *Conn) ExecuteAutoCommit(ctx context.Context, b *Batch) (*ExecuteResult, error) {
	return c.execute(ctx, b, false)
}

// readStatementResponses reads stmts' pipelined EXECUTE responses off c.raw,
// in order, invoking each statement's Callback exactly once regardless of
// which path produced its outcome (see Statement.Callback) — shared between
// execute's normal (BEGIN succeeded or no explicit transaction) path and its
// *BeginFailedError path, since reading N already-written EXECUTE responses
// is identical either way.
//
// Returns one error per statement (nil for success, typically a *SQLError
// otherwise) and, separately, the first connection/protocol-level failure
// encountered (nil if none). A non-nil protoErr means the wire can no
// longer be trusted from that point on — the caller must mark c broken and
// must not treat any statement at or after the failing index as read; a
// non-nil protoErr always comes with a nil stmtErrs slice for exactly this
// reason (don't hand back partial results that look complete).
func (c *Conn) readStatementResponses(stmts []Statement, hasResultSet []bool) (stmtErrs []error, protoErr error) {
	stmtErrs = make([]error, len(stmts))
	for i, s := range stmts {
		hrs := hasResultSet[i]

		// calledViaStream tracks whether cb below actually ran (it may not:
		// a statement that fails outright — e.g. an ERR packet instead of a
		// result-set header — never reaches the streaming branch inside
		// drainExecuteResponse). Only when it didn't run do we invoke
		// s.Callback ourselves afterward, so it fires exactly once either
		// way.
		calledViaStream := false
		var cb func(*RowIterator)
		if s.Callback != nil && hrs {
			cb = func(it *RowIterator) {
				calledViaStream = true
				sr := StatementResult{Index: i, SQL: s.SQL, HasResultSet: true, Rows: it}
				s.Callback(&sr)
			}
		}

		err := drainExecuteResponse(c.raw, hrs, cb)
		if s.Callback != nil && !calledViaStream {
			sr := StatementResult{Index: i, SQL: s.SQL, HasResultSet: hrs, Err: err}
			s.Callback(&sr)
		}
		if err != nil {
			var sqlErr *SQLError
			if !errors.As(err, &sqlErr) {
				// Connection/protocol-level failure: we can no longer trust
				// response-stream alignment for the remaining statements.
				return nil, fmt.Errorf("reading response #%d: %w", i, err)
			}
			stmtErrs[i] = err
		}
	}
	return stmtErrs, nil
}

// execute is Execute and ExecuteAutoCommit's shared implementation;
// explicitTxn selects whether BEGIN/COMMIT wrap the pipelined EXECUTEs.
func (c *Conn) execute(ctx context.Context, b *Batch, explicitTxn bool) (*ExecuteResult, error) {
	stmts := b.Statements()
	if len(stmts) == 0 {
		return &ExecuteResult{AllSucceeded: true}, nil
	}

	ids := make([]uint32, len(stmts))
	hasResultSet := make([]bool, len(stmts))
	for i, s := range stmts {
		ps, err := c.prepare(s.SQL)
		if err != nil {
			c.broken = true
			return nil, fmt.Errorf("prepare statement #%d (%s): %w", i, s.SQL, err)
		}
		ids[i] = ps.id
		hasResultSet[i] = ps.hasResultSet
	}

	// Every command of the pipeline is encoded into one buffer first and
	// then handed to the socket in a single Write call, rather than one
	// Write per packet. Two reasons:
	//
	//  1. With TCP_NODELAY (Go's default for TCP conns), one Write per
	//     packet can leave as one TCP segment per packet. A single Write
	//     lets the kernel pack the whole pipeline into as few segments as
	//     the MSS allows — for a typical small OLTP batch, exactly one.
	//  2. Encoding every payload before writing anything means an encode
	//     error (bad argument type, oversize payload) leaves nothing on the
	//     wire, so the Conn stays in sync. Writing packet by packet could
	//     fail halfway, after BEGIN and earlier EXECUTEs were already sent
	//     with their responses never read.
	//
	// The leading commands' responses (ROLLBACK, BEGIN / SET autocommit=1)
	// are read right before the per-statement read loop rather than
	// synchronously here: once every statement is already prepared (the
	// common case on a reused Conn — see stmtCacheLimit), this is the
	// difference between two round trips for a batch and one.
	//
	// The pipeline is:
	//
	//   [ROLLBACK] BEGIN            EXECUTE... (then COMMIT, separately)
	//   [ROLLBACK] SET autocommit=1 EXECUTE... SET autocommit=0
	//
	// ROLLBACK is present only if an earlier failed batch was never rolled
	// back. It must come first: both BEGIN and SET autocommit=1 implicitly
	// COMMIT an open transaction, which would commit that batch's
	// leftovers.
	rollbackFirst := c.needsRollback
	var pipeline bytes.Buffer
	if rollbackFirst {
		if err := writeComQuery(&pipeline, "ROLLBACK"); err != nil {
			return nil, fmt.Errorf("encode ROLLBACK: %w", err)
		}
	}
	lead := "BEGIN"
	if !explicitTxn {
		lead = "SET autocommit=1"
	}
	if err := writeComQuery(&pipeline, lead); err != nil {
		return nil, fmt.Errorf("encode %s: %w", lead, err)
	}
	for i, s := range stmts {
		payload, err := buildExecutePayload(ids[i], s.Args)
		if err != nil {
			return nil, fmt.Errorf("encode exec #%d (%s): %w", i, s.SQL, err)
		}
		if err := writePacket(&pipeline, payload); err != nil {
			return nil, fmt.Errorf("encode exec #%d (%s): %w", i, s.SQL, err)
		}
	}
	if !explicitTxn {
		if err := writeComQuery(&pipeline, "SET autocommit=0"); err != nil {
			return nil, fmt.Errorf("encode SET autocommit=0: %w", err)
		}
	}
	if _, err := c.raw.Write(pipeline.Bytes()); err != nil {
		c.broken = true
		return nil, fmt.Errorf("write pipeline: %w", err)
	}

	if rollbackFirst {
		if err := readOKorErr(c.raw); err != nil {
			// Practically unreachable (ROLLBACK is not rejected by TiDB),
			// but if it happens, whatever was left open has already been
			// implicitly committed by the BEGIN/SET right behind it. The
			// remaining responses are not read, so the wire is out of sync
			// and c must be discarded either way.
			c.broken = true
			return nil, fmt.Errorf("ROLLBACK of an earlier failed batch (prepended to this pipeline) failed: %w", err)
		}
		c.needsRollback = false
	}

	if !explicitTxn {
		return c.finishAutoCommit(stmts, hasResultSet)
	}

	if err := readOKorErr(c.raw); err != nil {
		var sqlErr *SQLError
		if !errors.As(err, &sqlErr) {
			// A genuine protocol-level failure reading BEGIN's own
			// response (not an ERR packet — a read error, a malformed
			// packet) desyncs the wire before we ever get to the
			// EXECUTEs' responses. Nothing past this point is readable.
			c.broken = true
			return nil, fmt.Errorf("BEGIN failed: %w", err)
		}
		// BEGIN was cleanly rejected (an ERR packet) — the wire itself
		// did not desync. The N EXECUTEs already written right behind
		// it in the same pipeline have already reached the server and
		// been processed outside the transaction this call promised (in
		// an implicit, uncommitted one, since the session runs with
		// autocommit=0) — but their responses are still well-formed and
		// still readable in order, exactly like the normal path below.
		// Read them for real, so *BeginFailedError can report every
		// statement's actual outcome instead of discarding a connection
		// that's still perfectly usable.
		stmtErrs, protoErr := c.readStatementResponses(stmts, hasResultSet)
		if protoErr != nil {
			c.broken = true
			return nil, protoErr
		}
		c.needsRollback = true
		allSucceeded := true
		failed := make([]BeginFailedStatement, len(stmts))
		for i, s := range stmts {
			failed[i] = BeginFailedStatement{Index: i, SQL: s.SQL, Args: s.Args, Err: stmtErrs[i]}
			if stmtErrs[i] != nil {
				allSucceeded = false
			}
		}
		return &ExecuteResult{AllSucceeded: allSucceeded}, &BeginFailedError{Err: sqlErr, Statements: failed}
	}

	stmtErrs, protoErr := c.readStatementResponses(stmts, hasResultSet)
	if protoErr != nil {
		c.broken = true
		return nil, protoErr
	}
	res := &ExecuteResult{AllSucceeded: true}
	for i, e := range stmtErrs {
		if e == nil {
			continue
		}
		res.AllSucceeded = false
		if !res.TxnAborted && abortsTxn(e) {
			res.TxnAborted = true
			res.AbortedAt = i
		}
	}
	if !res.AllSucceeded {
		c.needsRollback = true
		return res, nil
	}

	if err := writeComQuery(c.raw, "COMMIT"); err != nil {
		c.broken = true
		return nil, fmt.Errorf("write COMMIT: %w", err)
	}
	if err := readOKorErr(c.raw); err != nil {
		var sqlErr *SQLError
		if errors.As(err, &sqlErr) {
			// The wire round-tripped fine; the server rejected COMMIT
			// itself and has already rolled back server-side (see
			// CommitError's doc comment) — c is healthy, only the
			// batch's net effect didn't land.
			return &ExecuteResult{AllSucceeded: false}, &CommitError{Err: sqlErr}
		}
		// A genuine protocol-level failure reading COMMIT's response —
		// the wire could be desynced. Discard c.
		c.broken = true
		return nil, fmt.Errorf("COMMIT failed: %w", err)
	}
	return res, nil
}

// finishAutoCommit reads the rest of an ExecuteAutoCommit pipeline's
// responses: SET autocommit=1, the statements, SET autocommit=0.
//
// Either SET being rejected is not expected to happen, but neither can be
// treated as a per-statement failure: if SET autocommit=1 failed, the
// statements ran inside an implicit transaction that was never committed;
// if SET autocommit=0 failed, the session is left in autocommit mode, which
// would silently reintroduce the problem autocommit=0 exists to prevent
// (see sessionDSN). Both responses are still read so every callback fires
// and the wire stays in sync, but c is then marked broken: closing it is
// what discards the uncommitted transaction / the autocommit session.
func (c *Conn) finishAutoCommit(stmts []Statement, hasResultSet []bool) (*ExecuteResult, error) {
	setOnErr := readOKorErr(c.raw)
	var sqlErr *SQLError
	if setOnErr != nil && !errors.As(setOnErr, &sqlErr) {
		c.broken = true
		return nil, fmt.Errorf("SET autocommit=1 failed: %w", setOnErr)
	}
	stmtErrs, protoErr := c.readStatementResponses(stmts, hasResultSet)
	if protoErr != nil {
		c.broken = true
		return nil, protoErr
	}
	setOffErr := readOKorErr(c.raw)
	if setOffErr != nil && !errors.As(setOffErr, &sqlErr) {
		c.broken = true
		return nil, fmt.Errorf("SET autocommit=0 failed: %w", setOffErr)
	}
	if setOnErr != nil {
		c.broken = true
		return nil, fmt.Errorf("SET autocommit=1 was rejected, so the batch ran inside an implicit transaction that was not committed; this Conn is unusable, Close it to discard that transaction: %w", setOnErr)
	}
	if setOffErr != nil {
		c.broken = true
		return nil, fmt.Errorf("SET autocommit=0 after the batch was rejected (the statements themselves ran and committed as reported to their callbacks); this Conn is unusable: %w", setOffErr)
	}
	allOK := true
	for _, e := range stmtErrs {
		if e != nil {
			allOK = false
			break
		}
	}
	return &ExecuteResult{AllSucceeded: allOK}, nil
}

// Rollback sends ROLLBACK on c. Call this after Execute returns an
// ExecuteResult with AllSucceeded false and a nil error (i.e. one of the
// batch's statements failed), before reusing c for another Batch. It's
// unnecessary — though harmless — after ExecuteAutoCommit (no transaction
// was ever opened) or after a *CommitError (TiDB already rolled back
// server-side when COMMIT was rejected): either way there's nothing left
// to roll back, so Rollback is just a no-op in those cases.
func (c *Conn) Rollback(ctx context.Context) error {
	if err := writeComQuery(c.raw, "ROLLBACK"); err != nil {
		c.broken = true
		return fmt.Errorf("write ROLLBACK: %w", err)
	}
	if err := readOKorErr(c.raw); err != nil {
		c.broken = true
		return err
	}
	c.needsRollback = false
	return nil
}
