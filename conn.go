// Package binarymultistmt pipelines a transaction's statements over MySQL's
// binary protocol (COM_STMT_PREPARE/COM_STMT_EXECUTE) with no per-statement
// network round trip — all of a batch's EXECUTE packets are written
// back-to-back before any response is read, instead of go-sql-driver's (and
// database/sql's) normal write-command-then-synchronously-read-its-response
// convention.
//
// This only works by stepping outside database/sql entirely once the
// connection is established: a custom dial function registered via
// go-sql-driver/mysql's own public mysql.RegisterDialContext hook captures
// the real net.Conn alongside letting the driver do its normal
// handshake/authentication over it. Once that completes, this package reads
// and writes raw bytes on the same socket directly — the *sql.Conn/*sql.DB
// pair is kept open only to hold the connection pool slot and must never be
// used through the driver API again, since this package's raw writes
// permanently desync the driver's internal per-connection sequence-number
// bookkeeping.
//
// See the package README for status, known limitations (most notably: TLS
// is not yet supported — see the TLS-support issue), and the semantics
// around failed batches (Conn.Execute auto-commits only on full success; on
// any failure it returns per-statement results and leaves the transaction
// open for the caller to explicitly Rollback).
package binarymultistmt

import (
	"container/list"
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
)

// defaultStmtCacheLimit caps how many distinct prepared statements a Conn
// keeps open before prepare() evicts the least-recently-used one (sending
// COM_STMT_CLOSE for it — see prepare()). This package hijacks the whole
// connection for its own exclusive use, so the session's server-side plan
// cache (tidb_session_plan_cache_size, default 100 as of TiDB v8.5) holds
// nothing but plans for statements this Conn itself prepared. Keeping the
// client-side cache a bit smaller than that keeps this Conn's own LRU the
// one deciding evictions, rather than occasionally racing TiDB's: if the
// client thinks a statement is still cached but the server already evicted
// its plan under memory/count pressure, EXECUTE still works (TiDB just
// re-plans it), but silently pays for a plan rebuild this package thought
// it had avoided.
const defaultStmtCacheLimit = 90

var dialSeq atomic.Uint64

// dialNetworkName returns a process-wide-unique network name for this Dial
// call's custom dial hook, so concurrent Dial calls never race on a shared
// capture channel.
func dialNetworkName() string {
	return "tbms" + strconv.FormatUint(dialSeq.Add(1), 10)
}

// Conn is one physical connection, hijacked for direct binary-protocol
// pipelining after go-sql-driver/mysql establishes it. Not safe for
// concurrent use — mirrors a single *sql.Conn's single-writer assumption.
type Conn struct {
	raw      net.Conn
	db       *sql.DB // set only for a Dial-sourced Conn; see Close
	pool     *DB     // set only for an AcquireConn-sourced Conn; see Close
	broken   bool    // set on any connection/protocol-level failure — see execute.go
	poolConn *sql.Conn

	// needsRollback is set when Execute leaves server-side work that must
	// never be committed (a failed batch, or a rejected BEGIN) and cleared
	// once a ROLLBACK for it succeeds. See execute's pipeline construction
	// for why a leftover must be rolled back before anything else runs.
	needsRollback bool

	stmtCacheLimit int                      // see defaultStmtCacheLimit; <= 0 means unlimited
	stmtCache      map[string]*list.Element // sqlText -> its node in stmtLRU
	stmtLRU        *list.List               // front = most recently used; Value is *stmtCacheEntry
}

type preparedStmt struct {
	id         uint32
	paramCount int
	// hasResultSet comes straight from COM_STMT_PREPARE's own column-count
	// field (0 means no result set) — the server's ground truth, not a
	// caller-supplied guess. See prepare().
	hasResultSet bool
}

// stmtCacheEntry is one stmtLRU node's Value.
type stmtCacheEntry struct {
	sqlText string
	stmt    preparedStmt
}

// SetStmtCacheLimit overrides c's prepared-statement cache limit (see
// defaultStmtCacheLimit), e.g. to match a cluster's non-default
// tidb_session_plan_cache_size. n <= 0 disables eviction entirely (the
// cache grows without bound, and this package never sends COM_STMT_CLOSE).
// Call this before c's first Execute/ExecuteAutoCommit — it only affects
// evictions prepare() performs afterward.
func (c *Conn) SetStmtCacheLimit(n int) {
	c.stmtCacheLimit = n
}

// Dial opens dsn (a standard go-sql-driver/mysql DSN) via the driver's
// normal handshake/auth, then hijacks the underlying net.Conn for direct
// binary-protocol use. The returned Conn owns that connection for its
// lifetime; call Close when done.
//
// The session always runs with autocommit=0, so that Rollback can undo
// every statement of a failed batch even when a deadlock made TiDB abort
// the transaction mid-batch (see ExecuteResult.TxnAborted). A DSN that sets
// autocommit to anything else is rejected with an error.
func Dial(ctx context.Context, dsn string) (*Conn, error) {
	netName := dialNetworkName()
	hijackDSN, err := sessionDSN(dsn, netName)
	if err != nil {
		return nil, err
	}
	capture := make(chan net.Conn, 1)
	mysql.RegisterDialContext(netName, func(ctx context.Context, addr string) (net.Conn, error) {
		d := net.Dialer{}
		c, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		capture <- c
		return c, nil
	})

	db, err := sql.Open("mysql", hijackDSN)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)

	pc, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, err
	}

	var nc net.Conn
	select {
	case nc = <-capture:
	case <-ctx.Done():
		db.Close()
		return nil, ctx.Err()
	}
	// The driver's handshake sets an absolute SetReadDeadline/
	// SetWriteDeadline (per the DSN's readTimeout/writeTimeout) on this
	// same net.Conn; left in place it expires on its own schedule
	// regardless of when this package actually reads/writes next, causing
	// a spurious i/o timeout. This package manages its own read/write
	// timing from here on, so clear it.
	nc.SetDeadline(time.Time{})

	return &Conn{
		raw:            nc,
		db:             db,
		poolConn:       pc,
		stmtCacheLimit: defaultStmtCacheLimit,
		stmtCache:      make(map[string]*list.Element),
		stmtLRU:        list.New(),
	}, nil
}

// sessionDSN rewrites a caller's DSN for a hijacked connection: its tcp
// network is routed through the dial hook registered as netName, and the
// session is forced to autocommit=0 (sent by the driver as a SET right after
// the handshake, before the connection is hijacked).
//
// Why autocommit=0: when a statement fails with an error after which TiDB
// rolls back the whole transaction rather than just the statement (deadlock
// 1213, or 8147 from a lazy uniqueness check), the session leaves the
// transaction. The statements already pipelined behind the failed one still
// run. Under autocommit=1 each of them would commit on its own and a later
// ROLLBACK could not undo them; under autocommit=0 they run in a new implicit
// transaction that ROLLBACK discards. ExecuteAutoCommit switches autocommit
// on only for the span of its own pipeline (see execute).
//
// A DSN that asks for autocommit to be on is rejected rather than silently
// overridden, since the caller evidently expected different semantics.
func sessionDSN(dsn, netName string) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", err
	}
	for k, v := range cfg.Params {
		if !strings.EqualFold(k, "autocommit") {
			continue
		}
		switch strings.ToLower(strings.Trim(v, "'\"")) {
		case "0", "off", "false":
			delete(cfg.Params, k) // re-added below under one canonical key
		default:
			return "", fmt.Errorf("binarymultistmt: DSN parameter %s=%s is not supported: connections always run with autocommit=0 so that Rollback can undo every statement of a failed batch (use ExecuteAutoCommit for per-statement commits)", k, v)
		}
	}
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	cfg.Params["autocommit"] = "0"
	if cfg.Net == "tcp" {
		cfg.Net = netName
	}
	return cfg.FormatDSN(), nil
}

// destroy physically closes c: the raw socket, and (via driver.ErrBadConn)
// tells database/sql to drop poolConn rather than return it to any pool.
func (c *Conn) destroy() error {
	if c.raw != nil {
		c.raw.Close()
	}
	if c.poolConn != nil {
		c.poolConn.Raw(func(driverConn any) error { return driver.ErrBadConn })
		return c.poolConn.Close()
	}
	return nil
}

// Close releases c. For a Dial-sourced Conn this destroys the connection
// and its dedicated factory *sql.DB. For an AcquireConn-sourced Conn, it
// instead returns c to its DB's own idle pool for reuse by a later
// AcquireConn call — unless c suffered a connection/protocol-level failure
// (see Execute/Rollback's doc comments), or a failed batch on it was never
// rolled back, in which case it is destroyed instead (the server discards
// the open transaction and releases its locks when the connection closes,
// rather than the locks staying held while c sits idle). Either way, c must
// not be used after Close.
func (c *Conn) Close() error {
	if c.pool != nil {
		c.pool.release(c, c.broken || c.needsRollback)
		return nil
	}
	err := c.destroy()
	if c.db != nil {
		if cerr := c.db.Close(); err == nil {
			err = cerr
		}
	}
	return err
}
