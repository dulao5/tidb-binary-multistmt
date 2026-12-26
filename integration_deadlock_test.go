//go:build integration

package binarymultistmt

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestIntegration_DeadlockMidBatchIsFullyRolledBack reproduces a deadlock
// in the middle of a pipelined pessimistic transaction. On a deadlock TiDB
// rolls back the whole transaction and the session leaves it, but the
// statements already pipelined behind the deadlocked one still run. With
// the session in autocommit=1 they would each commit on their own and
// Rollback could not undo them; this package runs sessions with
// autocommit=0, so they run in a new implicit transaction instead.
//
// Timeline (session B is a plain driver connection):
//
//	B: BEGIN PESSIMISTIC; UPDATE id=2            (B holds id=2)
//	A: pipeline UPDATE id=1; SELECT SLEEP(2); UPDATE id=2; UPDATE id=3
//	B: UPDATE id=1                               (B waits for A)
//	A: UPDATE id=2 → deadlock (1213), A's txn is rolled back
//	A: UPDATE id=3 still runs
//
// The table must be unchanged once A's failed batch is resolved — either by
// an explicit Rollback, or (if the caller forgets) by the ROLLBACK the next
// Execute prepends to its pipeline.
func TestIntegration_DeadlockMidBatchIsFullyRolledBack(t *testing.T) {
	dsn := testDSN(t)
	for _, explicitRollback := range []bool{true, false} {
		name := "explicit Rollback"
		if !explicitRollback {
			name = "forgotten Rollback, next Execute"
		}
		t.Run(name, func(t *testing.T) {
			table := "tbms_deadlock"
			db, err := sql.Open("mysql", dsn)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer db.Close()
			for _, q := range []string{
				"DROP TABLE IF EXISTS " + table,
				"CREATE TABLE " + table + " (id INT PRIMARY KEY, v INT)",
				"INSERT INTO " + table + " VALUES (1, 0), (2, 0), (3, 0)",
			} {
				if _, err := db.Exec(q); err != nil {
					t.Fatalf("%s: %v", q, err)
				}
			}
			t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

			ctx := context.Background()
			b, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("conn B: %v", err)
			}
			defer b.Close()
			defer b.ExecContext(ctx, "ROLLBACK")
			for _, q := range []string{"BEGIN PESSIMISTIC", "UPDATE " + table + " SET v = v + 1 WHERE id = 2"} {
				if _, err := b.ExecContext(ctx, q); err != nil {
					t.Fatalf("B %s: %v", q, err)
				}
			}

			a, err := Dial(ctx, withPessimisticTxnMode(dsn))
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer a.Close()

			stmtErrs := make([]error, 4)
			rec := func(sr *StatementResult) {
				if sr.Rows != nil {
					for sr.Rows.Next() != nil {
					}
				}
				stmtErrs[sr.Index] = sr.Err
			}
			upd := "UPDATE " + table + " SET v = v + 10 WHERE id = ?"
			batch := NewBatch().
				Add(upd, []any{int64(1)}, rec).
				Add("SELECT SLEEP(2)", nil, rec).
				Add(upd, []any{int64(2)}, rec).
				Add(upd, []any{int64(3)}, rec)

			bDone := make(chan error, 1)
			go func() {
				time.Sleep(700 * time.Millisecond) // A holds id=1 and is sleeping
				_, err := b.ExecContext(ctx, "UPDATE "+table+" SET v = v + 1 WHERE id = 1")
				bDone <- err
			}()

			res, err := a.Execute(ctx, batch)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if bErr := <-bDone; bErr != nil {
				t.Fatalf("B's UPDATE id=1 should succeed once A's txn is rolled back by the deadlock, got %v", bErr)
			}
			if res.AllSucceeded {
				t.Fatalf("expected the batch to fail")
			}
			if !res.TxnAborted || res.AbortedAt != 2 {
				t.Fatalf("expected TxnAborted at #2, got %+v (statement errors %v)", res, stmtErrs)
			}
			if stmtErrs[3] != nil {
				t.Fatalf("statement #3 should have run after the deadlock, got %v", stmtErrs[3])
			}

			if explicitRollback {
				if err := a.Rollback(ctx); err != nil {
					t.Fatalf("Rollback: %v", err)
				}
			} else {
				res, err := a.Execute(ctx, NewBatch().Add("SELECT 1", nil, nil))
				if err != nil || !res.AllSucceeded {
					t.Fatalf("follow-up Execute: res=%+v err=%v", res, err)
				}
			}
			if _, err := b.ExecContext(ctx, "ROLLBACK"); err != nil {
				t.Fatalf("B ROLLBACK: %v", err)
			}

			rows, err := db.Query("SELECT id, v FROM " + table + " ORDER BY id")
			if err != nil {
				t.Fatalf("select: %v", err)
			}
			defer rows.Close()
			var got []string
			for rows.Next() {
				var id, v int
				if err := rows.Scan(&id, &v); err != nil {
					t.Fatalf("scan: %v", err)
				}
				got = append(got, fmt.Sprintf("%d=%d", id, v))
			}
			if want := "[1=0 2=0 3=0]"; fmt.Sprint(got) != want {
				t.Fatalf("table after resolving the failed batch = %v, want %s (statements after the deadlock must not have committed)", got, want)
			}
		})
	}
}

func withPessimisticTxnMode(dsn string) string {
	return withParam(dsn, "tidb_txn_mode=pessimistic")
}

// TestIntegration_SessionAutocommit: Execute's statements see autocommit=0
// (the session default this package forces), ExecuteAutoCommit's see
// autocommit=1, and a DSN asking for autocommit=1 is rejected.
func TestIntegration_SessionAutocommit(t *testing.T) {
	dsn := testDSN(t)
	ctx := context.Background()
	conn, err := Dial(ctx, dsn)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()

	read := func(exec func(context.Context, *Batch) (*ExecuteResult, error)) any {
		var got any
		b := NewBatch().Add("SELECT @@autocommit", nil, func(sr *StatementResult) {
			if row := sr.Rows.Next(); row != nil {
				got = row[0]
			}
		})
		if res, err := exec(ctx, b); err != nil || !res.AllSucceeded {
			t.Fatalf("res=%+v err=%v", res, err)
		}
		return got
	}
	for i, tc := range []struct {
		exec func(context.Context, *Batch) (*ExecuteResult, error)
		want int64
	}{
		{conn.Execute, 0},
		{conn.ExecuteAutoCommit, 1},
		{conn.Execute, 0}, // ExecuteAutoCommit switched it back
	} {
		if got := read(tc.exec); got != tc.want {
			t.Fatalf("step %d: @@autocommit = %v (%T), want %d", i, got, got, tc.want)
		}
	}

	if _, err := Dial(ctx, withParam(dsn, "autocommit=1")); err == nil || !strings.Contains(err.Error(), "not supported") {
		t.Fatalf("expected Dial to reject autocommit=1, got %v", err)
	}
}

func withParam(dsn, kv string) string {
	if strings.Contains(dsn, "?") {
		return dsn + "&" + kv
	}
	return dsn + "?" + kv
}
