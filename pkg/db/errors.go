package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/lib/pq"
)

// IsRefused reports whether Postgres refused the statement for what it
// contained (a value out of range, an invalid character, a constraint), so
// the same statement can never succeed. Lost connections, deadlocks and
// shutdowns are not refusals: those are worth retrying.
func IsRefused(err error) bool {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) {
		return false
	}
	switch pqErr.Code.Class() {
	case "22", "23", "42", "54": // data exception, constraint, invalid statement, program limit
		return true
	}
	return false
}

// IsTransient reports whether Postgres failed the statement for a reason that
// may pass (see IsRefused).
func IsTransient(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && !IsRefused(err)
}

// IsDeadlock reports whether Postgres rolled the transaction back to break a
// deadlock. It can simply be run again.
func IsDeadlock(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "40P01"
}

// Savepoint runs fn inside the current transaction. If Postgres refuses one
// of fn's statements, only fn's writes are undone and the transaction stays
// usable; the refusal is returned. Use it inside WithTx.
func (db *DB) Savepoint(ctx context.Context, fn func() error) error {
	if _, err := db.q.ExecContext(ctx, `SAVEPOINT sp`); err != nil {
		return fmt.Errorf("failed to set savepoint: %w", err)
	}
	if err := fn(); err != nil {
		if _, rbErr := db.q.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp`); rbErr != nil {
			return errors.Join(err, rbErr)
		}
		return err
	}
	if _, err := db.q.ExecContext(ctx, `RELEASE SAVEPOINT sp`); err != nil {
		return fmt.Errorf("failed to release savepoint: %w", err)
	}
	return nil
}
