// Package store owns the Postgres connection pool and the schema.
package store

import (
	"context"
	"crypto/rand"
	_ "embed"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

// Open connects to Postgres and applies the schema.
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return pool, nil
}

// InTx runs fn inside a READ COMMITTED transaction. Correctness comes from explicit
// row locks (SELECT ... FOR UPDATE) taken in a fixed order, not from isolation level.
func InTx(ctx context.Context, pool *pgxpool.Pool, fn func(pgx.Tx) error) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

const alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// NewID returns a prefixed random identifier such as "evt_3fA9...".
func NewID(prefix string) string {
	var b strings.Builder
	b.WriteString(prefix)
	b.WriteByte('_')
	max := big.NewInt(int64(len(alphabet)))
	for i := 0; i < 20; i++ {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			panic(err)
		}
		b.WriteByte(alphabet[n.Int64()])
	}
	return b.String()
}

// PruneHistory deletes events older than retention, with their deliveries and attempts,
// unless a delivery for the event is still pending.
func PruneHistory(ctx context.Context, pool *pgxpool.Pool, retention time.Duration) (int64, error) {
	var n int64
	err := InTx(ctx, pool, func(tx pgx.Tx) error {
		const old = `SELECT id FROM events e WHERE created_at < now() - make_interval(secs => $1)
			AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.event_id = e.id AND d.status = 'pending') LIMIT 5000`
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE prune_ids ON COMMIT DROP AS `+old, retention.Seconds()); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM deliveries WHERE event_id IN (SELECT id FROM prune_ids)`); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `DELETE FROM events WHERE id IN (SELECT id FROM prune_ids)`)
		n = tag.RowsAffected()
		return err
	})
	return n, err
}
