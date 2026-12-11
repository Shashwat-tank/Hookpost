package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shashwat-tank/hookpost/internal/apierr"
)

// IdempotencyHeader lets clients retry POSTs safely: the first response for a key is stored
// and replayed for every retry with the same key and the same request.
const IdempotencyHeader = "Idempotency-Key"

// staleLock is how long an in-progress key blocks retries before we assume its request died.
const staleLock = time.Minute

type recorder struct {
	http.ResponseWriter
	status int
	body   bytes.Buffer
}

func (r *recorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	r.body.Write(b)
	return r.ResponseWriter.Write(b)
}

// idempotent wraps a POST handler. Flow:
//  1. INSERT the key as in_progress. If we inserted it, run the handler and store its response.
//  2. If the key exists with a different request hash, reject (422): the key was reused for a different request.
//  3. If it exists and is in progress (and not stale), reject (409) so two copies never run concurrently.
//  4. If it exists and is done, replay the stored status and body.
//
// 5xx responses are not stored, so a client can retry after a server failure.
func idempotent(pool *pgxpool.Pool, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get(IdempotencyHeader)
		if key == "" {
			next(w, r)
			return
		}
		if len(key) > 255 {
			writeError(w, apierr.BadRequest("Idempotency-Key must be at most 255 characters"))
			return
		}
		apiKey := apiKeyFrom(r.Context())
		body := bodyFrom(r.Context())
		sum := sha256.Sum256(append([]byte(r.Method+" "+r.URL.Path+"\n"), body...))
		hash := hex.EncodeToString(sum[:])
		ctx := r.Context()

		won, err := claimKey(ctx, pool, apiKey, key, hash)
		if err != nil {
			writeError(w, err)
			return
		}
		if !won {
			var storedHash, status string
			var code *int
			var stored []byte
			err := pool.QueryRow(ctx, `SELECT request_hash, status, response_code, response_body FROM idempotency_keys
				WHERE api_key=$1 AND key=$2`, apiKey, key).Scan(&storedHash, &status, &code, &stored)
			if errors.Is(err, pgx.ErrNoRows) { // released between our insert and select; ask the client to retry
				writeError(w, conflict("a request with this Idempotency-Key just failed; retry"))
				return
			}
			if err != nil {
				writeError(w, err)
				return
			}
			if storedHash != hash {
				writeError(w, &apierr.Error{Status: http.StatusUnprocessableEntity, Type: "idempotency_error", Code: "idempotency_key_reused",
					Message: "this Idempotency-Key was already used with a different request"})
				return
			}
			if status == "in_progress" {
				writeError(w, conflict("a request with this Idempotency-Key is still in progress"))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Idempotent-Replayed", "true")
			w.WriteHeader(*code)
			_, _ = w.Write(stored)
			return
		}

		rec := &recorder{ResponseWriter: w}
		next(rec, r)
		// Use a fresh context: the response must be saved even if the client hung up.
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if rec.status >= 500 || rec.status == 0 {
			_, _ = pool.Exec(saveCtx, `DELETE FROM idempotency_keys WHERE api_key=$1 AND key=$2`, apiKey, key)
			return
		}
		_, _ = pool.Exec(saveCtx, `UPDATE idempotency_keys SET status='done', response_code=$3, response_body=$4
			WHERE api_key=$1 AND key=$2`, apiKey, key, rec.status, rec.body.Bytes())
	}
}

// claimKey inserts the key, or takes over a stale in-progress row left by a crashed request.
func claimKey(ctx context.Context, pool *pgxpool.Pool, apiKey, key, hash string) (bool, error) {
	tag, err := pool.Exec(ctx, `INSERT INTO idempotency_keys (api_key, key, request_hash, status) VALUES ($1,$2,$3,'in_progress')
		ON CONFLICT (api_key, key) DO UPDATE SET locked_at = now()
		WHERE idempotency_keys.status = 'in_progress' AND idempotency_keys.request_hash = $3
		  AND idempotency_keys.locked_at < now() - make_interval(secs => $4)`, apiKey, key, hash, staleLock.Seconds())
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// PruneIdempotencyKeys deletes keys older than ttl. Run it periodically.
func PruneIdempotencyKeys(ctx context.Context, pool *pgxpool.Pool, ttl time.Duration) (int64, error) {
	tag, err := pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE created_at < now() - make_interval(secs => $1)`, ttl.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
