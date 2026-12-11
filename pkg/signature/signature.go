// Package signature signs and verifies Hookpost webhook payloads.
//
// Receivers import it to check that a request really came from Hookpost:
//
//	err := signature.Verify(r.Header.Get(signature.Header), secret, body, 5*time.Minute, time.Now())
//
// The header looks like "t=1700000000,v1=5257a8...,v1=9a1c3e...". The signed message is
// "<t>.<raw body>", HMAC-SHA256 with the endpoint secret, hex encoded. More than one v1 value
// is present while a rotated secret is still valid.
package signature

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Header is the HTTP header carrying the signature.
const Header = "Hookpost-Signature"

// Verification errors.
var (
	ErrBadHeader = errors.New("signature: malformed header")
	ErrNoMatch   = errors.New("signature: no signature matches the payload")
	ErrTooOld    = errors.New("signature: timestamp outside the tolerance window")
)

// Sign returns a header value for body at ts, with one v1 signature per secret.
func Sign(ts time.Time, body []byte, secrets ...string) string {
	t := strconv.FormatInt(ts.Unix(), 10)
	var b strings.Builder
	b.WriteString("t=" + t)
	for _, s := range secrets {
		b.WriteString(",v1=" + compute(s, t, body))
	}
	return b.String()
}

func compute(secret, t string, body []byte) string {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(t))
	h.Write([]byte{'.'})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

// Verify checks header against body and secret. It compares in constant time and rejects
// timestamps more than tolerance away from now, which stops replay of captured requests.
func Verify(header, secret string, body []byte, tolerance time.Duration, now time.Time) error {
	var ts string
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			return ErrBadHeader
		}
		switch k {
		case "t":
			ts = v
		case "v1":
			sigs = append(sigs, v)
		}
	}
	if ts == "" || len(sigs) == 0 {
		return ErrBadHeader
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return ErrBadHeader
	}
	if d := now.Sub(time.Unix(sec, 0)); d > tolerance || d < -tolerance {
		return fmt.Errorf("%w (%s)", ErrTooOld, d.Round(time.Second))
	}
	want := []byte(compute(secret, ts, body))
	for _, s := range sigs {
		if hmac.Equal([]byte(s), want) {
			return nil
		}
	}
	return ErrNoMatch
}
