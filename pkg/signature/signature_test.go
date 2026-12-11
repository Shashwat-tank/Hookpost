package signature_test

import (
	"errors"
	"testing"
	"time"

	"github.com/Shashwat-tank/hookpost/pkg/signature"
)

func TestSignVerify(t *testing.T) {
	body := []byte(`{"id":"evt_1"}`)
	now := time.Unix(1_700_000_000, 0)
	h := signature.Sign(now, body, "whsec_abc")

	if err := signature.Verify(h, "whsec_abc", body, 5*time.Minute, now.Add(time.Minute)); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
	cases := []struct {
		name, header, secret string
		body                 []byte
		at                   time.Time
		want                 error
	}{
		{"tampered body", h, "whsec_abc", []byte(`{"id":"evt_2"}`), now, signature.ErrNoMatch},
		{"wrong secret", h, "whsec_other", body, now, signature.ErrNoMatch},
		{"replayed later", h, "whsec_abc", body, now.Add(10 * time.Minute), signature.ErrTooOld},
		{"from the future", h, "whsec_abc", body, now.Add(-10 * time.Minute), signature.ErrTooOld},
		{"garbage", "garbage", "whsec_abc", body, now, signature.ErrBadHeader},
		{"no v1", "t=1700000000", "whsec_abc", body, now, signature.ErrBadHeader},
		{"bad t", "t=abc,v1=00", "whsec_abc", body, now, signature.ErrBadHeader},
	}
	for _, tc := range cases {
		if err := signature.Verify(tc.header, tc.secret, tc.body, 5*time.Minute, tc.at); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestRotationSignsWithBothSecrets(t *testing.T) {
	body := []byte(`{}`)
	now := time.Now()
	h := signature.Sign(now, body, "whsec_new", "whsec_old")
	for _, s := range []string{"whsec_new", "whsec_old"} {
		if err := signature.Verify(h, s, body, time.Minute, now); err != nil {
			t.Errorf("secret %s rejected: %v", s, err)
		}
	}
}
