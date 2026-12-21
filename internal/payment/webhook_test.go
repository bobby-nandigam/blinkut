package payment

import (
	"testing"
	"time"
)

var testSecret = []byte("whsec_test_secret")

func TestVerify_ValidSignature(t *testing.T) {
	body := []byte(`{"event_id":"e1","status":"SUCCEEDED"}`)
	now := time.Now()
	header := Sign(testSecret, now, body)

	if err := Verify(testSecret, header, body, now, DefaultTolerance); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
}

func TestVerify_TamperedBody(t *testing.T) {
	body := []byte(`{"amount_cents":100}`)
	now := time.Now()
	header := Sign(testSecret, now, body)

	tampered := []byte(`{"amount_cents":999}`)
	if err := Verify(testSecret, header, tampered, now, DefaultTolerance); err != ErrSignatureMismatch {
		t.Fatalf("expected ErrSignatureMismatch, got %v", err)
	}
}

func TestVerify_WrongSecret(t *testing.T) {
	body := []byte(`{"x":1}`)
	now := time.Now()
	header := Sign(testSecret, now, body)

	if err := Verify([]byte("other_secret"), header, body, now, DefaultTolerance); err != ErrSignatureMismatch {
		t.Fatalf("expected mismatch with wrong secret, got %v", err)
	}
}

func TestVerify_StaleTimestamp(t *testing.T) {
	body := []byte(`{"x":1}`)
	signedAt := time.Now().Add(-10 * time.Minute)
	header := Sign(testSecret, signedAt, body)

	if err := Verify(testSecret, header, body, time.Now(), DefaultTolerance); err != ErrTimestampStale {
		t.Fatalf("expected ErrTimestampStale, got %v", err)
	}
}

func TestVerify_FutureTimestampWithinTolerance(t *testing.T) {
	body := []byte(`{"x":1}`)
	signedAt := time.Now().Add(1 * time.Minute) // clock skew forward
	header := Sign(testSecret, signedAt, body)

	if err := Verify(testSecret, header, body, time.Now(), DefaultTolerance); err != nil {
		t.Fatalf("small forward skew should pass: %v", err)
	}
}

func TestVerify_MalformedHeader(t *testing.T) {
	for _, h := range []string{"", "garbage", "t=abc,v1=xx", "v1=deadbeef", "t=123"} {
		if err := Verify(testSecret, h, []byte(`{}`), time.Now(), DefaultTolerance); err == nil {
			t.Fatalf("expected error for malformed header %q", h)
		}
	}
}
