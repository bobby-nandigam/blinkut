package payment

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

// Signature verification errors are intentionally coarse: the client learns the
// signature failed, never why (which byte, which clock skew).
var (
	ErrBadSignatureFormat = errors.New("malformed signature header")
	ErrSignatureMismatch  = errors.New("signature mismatch")
	ErrTimestampStale     = errors.New("timestamp outside tolerance")
)

// DefaultTolerance bounds webhook replay: a captured request older than this is
// rejected even if its signature is valid.
const DefaultTolerance = 5 * time.Minute

// Sign builds the header value a provider sends: t=<unix>,v1=<hex HMAC-SHA256>.
// The signed input is "<t>.<raw body>" so the timestamp cannot be swapped.
func Sign(secret []byte, t time.Time, rawBody []byte) string {
	ts := strconv.FormatInt(t.Unix(), 10)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	return fmt.Sprintf("t=%s,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

// Verify checks a signature header against the exact raw body. The body must be
// the bytes read off the wire before any JSON decoding, or the HMAC will differ.
func Verify(secret []byte, header string, rawBody []byte, now time.Time, tolerance time.Duration) error {
	ts, sig, err := parseSignatureHeader(header)
	if err != nil {
		return err
	}

	skew := now.Sub(time.Unix(ts, 0))
	if skew < 0 {
		skew = -skew
	}
	if skew > tolerance {
		return ErrTimestampStale
	}

	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(strconv.FormatInt(ts, 10)))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	expected := mac.Sum(nil)

	provided, err := hex.DecodeString(sig)
	if err != nil {
		return ErrBadSignatureFormat
	}
	// Constant-time comparison defeats timing side channels on the MAC.
	if !hmac.Equal(expected, provided) {
		return ErrSignatureMismatch
	}
	return nil
}

func parseSignatureHeader(header string) (ts int64, v1 string, err error) {
	if header == "" {
		return 0, "", ErrBadSignatureFormat
	}
	for _, part := range strings.Split(header, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			return 0, "", ErrBadSignatureFormat
		}
		switch kv[0] {
		case "t":
			ts, err = strconv.ParseInt(kv[1], 10, 64)
			if err != nil {
				return 0, "", ErrBadSignatureFormat
			}
		case "v1":
			v1 = kv[1]
		}
	}
	if ts == 0 || v1 == "" {
		return 0, "", ErrBadSignatureFormat
	}
	return ts, v1, nil
}
