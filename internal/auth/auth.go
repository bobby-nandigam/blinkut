// Package auth issues and verifies customer JWTs and guards internal endpoints
// with a shared service token.
package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/bobby-nandigam/blinkut/internal/platform/httpx"
	"github.com/golang-jwt/jwt/v4"
)

type ctxKey string

const userKey ctxKey = "user_id"

type Authenticator struct {
	secret       []byte
	serviceToken string
	ttl          time.Duration
}

func New(secret []byte, serviceToken string) *Authenticator {
	return &Authenticator{secret: secret, serviceToken: serviceToken, ttl: 24 * time.Hour}
}

func (a *Authenticator) Issue(userID string) (string, error) {
	claims := jwt.RegisteredClaims{
		Subject:   userID,
		IssuedAt:  jwt.NewNumericDate(time.Now()),
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(a.ttl)),
	}
	return jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(a.secret)
}

func (a *Authenticator) parse(token string) (string, error) {
	var claims jwt.RegisteredClaims
	_, err := jwt.ParseWithClaims(token, &claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, errors.New("unexpected signing method")
		}
		return a.secret, nil
	})
	if err != nil {
		return "", err
	}
	return claims.Subject, nil
}

// RequireUser is middleware that rejects requests without a valid Bearer token
// and puts the user id into the context.
func (a *Authenticator) RequireUser(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token := bearer(r)
		if token == "" {
			httpx.Fail(w, http.StatusUnauthorized, "unauthorized", "missing bearer token")
			return
		}
		userID, err := a.parse(token)
		if err != nil {
			httpx.Fail(w, http.StatusUnauthorized, "unauthorized", "invalid token")
			return
		}
		ctx := context.WithValue(r.Context(), userKey, userID)
		next(w, r.WithContext(ctx))
	}
}

// RequireService guards internal endpoints with the shared service token.
func (a *Authenticator) RequireService(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.serviceToken == "" || r.Header.Get("X-Service-Token") != a.serviceToken {
			httpx.Fail(w, http.StatusUnauthorized, "unauthorized", "invalid service token")
			return
		}
		next(w, r)
	}
}

func UserID(ctx context.Context) string {
	if v, ok := ctx.Value(userKey).(string); ok {
		return v
	}
	return ""
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if h == "" {
		return ""
	}
	parts := strings.SplitN(h, " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}
