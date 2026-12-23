// Package security implements tenant authentication, rate limiting, audit
// logging and PII redaction for the Boosters API and outbox.
package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Authenticator verifies HS256 JWTs carrying a tenant_id claim and checks it
// against the x-tenant-id header/metadata. An empty key enables local demo mode.
type Authenticator struct {
	Key []byte
	Now func() time.Time
}

// NewAuthenticator creates an Authenticator with the given HMAC key.
func NewAuthenticator(key []byte) *Authenticator {
	return &Authenticator{Key: key, Now: time.Now}
}

func (a *Authenticator) now() time.Time {
	if a.Now != nil {
		return a.Now().UTC()
	}
	return time.Now().UTC()
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
}

type jwtClaims struct {
	TenantID string `json:"tenant_id"`
	IssuedAt int64  `json:"iat"`
	Expires  int64  `json:"exp"`
}

// Sign issues a one-hour HS256 JWT for the tenant (local clients and tests).
func (a *Authenticator) Sign(tenantID string) (string, error) {
	if len(a.Key) == 0 || tenantID == "" {
		return "", status.Error(codes.FailedPrecondition, "signing key and tenant required")
	}
	now := a.now()
	h, err := json.Marshal(jwtHeader{Alg: "HS256", Typ: "JWT"})
	if err != nil {
		return "", err
	}
	c, err := json.Marshal(jwtClaims{
		TenantID: tenantID, IssuedAt: now.Unix(), Expires: now.Add(time.Hour).Unix(),
	})
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(h) + "." + enc.EncodeToString(c)
	mac := hmac.New(sha256.New, a.Key)
	mac.Write([]byte(signingInput))
	return signingInput + "." + enc.EncodeToString(mac.Sum(nil)), nil
}

// Authenticate validates the bearer JWT and returns its tenant ID only when it
// matches headerTenant. In local demo mode (empty key) the header is trusted.
func (a *Authenticator) Authenticate(headerTenant, authorization string) (string, error) {
	if headerTenant == "" {
		return "", status.Error(codes.Unauthenticated, "missing x-tenant-id")
	}
	if len(a.Key) == 0 {
		return headerTenant, nil
	}
	token := strings.TrimPrefix(authorization, "Bearer ")
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", status.Error(codes.Unauthenticated, "invalid bearer token")
	}
	enc := base64.RawURLEncoding
	headerBytes, err := enc.DecodeString(parts[0])
	if err != nil {
		return "", status.Error(codes.Unauthenticated, "invalid token header")
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil || hdr.Alg != "HS256" {
		return "", status.Error(codes.Unauthenticated, "unsupported token algorithm")
	}
	sig, err := enc.DecodeString(parts[2])
	if err != nil {
		return "", status.Error(codes.Unauthenticated, "invalid token signature")
	}
	mac := hmac.New(sha256.New, a.Key)
	mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return "", status.Error(codes.Unauthenticated, "invalid token signature")
	}
	claimsBytes, err := enc.DecodeString(parts[1])
	if err != nil {
		return "", status.Error(codes.Unauthenticated, "invalid token claims")
	}
	var claims jwtClaims
	if err := json.Unmarshal(claimsBytes, &claims); err != nil || claims.TenantID == "" {
		return "", status.Error(codes.Unauthenticated, "missing tenant claim")
	}
	if claims.Expires <= a.now().Unix() {
		return "", status.Error(codes.Unauthenticated, "token expired")
	}
	if !hmac.Equal([]byte(claims.TenantID), []byte(headerTenant)) {
		return "", status.Error(codes.PermissionDenied, "tenant claim mismatch")
	}
	return claims.TenantID, nil
}
