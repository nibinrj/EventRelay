package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestMintAndVerifyToken(t *testing.T) {
	secret := "test-jwt-secret-123456"
	token, err := MintToken(secret, "tenant-a", "key-42", time.Hour)
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}

	claims, err := VerifyToken(secret, token)
	if err != nil {
		t.Fatalf("VerifyToken: %v", err)
	}
	if claims.TenantID != "tenant-a" || claims.APIKeyID != "key-42" {
		t.Fatalf("unexpected claims: %+v", claims)
	}
}

func TestVerifyTokenRejectsWrongSecretAndExpired(t *testing.T) {
	token, err := MintToken("secret-1", "tenant-a", "key-1", time.Hour)
	if err != nil {
		t.Fatalf("MintToken: %v", err)
	}
	if _, err := VerifyToken("secret-2", token); err == nil {
		t.Fatalf("expected verification with wrong secret to fail")
	}

	expiredClaims := Claims{
		TenantID: "tenant-a",
		APIKeyID: "key-1",
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(-time.Minute)),
			IssuedAt:  jwt.NewNumericDate(time.Now().Add(-time.Hour)),
		},
	}
	expiredTok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, expiredClaims).SignedString([]byte("secret-1"))
	if err != nil {
		t.Fatalf("sign expired token: %v", err)
	}
	if _, err := VerifyToken("secret-1", expiredTok); err == nil {
		t.Fatalf("expected expired token to fail verification")
	}
}

func TestVerifyTokenRejectsMissingTenantID(t *testing.T) {
	claims := Claims{
		APIKeyID: "key-1",
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		},
	}
	tok, _ := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte("s"))
	if _, err := VerifyToken("s", tok); err == nil {
		t.Fatalf("expected error for missing tenant_id")
	}
}

func TestMiddleware(t *testing.T) {
	secret := "middleware-secret"
	tok, _ := MintToken(secret, "tenant-mw", "key-mw", time.Hour)

	handler := Middleware(secret)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := TenantIDFromContext(r.Context()); got != "tenant-mw" {
			t.Errorf("TenantIDFromContext got %q, want tenant-mw", got)
		}
		w.WriteHeader(http.StatusOK)
	}))

	// Missing auth -> 401
	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing auth got %d, want 401", rec.Code)
	}

	// Valid Bearer header -> 200
	req = httptest.NewRequest(http.MethodGet, "/events", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid bearer got %d, want 200", rec.Code)
	}

	// Valid ?token= query param (for WebSocket) -> 200
	req = httptest.NewRequest(http.MethodGet, "/ws?token="+tok, nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid query token got %d, want 200", rec.Code)
	}
}
