package auth

import (
	"net/http"
	"testing"
)

func TestHashKeyStable(t *testing.T) {
	a := HashKey("demo-api-key")
	b := HashKey("demo-api-key")
	if a != b {
		t.Fatal("hash should be stable")
	}
	if a == HashKey("other") {
		t.Fatal("different keys should not collide")
	}
}

func TestExtractAPIKey(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "abc")
	if ExtractAPIKey(req) != "abc" {
		t.Fatal("expected X-API-Key")
	}

	req, _ = http.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer xyz")
	if ExtractAPIKey(req) != "xyz" {
		t.Fatal("expected bearer token")
	}
}
