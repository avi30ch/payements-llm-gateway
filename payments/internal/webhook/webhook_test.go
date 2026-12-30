package webhook

import (
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	body := []byte(`{"type":"charge.succeeded"}`)
	header := SignatureHeader("whsec_test", body, time.Unix(1700000000, 0))
	if !Verify("whsec_test", header, body) {
		t.Fatal("expected signature to verify")
	}
	if Verify("wrong", header, body) {
		t.Fatal("wrong secret should fail")
	}
	if Verify("whsec_test", header, []byte(`{"type":"other"}`)) {
		t.Fatal("tampered body should fail")
	}
}
