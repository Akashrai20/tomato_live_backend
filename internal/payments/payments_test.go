package payments

import (
	"testing"
	"time"
)

func TestVerifySignature(t *testing.T) {
	secret := "whsec_aiopen_r2_test"
	now := time.Unix(1700000100, 0).UTC()
	raw := []byte(`{"id":"evt-1","type":"payment.succeeded","data":{"order_id":"ord_1","amount":250}}`)
	sig := ComputeSignature(secret, now.Unix(), raw)

	if err := VerifySignature(sig, []byte(secret), raw, now, 300*time.Second); err != nil {
		t.Fatalf("expected valid signature, got %v", err)
	}

	// Reordered JSON with original signature MUST fail.
	reordered := []byte(`{"type":"payment.succeeded","id":"evt-1","data":{"amount":250,"order_id":"ord_1"}}`)
	if err := VerifySignature(sig, []byte(secret), reordered, now, 300*time.Second); err == nil {
		t.Fatal("expected reordered JSON payload to fail raw signature verification")
	}

	// Expired timestamp (>300s skew) MUST fail.
	if err := VerifySignature(sig, []byte(secret), raw, now.Add(301*time.Second), 300*time.Second); err == nil {
		t.Fatal("expected expired timestamp to fail")
	}

	// Wrong secret MUST fail.
	if err := VerifySignature(sig, []byte("wrong_secret"), raw, now, 300*time.Second); err == nil {
		t.Fatal("expected wrong secret to fail")
	}

	// Malformed headers MUST fail.
	for _, hdr := range []string{
		"",
		"t=1700000100",
		"v1=abcd",
		"t=+1700000100,v1=" + "0",
		"t=1700000100,t=1700000100,v1=" + "0",
		"t=1700000100,v1=not-hex",
	} {
		if err := VerifySignature(hdr, []byte(secret), raw, now, 300*time.Second); err == nil {
			t.Fatalf("expected malformed header %q to fail", hdr)
		}
	}
}
