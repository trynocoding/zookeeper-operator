package webhookcert

import "testing"

func TestNotAfterRejectsOverlappingPEMBoundary(t *testing.T) {
	if _, err := NotAfter([]byte("-----BEGIN CERTIFICATE-----END CERTIFICATE-----")); err == nil {
		t.Fatal("expected an error for overlapping PEM boundaries")
	}
}
