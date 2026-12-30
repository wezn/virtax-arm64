package main

import (
	"errors"
	"net/netip"
	"testing"
)

// Local-use NAT64 (64:ff9b:1::/48) and Teredo (2001::/32) are never reached,
// a known registry's address included: whatever IPv4 address they carry is
// read in no fixed place.
func TestLocalUseNat64AndTeredoAreNeverReached(t *testing.T) {
	r, err := reachOf(`{"registries": ["registry.example:443"]}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{
		"64:ff9b:1::a9fe:a9fe", "64:ff9b:1:a9:fe00:a9fe::", "2001:0:4136:e378:8000:63bf:3fff:fdd2", "2001::1",
	} {
		addr := netip.MustParseAddr(text)
		var refused *notPublic
		if err := r.allowed(addr, true); !errors.As(err, &refused) {
			t.Errorf("%s is reached for a known registry: %v", text, err)
		}
	}
	if err := r.allowed(netip.MustParseAddr("8.8.8.8"), true); err != nil {
		t.Errorf("a public address of a known registry is refused: %v", err)
	}
}
