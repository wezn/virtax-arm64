package main

import (
	neturl "net/url"
	"testing"
)

// Each refusal to send a registry's credential is said in its own words,
// through the error a fetch gives: they name the rule and the mend, and no
// host or credential.
func TestARefusedCredentialIsSaidInItsOwnWords(t *testing.T) {
	for _, refused := range []*withheld{errNotTheRegistrys, errOverHTTP, errRegistryOverHTTP, errChallengeElsewhere, errTokenElsewhere} {
		wrapped := &neturl.Error{Op: "Get", URL: "https://registry.example/v2/", Err: refused}
		if said := spoken("resolving the image", wrapped); said != `Get "https://registry.example/v2/": `+refused.Error() {
			t.Errorf("said %q", said)
		}
	}
}
