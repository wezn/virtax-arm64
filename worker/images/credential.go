package main

import (
	"io"
	"net"
	"net/http"
	neturl "net/url"
	"regexp"
	"strings"
	"sync"

	"github.com/google/go-containerregistry/pkg/name"
	"golang.org/x/net/publicsuffix"
)

// withheld is a fetch's credential kept from a host it is not for: nothing
// was sent there.
type withheld struct{ why string }

func (w *withheld) Error() string { return w.why }

var (
	errNotTheRegistrys    = &withheld{"the registry's credential is kept from a host that is neither the registry nor a token endpoint the registry's own answer named: nothing is sent"}
	errOverHTTP           = &withheld{"the registry's credential is kept from a token endpoint reached over http, which only the registry itself, at the address it was given, may be: nothing is sent"}
	errRegistryOverHTTP   = &withheld{"the registry's credential is kept from the registry reached over http, where it is asked over https: nothing is sent"}
	errChallengeElsewhere = &withheld{"a challenge came from another host than the registry, where a redirect led: the registry's credential is not sent"}
	errTokenElsewhere     = &withheld{`the registry's token service is on another domain than the registry: it is not sent the registry's credential (registry_token_hosts = "any" in the cluster's configuration allows it)`}
)

// keeping is the transport of a fetch that holds a credential: the
// credential goes to the registry alone, and to the token endpoints the
// registry's own challenges name, over https (over http only where the
// registry itself is, at the address it was given), in the registry's own
// registrable domain unless the cluster's configuration takes any host. A challenge from
// another host, where a redirect led, fails the fetch, and nothing is sent
// in answer to it. Whatever go-containerregistry does with the credential,
// every request it makes passes here.
type keeping struct {
	inner    http.RoundTripper
	registry string
	// insecure: the registry itself is asked over http.
	insecure bool
	mu       sync.Mutex
	// anyDomain: a token endpoint on another domain than the registry's is
	// taken (registry_token_hosts = "any").
	anyDomain bool
	// realms are the token endpoints the registry's own challenges named,
	// as scheme://host; elsewhere those of them on another domain, kept
	// from the credential.
	realms    map[string]bool
	elsewhere map[string]bool
}

// keptFor is `inner` for a fetch of `reference`: as it is when the fetch
// holds no credential (nothing of ours is sent, and a token exchange without
// one goes where the registry says), else keeping the credential to where it
// is for; `anyDomain` as [keeping]'s.
func keptFor(inner http.RoundTripper, reference name.Reference, credentialed, anyDomain bool) http.RoundTripper {
	if !credentialed {
		return inner
	}
	registry := reference.Context().Registry
	return &keeping{
		inner:     inner,
		registry:  hostOf(registry.Scheme(), registry.RegistryStr()),
		insecure:  registry.Scheme() == "http",
		anyDomain: anyDomain,
		realms:    map[string]bool{},
		elsewhere: map[string]bool{},
	}
}

// hostOf is `host` as it is compared: lower case, without the scheme's own
// port.
func hostOf(scheme, host string) string {
	host = strings.ToLower(host)
	switch {
	case scheme == "https" && strings.HasSuffix(host, ":443"):
		return strings.TrimSuffix(host, ":443")
	case scheme == "http" && strings.HasSuffix(host, ":80"):
		return strings.TrimSuffix(host, ":80")
	}
	return host
}

func (k *keeping) RoundTrip(request *http.Request) (*http.Response, error) {
	host := hostOf(request.URL.Scheme, request.URL.Host)
	own := host == k.registry
	k.mu.Lock()
	realm := k.realms[request.URL.Scheme+"://"+host]
	elsewhere := k.elsewhere[request.URL.Scheme+"://"+host]
	k.mu.Unlock()
	// A credential rides in the Authorization header, or in the body of a
	// token exchange's POST.
	carries := request.Header.Get("Authorization") != "" || request.Method == http.MethodPost
	if carries {
		if elsewhere && !own {
			return nil, errTokenElsewhere
		}
		if !own && !realm {
			return nil, errNotTheRegistrys
		}
		if request.URL.Scheme != "https" && !(own && k.insecure) {
			if own {
				return nil, errRegistryOverHTTP
			}
			return nil, errOverHTTP
		}
	}
	response, err := k.inner.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	challenges := response.Header.Values("WWW-Authenticate")
	if response.StatusCode != http.StatusUnauthorized || len(challenges) == 0 {
		return response, nil
	}
	if own {
		k.learn(challenges)
		return response, nil
	}
	if realm || elsewhere {
		return response, nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<16))
	_ = response.Body.Close()
	return nil, errChallengeElsewhere
}

// realmParameter is the realm a Bearer challenge names.
var realmParameter = regexp.MustCompile(`(?i)\brealm\s*=\s*"([^"]*)"`)

// learn keeps the token endpoints the registry's own Bearer challenges
// name. A Basic challenge's realm is a name, not an endpoint.
func (k *keeping) learn(challenges []string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, challenge := range challenges {
		if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(challenge)), "bearer") {
			continue
		}
		found := realmParameter.FindStringSubmatch(challenge)
		if found == nil {
			continue
		}
		endpoint, err := neturl.Parse(found[1])
		if err != nil || endpoint.Host == "" {
			continue
		}
		scheme := strings.ToLower(endpoint.Scheme)
		host := hostOf(scheme, endpoint.Host)
		if !k.anyDomain && realmElsewhere(k.registry, host) {
			k.elsewhere[scheme+"://"+host] = true
			continue
		}
		k.realms[scheme+"://"+host] = true
	}
}

// realmElsewhere is whether `realm` lies outside the registrable domain of
// `registry`, both hosts as hostOf gives them, by the public suffix list: an
// address, or a name the list gives no domain of (localhost), is a domain
// of its own; the port is not of the domain.
func realmElsewhere(registry, realm string) bool {
	return registrable(registry) != registrable(realm)
}

func registrable(host string) string {
	if bare, _, err := net.SplitHostPort(host); err == nil {
		host = bare
	}
	host = strings.Trim(host, "[]")
	if net.ParseIP(host) != nil {
		return host
	}
	domain, err := publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil {
		return host
	}
	return domain
}
