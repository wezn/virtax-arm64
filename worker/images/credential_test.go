package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

// asked is what a server of the test's own was asked: each request's path
// and the Authorization it carried.
type asked struct {
	sync.Mutex
	lines []string
}

func (a *asked) saw(r *http.Request) {
	a.Lock()
	defer a.Unlock()
	a.lines = append(a.lines, r.URL.Path+" "+r.Header.Get("Authorization"))
}

func (a *asked) credentialed() bool {
	a.Lock()
	defer a.Unlock()
	for _, line := range a.lines {
		if strings.Contains(line, "Basic ") || strings.Contains(line, "Bearer ") {
			return true
		}
	}
	return false
}

// fetchedWith fetches from `registry` with a credential, under the
// operator's reach and a cluster's, with registry_token_hosts as not given
// and as "any": each fails, kept from the credential.
func fetchedWith(t *testing.T, registry *httptest.Server) {
	t.Helper()
	reference, err := name.ParseReference(strings.TrimPrefix(registry.URL, "http://")+"/app:1", name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	at := strings.TrimPrefix(registry.URL, "http://")
	for _, reachText := range []string{
		`{"anywhere":true}`,
		`{"anywhere":true,"token_hosts":"any"}`,
		fmt.Sprintf(`{"registries":[%q],"public":["127.0.0.1"]}`, at),
		fmt.Sprintf(`{"registries":[%q],"public":["127.0.0.1"],"token_hosts":"any"}`, at),
	} {
		r, err := reachOf(reachText)
		if err != nil {
			t.Fatal(err)
		}
		_, err = fetch(context.Background(), reference, "the-user", "the-password", r, "amd64", false)
		if err == nil {
			t.Fatalf("under %s the fetch was done", reachText)
		}
		var kept *withheld
		if !errors.As(err, &kept) {
			t.Errorf("under %s it failed otherwise: %v", reachText, err)
		}
	}
}

func TestACredentialIsNeverSentToATokenEndpointOnAnotherHostOverHTTP(t *testing.T) {
	var other asked
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		other.saw(r)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer elsewhere.Close()
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="registry"`, elsewhere.URL))
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer registry.Close()
	fetchedWith(t, registry)
	if other.credentialed() {
		t.Errorf("the other host was given the credential: %v", other.lines)
	}
}

func TestAChallengeFromAHostARedirectLedToIsAnsweredWithNoCredential(t *testing.T) {
	var other asked
	var elsewhere *httptest.Server
	elsewhere = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		other.saw(r)
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="registry"`, elsewhere.URL))
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer elsewhere.Close()
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+r.URL.Path, http.StatusFound)
	}))
	defer registry.Close()
	fetchedWith(t, registry)
	if other.credentialed() {
		t.Errorf("the host the redirect led to was given the credential: %v", other.lines)
	}
}

// The registry's own token endpoint, on its own host over the http it is
// asked over at the address given, is given the credential, and its token
// goes to the registry.
func TestTheRegistrysOwnTokenEndpointIsGivenTheCredential(t *testing.T) {
	var own asked
	var registry *httptest.Server
	registry = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		own.saw(r)
		switch {
		case r.URL.Path == "/token":
			_, _ = w.Write([]byte(`{"token":"the-token"}`))
		case r.Header.Get("Authorization") == "Bearer the-token":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="registry"`, registry.URL))
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer registry.Close()
	reference, _ := name.ParseReference(strings.TrimPrefix(registry.URL, "http://")+"/app:1", name.Insecure)
	r, _ := reachOf(`{"anywhere":true}`)
	_, err := fetch(context.Background(), reference, "the-user", "the-password", r, "amd64", false)
	var kept *withheld
	if errors.As(err, &kept) {
		t.Fatalf("its own endpoint was refused: %v", err)
	}
	joined := strings.Join(own.lines, "\n")
	if !strings.Contains(joined, "/token Basic dGhlLXVzZXI6dGhlLXBhc3N3b3Jk") || !strings.Contains(joined, "Bearer the-token") {
		t.Errorf("the token endpoint had the credential and the registry the token: %s", joined)
	}
}

func TestATokenEndpointIsOfTheRegistrysDomainByThePublicSuffixList(t *testing.T) {
	for _, each := range []struct {
		registry, realm string
		elsewhere       bool
	}{
		{"index.docker.io", "auth.docker.io", false},
		{"registry.gitlab.com", "gitlab.com", false},
		{"ghcr.io", "ghcr.io", false},
		{"registry.example.co.uk", "auth.example.co.uk", false},
		{"a.example.co.uk", "b.other.co.uk", true},
		{"registry.example.com", "auth.other.com", true},
		{"registry.redhat.io", "sso.redhat.com", true},
		{"tenant.github.io", "other.github.io", true},
		{"10.0.0.5:5000", "10.0.0.5:5001", false},
		{"10.0.0.5:5000", "10.0.0.6", true},
		{"localhost:5000", "localhost:5001", false},
	} {
		if got := realmElsewhere(each.registry, each.realm); got != each.elsewhere {
			t.Errorf("realmElsewhere(%q, %q) is %v", each.registry, each.realm, got)
		}
	}
}

// served is a registry and its token service as a fake transport answers
// them, by URL: what each was asked, and with what Authorization.
type served struct {
	sync.Mutex
	realm string
	lines []string
}

func (s *served) RoundTrip(request *http.Request) (*http.Response, error) {
	s.Lock()
	s.lines = append(s.lines, request.URL.Host+request.URL.Path+" "+request.Header.Get("Authorization"))
	s.Unlock()
	answer := func(status int, body string, header http.Header) *http.Response {
		if header == nil {
			header = http.Header{}
		}
		return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(body)), Request: request}
	}
	switch {
	case request.URL.Host == "registry.example.com" && request.Header.Get("Authorization") == "Bearer the-token":
		return answer(http.StatusNotFound, `{"errors":[{"code":"MANIFEST_UNKNOWN"}]}`, nil), nil
	case request.URL.Host == "registry.example.com":
		return answer(http.StatusUnauthorized, "", http.Header{"Www-Authenticate": {fmt.Sprintf(`Bearer realm=%q,service="registry"`, s.realm)}}), nil
	default:
		return answer(http.StatusOK, `{"token":"the-token"}`, nil), nil
	}
}

func (s *served) asked(host string) string {
	s.Lock()
	defer s.Unlock()
	var lines []string
	for _, line := range s.lines {
		if strings.HasPrefix(line, host+"/") {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}

func fetchedThrough(t *testing.T, realm string, anyDomain bool) (*served, error) {
	t.Helper()
	fake := &served{realm: realm}
	reference, err := name.ParseReference("registry.example.com/app:1")
	if err != nil {
		t.Fatal(err)
	}
	_, err = remote.Image(reference,
		remote.WithTransport(keptFor(fake, reference, true, anyDomain)),
		remote.WithAuth(authenticator("the-user", "the-password")))
	return fake, err
}

func TestATokenServiceOnAnotherDomainIsNotSentTheCredentialUnlessAnyIsTaken(t *testing.T) {
	fake, err := fetchedThrough(t, "https://auth.other.com/token", false)
	if !errors.Is(err, errTokenElsewhere) {
		t.Errorf("refused in its words: %v", err)
	}
	if asked := fake.asked("auth.other.com"); asked != "" {
		t.Errorf("the token service on another domain was asked: %s", asked)
	}
	if said := spoken("resolving the image", err); !strings.Contains(said, `registry_token_hosts = "any"`) {
		t.Errorf("a reason says the refusal and its mend: %s", said)
	}

	fake, err = fetchedThrough(t, "https://auth.example.com/token", false)
	var kept *withheld
	if errors.As(err, &kept) || !strings.Contains(fake.asked("auth.example.com"), "Basic dGhlLXVzZXI6dGhlLXBhc3N3b3Jk") {
		t.Errorf("one of the registry's own domain is given the credential: %v, %s", err, fake.asked("auth.example.com"))
	}

	fake, err = fetchedThrough(t, "https://auth.other.com/token", true)
	if errors.As(err, &kept) || !strings.Contains(fake.asked("auth.other.com"), "Basic dGhlLXVzZXI6dGhlLXBhc3N3b3Jk") {
		t.Errorf("with any, the other domain's token service is given the credential: %v, %s", err, fake.asked("auth.other.com"))
	}
	if !strings.Contains(fake.asked("registry.example.com"), "Bearer the-token") {
		t.Errorf("and its token goes to the registry: %s", fake.asked("registry.example.com"))
	}

	fake, err = fetchedThrough(t, "http://auth.other.com/token", true)
	if !errors.Is(err, errOverHTTP) || fake.asked("auth.other.com") != "" {
		t.Errorf("with any, http is still refused: %v, %s", err, fake.asked("auth.other.com"))
	}
}

// Over http a credential goes only to the registry itself, asked over http
// at the address it was given; the refusal says which it was kept from.
func TestOverHTTPTheRefusalSaysWhatTheCredentialWasKeptFrom(t *testing.T) {
	reference, err := name.ParseReference("registry.example.com/app:1")
	if err != nil {
		t.Fatal(err)
	}
	fake := &served{realm: "http://registry.example.com/token"}
	kept := keptFor(fake, reference, true, false).(*keeping)
	kept.realms["http://auth.example.com"] = true
	for url, refused := range map[string]*withheld{
		"http://registry.example.com/v2/app/manifests/1": errRegistryOverHTTP,
		"http://auth.example.com/token":                  errOverHTTP,
	} {
		request, _ := http.NewRequest(http.MethodGet, url, nil)
		request.Header.Set("Authorization", "Basic dGhlLXVzZXI6dGhlLXBhc3N3b3Jk")
		if _, err := kept.RoundTrip(request); err != refused {
			t.Errorf("%s: %v", url, err)
		}
	}
	if asked := fake.asked("registry.example.com") + fake.asked("auth.example.com"); asked != "" {
		t.Errorf("asked: %s", asked)
	}
}
