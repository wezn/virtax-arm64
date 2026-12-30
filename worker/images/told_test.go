package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

func TestAReasonNeverHoldsAURLsUserQueryOrFragmentNorATokenServersAnswer(t *testing.T) {
	for _, reason := range []string{
		`layer 0 is not the tar it claims to be: Get "https://storage.example/blob/sha256:ab?X-Amz-Signature=sig-of-the-store&X-Amz-Credential=cred": dial tcp: i/o timeout`,
		`GET https://someone:pass-of-the-user@registry.example/v2/app/manifests/1#frag-secret: unexpected status code 500`,
		"no token in bearer response:\n{\"refresh_token\":\"refresh-of-the-server\"}",
	} {
		said := withoutSecrets(reason)
		for _, secret := range []string{"sig-of-the-store", "cred", "pass-of-the-user", "frag-secret", "refresh-of-the-server"} {
			if strings.Contains(said, secret) {
				t.Errorf("%q holds %q", said, secret)
			}
		}
	}
	if said := withoutSecrets(`Get "https://storage.example/blob/x?sig=1": refused`); !strings.Contains(said, "https://storage.example/blob/x") {
		t.Errorf("the URL is still named by its host and path: %q", said)
	}
	if said := withoutSecrets("layer 0 unpacks to sha256:ab"); said != "layer 0 unpacks to sha256:ab" {
		t.Errorf("a reason without a URL is as it was: %q", said)
	}
}

func TestAURLIsSaidWithoutItsSecretsHoweverItIsWrittenOrQuoted(t *testing.T) {
	for _, reason := range []string{
		`Get "https://h.example/p?a=\"SIGSECRET\"&b=c": dial tcp: refused`,
		"open the URL https://user:pa SECRETPASS@store.example/x: refused",
		"open https://h.example/p?a=b SECRETQUERY=c: refused",
		"fetching https%3A%2F%2Fstore.example%2Fx%3Fsig%3DSECRETENC",
		"Location: //store.example/x?sig=SECRETREL",
		`Get "https://h.example/p": failed to parse Location header "https://u:SECRETHEAD/ss@x.example/y?sig=1": parse "https://u:SECRETHEAD/ss@x.example/y?sig=1": invalid port ":SECRETHEAD" after host`,
	} {
		said := withoutSecrets(reason)
		if strings.Contains(said, "SECRET") {
			t.Errorf("%q holds a secret", said)
		}
	}
	if said := withoutSecrets(`Get "https://h.example/p?a=\"S\"": dial tcp: refused`); said != `Get "https://h.example/p": dial tcp: refused` {
		t.Errorf("a quoted URL is said by its host and path, the rest as it was: %q", said)
	}
}

func TestAURLThatDoesNotParseIsNotRepeated(t *testing.T) {
	_, err := http.NewRequest(http.MethodGet, "https://user:SECRETPA/SECRETSS@host.example/p", nil)
	if err == nil {
		t.Fatal("it parses")
	}
	for _, said := range []string{unnamed(err).Error(), withoutSecrets(spoken("fetching", unnamed(err)))} {
		if strings.Contains(said, "SECRET") {
			t.Errorf("%q repeats the password", said)
		}
	}
}

func TestAnErrorAnswerIsSaidByItsStatusAndCodesAloneNeverByTheServersText(t *testing.T) {
	answer := func(status int, body string) error {
		request, _ := http.NewRequest(http.MethodGet, "https://registry.example/v2/app/blobs/sha256:ab?X-Amz-Signature=SECRETURL", nil)
		return transport.CheckError(&http.Response{
			StatusCode: status,
			Request:    request,
			Body:       io.NopCloser(strings.NewReader(body)),
		}, http.StatusOK)
	}
	const at = "layer 0: GET https://registry.example/v2/app/blobs/sha256:ab: "
	for _, each := range []struct{ body, said string }{
		{"<Error><Code>SignatureDoesNotMatch</Code><Message>The request signature we calculated does not match</Message>" +
			"<SignatureProvided>SECRETSIG</SignatureProvided><StringToSign>AWS4-HMAC-SHA256\n20261227T000000Z</StringToSign>" +
			"<CanonicalRequest>GET\n/x\nX-Amz-Credential=SECRETCRED&amp;X-Amz-Signature=SECRETSIG</CanonicalRequest></Error>",
			"unexpected status code 403 Forbidden: SignatureDoesNotMatch"},
		{"<Error><Code>Access Denied SECRETXML</Code></Error>", "unexpected status code 403 Forbidden: " + notSaid},
		{"Authorization: AWS4-HMAC-SHA256 Credential=AKIASECRET/20261227/us-east-1/s3/aws4_request, Signature=SECRETSIG\n" +
			"X-Amz-Security-Token: SECRETTOKEN\nCookie: session=SECRETCOOKIE\n" +
			"bearer SECRETLOWER basic SECRETBASIC BEARER SECRETUPPER\n" +
			`{"token":"SECRETJSON","expires_in":300} "access_token":"SECRETACCESS","refresh_token":"SECRETREFRESH"` + "\n" +
			"access_token=SECRETFORM&expires_in=300 token=SECRETBARE", "unexpected status code 403 Forbidden"},
		{`{"errors":[{"code":"UNAUTHORIZED","message":"invalid credentials: bearer eyJSECRET","detail":"SECRETDETAIL"}]}`,
			"unexpected status code 403 Forbidden: UNAUTHORIZED"},
		{`{"errors":[{"code":"DENIED","message":"invalid token SECRETDENIED"},{"code":"bad code SECRETCODE","message":"x"}]}`,
			"unexpected status code 403 Forbidden: DENIED, " + notSaid},
	} {
		said := withoutSecrets(spoken("reading a layer", oursf("layer 0: %w", answer(http.StatusForbidden, each.body))))
		if strings.Contains(said, "SECRET") {
			t.Errorf("%q holds a secret", said)
		}
		if said != at+each.said {
			t.Errorf("an error answer is said by its status and codes alone: %q", said)
		}
		if said := spoken("reading a layer", &reworded{answer(http.StatusForbidden, each.body)}); said != at[len("layer 0: "):]+each.said {
			t.Errorf("an error answer wrapped in other words is said alone: %q", said)
		}
	}
}

func TestGosOwnWordsHoldNoCredentialNorFragmentNorAWrongHost(t *testing.T) {
	for _, reason := range []string{
		"redirect to [//store.example/x#token=SECRETFRAG]",
		"asked with bearer SECRETLOWER and BASIC SECRETUPPER",
	} {
		if said := withoutSecrets(reason); strings.Contains(said, "SECRET") {
			t.Errorf("%q holds a secret", said)
		}
	}
	for raw, said := range map[string]string{
		"https://host.example/x?email=a@b.example":  "the URL",
		"https://host.example/npm/@scope/x":         "the URL",
		"https://user:123/SECRET@host.example/p":    "the URL",
		"https://user:pa/SECRET@host.example/p":     "https://host.example/p",
		"https://user:SECRET@host.example:5000/v2/": "https://host.example:5000/v2/",
	} {
		if got := shown(raw); got != said {
			t.Errorf("shown(%q) is %q, not %q", raw, got, said)
		}
	}
}

// reworded wraps an error in words other than its own.
type reworded struct{ err error }

func (r *reworded) Error() string { return "it failed: " + strings.ToUpper(r.err.Error()) }

func (r *reworded) Unwrap() error { return r.err }

func TestACodeIsSaidOnlyWhenItIsOneOfTheKnownCodes(t *testing.T) {
	answer := func(body string) string {
		request, _ := http.NewRequest(http.MethodGet, "https://registry.example/v2/app/blobs/sha256:ab", nil)
		return withoutSecrets(spoken("reading a layer", transport.CheckError(&http.Response{
			StatusCode: http.StatusForbidden,
			Request:    request,
			Body:       io.NopCloser(strings.NewReader(body)),
		}, http.StatusOK)))
	}
	const at = "GET https://registry.example/v2/app/blobs/sha256:ab: unexpected status code 403 Forbidden"
	for body, said := range map[string]string{
		`{"errors":[{"code":"GHP0123456789SECRETTOKENABCDEF"}]}`:                                      at + ": " + notSaid,
		`{"errors":[{"code":"AKIAIOSFODNN7EXAMPLE"},{"code":"DENIED"}]}`:                              at + ": " + notSaid + ", DENIED",
		`{"errors":[{"code":"GHP_ABCDEF0123456789ABCDEF0123456789ABCD"}]}`:                            at + ": " + notSaid,
		`<Error><Code>AKIAIOSFODNN7EXAMPLEwJalrXUtnFEMIK7MDENGbPxRfiCY</Code></Error>`:                at + ": " + notSaid,
		`<html>see <Code>ASIAEXAMPLE0123456789</Code></html><Error><Code>AccessDenied</Code></Error>`: at,
		`<?xml version="1.0"?><Error><Code>AccessDenied</Code><Message>x</Message></Error>`:           at + ": AccessDenied",
		`<Error><Detail><Code>ASIAEXAMPLE0123456789</Code></Detail></Error>`:                          at,
	} {
		if got := answer(body); got != said {
			t.Errorf("%s is said %q, not %q", body, got, said)
		}
	}
}

func TestTheImageLibrarysWordsAreSaidByTheirRoleNeverByWhatTheServerSent(t *testing.T) {
	_, scheme := transport.Exchange(context.Background(), name.Registry{}, nil, http.DefaultTransport, nil, &transport.Challenge{Scheme: "SECRETSCHEME"})
	_, realm := transport.Exchange(context.Background(), name.Registry{}, nil, http.DefaultTransport, nil, &transport.Challenge{Scheme: "bearer", Parameters: map[string]string{"service": "SECRETPARAMETER"}})
	_, hash := v1.NewHash("sha256:SECRETHEX")
	_, unsupported := v1.NewHash("SECRETALG:00")
	_, unparsed := v1.NewHash("SECRET")
	for err, said := range map[error]string{
		scheme:      "resolving: the registry's challenge is of a scheme not said, not bearer",
		realm:       "resolving: the registry's challenge names no realm",
		hash:        "resolving: a digest that does not parse",
		unsupported: "resolving: a digest that does not parse",
		unparsed:    "resolving: a digest that does not parse",
		// As go-containerregistry words them (fetcher.go, descriptor.go).
		fmt.Errorf(`manifest digest: %q does not match requested digest: %q for %q`, "sha256:SECRET", "sha256:ab", "x"): "resolving: the registry's digest is not the one asked",
		fmt.Errorf("unsupported MediaType: %q, %w", "SECRET/type", remote.ErrSchema1):                                   "resolving: the registry's manifest is of a media type not said, which is not taken",
		fmt.Errorf("unsupported MediaType: %q, %w", types.DockerManifestSchema1, remote.ErrSchema1):                     "resolving: the registry's manifest is of the media type " + string(types.DockerManifestSchema1) + ", which is not taken",
		fmt.Errorf("unexpected media type for ImageIndex(): %s; call Image() instead", "SECRET"):                        "resolving: the registry's manifest is of a media type not said, where an index was asked",
		errors.New("anything else the library says, SECRET"):                                                            "resolving: resolving failed in the image library, in words not said (*errors.errorString)",
		&neturl.Error{Op: "Get", URL: "https://store.example/x?sig=SECRET", Err: errors.New("SECRET")}:                  `resolving: Get "https://store.example/x": resolving failed in the image library, in words not said (*errors.errorString)`,
	} {
		if got := withoutSecrets("resolving: " + spoken("resolving", err)); got != said {
			t.Errorf("%v is said %q, not %q", err, got, said)
		}
	}
	if got := spoken("reading", oursf("layer %d is not the tar it claims to be: %w", 3, io.ErrUnexpectedEOF)); got != "layer 3 is not the tar it claims to be: unexpected EOF" {
		t.Errorf("our own words and the system's stay: %q", got)
	}
}

func TestADiffIDAndAPlatformAreSaidOnlyInTheirShape(t *testing.T) {
	img, err := random.Image(64, 1)
	if err != nil {
		t.Fatal(err)
	}
	file, err := img.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	file.RootFS.DiffIDs = []v1.Hash{{Algorithm: "SECRETALG", Hex: "00"}}
	img, err = mutate.ConfigFile(img, file)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := extracted(img, 0, t.TempDir()); err == nil || strings.Contains(spoken("x", err), "SECRET") {
		t.Errorf("a diff id is said only by its layer: %v", err)
	}
	for value, said := range map[string]string{
		"amd64": "amd64", "linux": "linux", "v8": "v8", "ppc64le": "ppc64le",
		"0123456789abcdef0123456789abcdef": "a platform not said", "ghp_shorttoken": "a platform not said",
		"SECRET": "a platform not said", "a b": "a platform not said", "": "a platform not said",
	} {
		if got := platformSaid(value); got != said {
			t.Errorf("platformSaid(%q) is %q", value, got)
		}
	}
}

func TestAnImagesNameThatDoesNotParseIsNotRepeated(t *testing.T) {
	_, err := name.ParseReference("user:s3cretPassw0rd@registry.example/app:1")
	if err == nil {
		t.Fatal("it parses")
	}
	if said := withoutSecrets(spoken("resolving", err)); said != "the image's name does not parse as a reference" {
		t.Errorf("said %q", said)
	}
}

func TestANetworkErrorIsSaidByItsOperationAndAddressThenWhatItWrapsByRole(t *testing.T) {
	address := &net.TCPAddr{IP: net.IPv4(192, 0, 2, 7), Port: 443}
	for err, said := range map[error]string{
		&net.OpError{Op: "dial", Net: "tcp", Addr: address, Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}}: "dial tcp 192.0.2.7:443: connect: connection refused",
		&net.OpError{Op: "remote error", Net: "tcp", Addr: address, Err: errors.New("tls: SECRET the server said")}:               "remote error tcp 192.0.2.7:443: dialing failed in the image library, in words not said (*errors.errorString)",
		&net.OpError{Op: "read", Net: "tcp"}: "read tcp",
	} {
		if got := withoutSecrets(spoken("dialing", err)); got != said {
			t.Errorf("%v is said %q, not %q", err, got, said)
		}
	}
}
