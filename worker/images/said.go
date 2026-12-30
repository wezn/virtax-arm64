package main

import (
	"archive/tar"
	"compress/flate"
	"compress/gzip"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	neturl "net/url"
	"os"
	"reflect"
	"strconv"
	"strings"
	"syscall"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

// ours is an error in this library's own words, which name no text a server
// or an image chose but by its role: said as it is, what it wraps said by
// what that is.
type ours struct{ err error }

func (o *ours) Error() string { return o.err.Error() }

func (o *ours) Unwrap() error { return errors.Unwrap(o.err) }

// oursf is fmt.Errorf, marked as this library's own words.
func oursf(format string, args ...any) error {
	return &ours{fmt.Errorf(format, args...)}
}

// spoken is err as a reason says it, `doing` what failed: each error of the
// chain said by what it is. A server's answer by its status and codes, a
// URL as shown, the network's, the context's, the system's and this
// library's own errors in their words, the image library's words it is
// known to say by their role; and any other error of the image library by
// what was being done and its kind, never its text.
func spoken(doing string, err error) string {
	return sayable(doing, err)
}

func sayable(doing string, err error) string {
	var answer *transport.Error
	var named *neturl.Error
	switch {
	case errors.As(err, &answer) && answer == err:
		return answerSaid(answer)
	case errors.As(err, &named) && named == err:
		said := named.Op + " " + strconv.Quote(shown(named.URL)) + ": "
		if named.Op == "parse" {
			return said + "it does not parse as a URL"
		}
		return said + sayable(doing, named.Err)
	}
	switch known := err.(type) {
	case *ours:
		return wrapping(doing, known.err, known.Unwrap())
	case *cutShort:
		return wrapping(doing, known, known.err)
	case *name.ErrBadName:
		// Its words repeat the name whole, which may hold a credential.
		return "the image's name does not parse as a reference"
	case *net.OpError:
		said := known.Op + " " + known.Net
		if known.Addr != nil {
			said += " " + known.Addr.String()
		}
		if known.Err == nil {
			return said
		}
		return said + ": " + sayable(doing, known.Err)
	case *stalled, *statusError, *notPublic, *withheld, syscall.Errno, *os.PathError, *os.SyscallError, flate.CorruptInputError, flate.InternalError:
		return err.Error()
	case net.Error:
		return err.Error()
	}
	for _, plain := range []error{errRefused, context.Canceled, context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF, gzip.ErrHeader, gzip.ErrChecksum, tar.ErrHeader, tar.ErrFieldTooLong, tar.ErrWriteTooLong, tar.ErrInsecurePath} {
		if err == plain {
			return err.Error()
		}
	}
	if said, ok := libraryWords(err); ok {
		return said
	}
	// Several errors in one, as a slice of them (the transport's ping): each
	// said by what it is.
	if value := reflect.ValueOf(err); value.Kind() == reflect.Slice {
		var each []string
		for at := range value.Len() {
			if one, ok := value.Index(at).Interface().(error); ok && one != nil {
				each = append(each, sayable(doing, one))
			}
		}
		if len(each) > 0 {
			return strings.Join(each, "; ")
		}
	}
	switch inner := err.(type) {
	case interface{ Unwrap() []error }:
		var each []string
		for _, one := range inner.Unwrap() {
			each = append(each, sayable(doing, one))
		}
		return strings.Join(each, "; ")
	case interface{ Unwrap() error }:
		// Its own words may hold what the server sent: what it wraps alone.
		if wrapped := inner.Unwrap(); wrapped != nil {
			return sayable(doing, wrapped)
		}
	}
	return fmt.Sprintf("%s failed in the image library, in words not said (%T)", doing, err)
}

// wrapping is `whole`, in our words, with what it wraps said by what it is.
func wrapping(doing string, whole, wrapped error) string {
	text := whole.Error()
	if wrapped == nil {
		return text
	}
	inner := wrapped.Error()
	if !strings.Contains(text, inner) {
		return text
	}
	return strings.Replace(text, inner, sayable(doing, wrapped), 1)
}

// libraryWords is what go-containerregistry (v0.20.2) says that repeats a
// value a server or an image chose, said by its role: whether it is one.
func libraryWords(err error) (string, bool) {
	text := err.Error()
	switch {
	case errors.Is(err, remote.ErrSchema1):
		return "the registry's manifest is of " + mediaSaid(quotedAfter(text, "unsupported MediaType: ")) + ", which is not taken", true
	case strings.HasPrefix(text, "manifest digest: "):
		return "the registry's digest is not the one asked", true
	case strings.HasPrefix(text, "unexpected media type for "):
		value, _, _ := strings.Cut(strings.TrimPrefix(text, "unexpected media type for ImageIndex(): "), ";")
		return "the registry's manifest is of " + mediaSaid(value) + ", where an index was asked", true
	case strings.HasPrefix(text, "challenge scheme "):
		return "the registry's challenge is of " + schemeSaid(quotedAfter(text, "challenge scheme ")) + ", not bearer", true
	case strings.HasPrefix(text, "malformed www-authenticate, missing realm"):
		return "the registry's challenge names no realm", true
	case strings.HasPrefix(text, "unsupported hash: "),
		strings.HasPrefix(text, "cannot parse hash: "),
		strings.HasPrefix(text, "found non-hex character in hash: "),
		strings.HasPrefix(text, "wrong number of hex digits for "):
		return "a digest that does not parse", true
	case strings.HasPrefix(text, "error verifying "):
		return "what the registry sent is not of the digest or size it was asked for", true
	}
	return "", false
}

func quotedAfter(text, prefix string) string {
	_, after, _ := strings.Cut(text, prefix)
	quoted, err := strconv.QuotedPrefix(after)
	if err != nil {
		return ""
	}
	value, err := strconv.Unquote(quoted)
	if err != nil {
		return ""
	}
	return value
}

// mediaTypes are the media types go-containerregistry knows: the only ones a
// reason names.
var mediaTypes = []types.MediaType{
	types.OCIContentDescriptor, types.OCIImageIndex, types.OCIManifestSchema1, types.OCIConfigJSON,
	types.OCILayer, types.OCILayerZStd, types.OCIRestrictedLayer, types.OCIUncompressedLayer,
	types.OCIUncompressedRestrictedLayer, types.DockerManifestSchema1, types.DockerManifestSchema1Signed,
	types.DockerManifestSchema2, types.DockerManifestList, types.DockerLayer, types.DockerConfigJSON,
	types.DockerPluginConfig, types.DockerForeignLayer, types.DockerUncompressedLayer,
}

func mediaSaid(value string) string {
	for _, known := range mediaTypes {
		if value == string(known) {
			return "the media type " + value
		}
	}
	return "a media type not said"
}

func schemeSaid(value string) string {
	for _, known := range []string{"Basic", "Bearer"} {
		if strings.EqualFold(value, known) {
			return "the scheme " + known
		}
	}
	return "a scheme not said"
}

// registryCodes are the codes of the distribution spec, as
// go-containerregistry names them: the only ones a reason says.
var registryCodes = []transport.ErrorCode{
	transport.BlobUnknownErrorCode, transport.BlobUploadInvalidErrorCode, transport.BlobUploadUnknownErrorCode,
	transport.DigestInvalidErrorCode, transport.ManifestBlobUnknownErrorCode, transport.ManifestInvalidErrorCode,
	transport.ManifestUnknownErrorCode, transport.ManifestUnverifiedErrorCode, transport.NameInvalidErrorCode,
	transport.NameUnknownErrorCode, transport.SizeInvalidErrorCode, transport.TagInvalidErrorCode,
	transport.UnauthorizedErrorCode, transport.DeniedErrorCode, transport.UnsupportedErrorCode,
	transport.TooManyRequestsErrorCode, transport.UnknownErrorCode, transport.UnavailableErrorCode,
}

// storageCodes are the codes of an S3 or GCS error that say why: the only
// ones a reason says.
var storageCodes = []string{
	"AccessDenied", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken", "InvalidAccessKeyId",
	"RequestTimeTooSkewed", "AuthorizationQueryParametersError", "NoSuchKey", "NoSuchBucket",
	"PermanentRedirect", "TemporaryRedirect", "InvalidRequest", "PreconditionFailed", "SlowDown",
	"InternalError", "ServiceUnavailable",
}

// notSaid stands for an error code of no known kind.
const notSaid = "an error code not said"

func registryCodeSaid(code transport.ErrorCode) string {
	for _, known := range registryCodes {
		if code == known {
			return string(code)
		}
	}
	return notSaid
}

func storageCodeSaid(code string) string {
	for _, known := range storageCodes {
		if code == known {
			return code
		}
	}
	return notSaid
}

// storageError is an XML error answer: a root <Error> and its <Code>.
type storageError struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
}

// xmlCode is the code of `body` when it is an XML error, its root <Error>
// and the code that element's own <Code> child holds.
func xmlCode(body string) (string, bool) {
	var parsed storageError
	if xml.Unmarshal([]byte(body), &parsed) != nil || parsed.Code == "" {
		return "", false
	}
	return parsed.Code, true
}

// platforms are the operating systems, architectures and variants Go and
// OCI name: the only ones a reason says.
var platforms = []string{
	"linux", "windows", "darwin", "freebsd", "netbsd", "openbsd", "solaris", "illumos", "aix", "plan9",
	"android", "ios", "js", "wasip1",
	"amd64", "arm64", "arm", "386", "ppc64le", "ppc64", "s390x", "riscv64", "mips", "mipsle", "mips64",
	"mips64le", "loong64", "wasm",
	"v5", "v6", "v7", "v8",
}

// platformSaid is an OS, architecture or variant an image or an index
// names, said only when it is one of those.
func platformSaid(value string) string {
	for _, known := range platforms {
		if value == known {
			return value
		}
	}
	return "a platform not said"
}
