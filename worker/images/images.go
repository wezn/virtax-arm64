package main

/*
#include <stdint.h>
#include <stdlib.h>

typedef int (*virtax_images_write)(void *context, uint64_t offset, const uint8_t *bytes, size_t length);

static int virtax_images_call(virtax_images_write write, void *context, uint64_t offset, const uint8_t *bytes, size_t length) {
	return write(context, offset, bytes, length);
}
*/
import "C"

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	neturl "net/url"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/boxd-sh/tar2ext4/ext4/tar2ext4"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
)

const (
	done     C.int = 0
	unusable C.int = 1
	refused  C.int = 2
	// busy: the registry or the server answered what may change (too many
	// requests, an error of its own, a timeout, a cut connection): asking
	// again later may get it.
	busy C.int = 3
)

var errRefused = errors.New("the sink refused a write")

type sink struct {
	// doing is what the sink is written for, as a reason says it.
	doing   string
	write   C.virtax_images_write
	context unsafe.Pointer
	at      int64
	end     int64
	refused bool
}

func (s *sink) Write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if s.refused || C.virtax_images_call(s.write, s.context, C.uint64_t(s.at), (*C.uint8_t)(unsafe.Pointer(&b[0])), C.size_t(len(b))) != 0 {
		s.refused = true
		return 0, errRefused
	}
	s.at += int64(len(b))
	s.end = max(s.end, s.at)
	return len(b), nil
}

func (s *sink) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += s.at
	case io.SeekEnd:
		offset += s.end
	default:
		return s.at, oursf("seek whence %d", whence)
	}
	if offset < 0 {
		return s.at, oursf("seek to %d", offset)
	}
	s.at = offset
	return s.at, nil
}

func (s *sink) Read([]byte) (int, error) {
	return 0, oursf("the sink cannot be read")
}

func (s *sink) failed(err error, reason **C.char) C.int {
	if s.refused {
		*reason = told(errRefused.Error())
		return refused
	}
	*reason = toldOf(s.doing, err)
	return answered(err)
}

// answered is how a failure is told: busy when what failed may go another
// way when asked again, unusable when it cannot get better.
func answered(err error) C.int {
	if passing(err) {
		return busy
	}
	return unusable
}

// stalled is the cause a watchdog gives when nothing came for too long.
type stalled struct{ what string }

func (s *stalled) Error() string { return s.what }

// passing says whether err may go another way when asked again: a
// registry's or a server's too many requests, request timeout or error of
// its own (a 5xx), a timeout, a stall, or a connection cut or refused. No
// such repository or tag, not allowed, and an image for another
// architecture cannot get better.
func passing(err error) bool {
	var registry *transport.Error
	if errors.As(err, &registry) {
		return passingStatus(registry.StatusCode) || (len(registry.Errors) > 0 && registry.Temporary())
	}
	var status *statusError
	if errors.As(err, &status) {
		return passingStatus(status.code)
	}
	var cut *cutShort
	if errors.As(err, &cut) {
		return true
	}
	var stall *stalled
	if errors.As(err, &stall) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	for _, errno := range []syscall.Errno{syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.ECONNABORTED, syscall.EPIPE, syscall.ETIMEDOUT, syscall.EHOSTUNREACH, syscall.ENETUNREACH} {
		if errors.Is(err, errno) {
			return true
		}
	}
	var network net.Error
	return errors.As(err, &network) && network.Timeout()
}

func passingStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusRequestTimeout || code >= 500
}

// statusError is a server's answer to a URL other than 200, said by its
// number and Go's words for it, never the server's reason phrase.
type statusError struct {
	code int
}

func (e *statusError) Error() string {
	return fmt.Sprintf("the server answered %d %s", e.code, http.StatusText(e.code))
}

type stalling struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	last   atomic.Int64
	over   chan struct{}
}

func watchdog(what string, stallMillis C.uint64_t) *stalling {
	ctx, cancel := context.WithCancelCause(context.Background())
	s := &stalling{ctx: ctx, cancel: cancel, over: make(chan struct{})}
	s.poke()
	after := time.Duration(stallMillis) * time.Millisecond
	go func() {
		tick := time.NewTicker(max(after/8, 10*time.Millisecond))
		defer tick.Stop()
		for {
			select {
			case <-s.over:
				return
			case <-tick.C:
				if time.Since(time.Unix(0, s.last.Load())) > after {
					s.cancel(&stalled{what: fmt.Sprintf("nothing came from %s for %s", what, after)})
					return
				}
			}
		}
	}()
	return s
}

func (s *stalling) poke() {
	s.last.Store(time.Now().UnixNano())
}

func (s *stalling) stop() {
	close(s.over)
	s.cancel(nil)
}

func (s *stalling) why(err error) error {
	if cause := context.Cause(s.ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return err
}

type watched struct {
	from     io.Reader
	err      error
	stalling *stalling
}

func (w *watched) Read(b []byte) (int, error) {
	n, err := w.from.Read(b)
	if n > 0 && w.stalling != nil {
		w.stalling.poke()
	}
	if err != nil && !errors.Is(err, io.EOF) && w.err == nil {
		w.err = err
	}
	return n, err
}

type says struct {
	Command    []string          `json:"command"`
	Args       []string          `json:"args"`
	Env        map[string]string `json:"env"`
	Workdir    string            `json:"workdir"`
	User       string            `json:"user"`
	StopSignal string            `json:"stop_signal"`
}

func fileSystem(from io.Reader, into *sink) error {
	return tar2ext4.ConvertTarToExt4(from, into, tar2ext4.MaximumDiskSize(-1))
}

func authenticator(username, password string) authn.Authenticator {
	if username != "" || password != "" {
		return &authn.Basic{Username: username, Password: password}
	}
	return authn.Anonymous
}

// fetch takes the variant of reference for linux on architecture, as OCI
// names it (amd64, arm64): of an index, the manifest for it. An image of one
// manifest is taken as it is: when checked, its config is held against
// architecture and one built for another is refused. Resolving does not
// check, so that it asks the registry nothing more than the manifest; the
// fetch for a disk or for files does.
func fetch(ctx context.Context, reference name.Reference, username, password string, r *reach, architecture string, checked bool) (v1.Image, error) {
	options := []remote.Option{
		remote.WithContext(ctx),
		remote.WithTransport(keptFor(r.transport(), reference, username != "" || password != "", r.anyTokenHost)),
		remote.WithAuth(authenticator(username, password)),
	}
	img, err := remote.Image(reference, append(options, remote.WithPlatform(v1.Platform{OS: "linux", Architecture: architecture}))...)
	if err != nil {
		// Said to lack the variant only when its index is read and lacks it:
		// any other failure is the registry's, in its own words.
		if offered := variants(reference, options); len(offered) > 0 && !offers(offered, architecture) {
			for at, variant := range offered {
				system, arch, _ := strings.Cut(variant, "/")
				offered[at] = platformSaid(system) + "/" + platformSaid(arch)
			}
			return nil, oursf("%s has no variant for linux/%s; it has %s", reference, architecture, strings.Join(offered, ", "))
		}
		return nil, err
	}
	if !checked {
		return img, nil
	}
	file, err := img.ConfigFile()
	if err != nil {
		return nil, err
	}
	if file.Architecture != "" && file.Architecture != architecture {
		return nil, oursf("%s is for %s/%s, and the disk was asked for linux/%s", reference, platformSaid(file.OS), platformSaid(file.Architecture), architecture)
	}
	return img, nil
}

// variants are the platforms an index offers, as os/architecture: none when
// reference is no index, or its index cannot be read.
func variants(reference name.Reference, options []remote.Option) []string {
	index, err := remote.Index(reference, options...)
	if err != nil {
		return nil
	}
	manifest, err := index.IndexManifest()
	if err != nil {
		return nil
	}
	var offered []string
	for _, child := range manifest.Manifests {
		if child.Platform != nil && child.Platform.OS != "unknown" {
			offered = append(offered, child.Platform.OS+"/"+child.Platform.Architecture)
		}
	}
	return offered
}

// offers says whether variants, as variants() gives them, has linux on
// architecture.
func offers(variants []string, architecture string) bool {
	for _, variant := range variants {
		if variant == "linux/"+architecture {
			return true
		}
	}
	return false
}

func pinned(image, digest string) (name.Reference, error) {
	reference, err := name.ParseReference(image)
	if err != nil {
		return nil, err
	}
	return name.NewDigest(reference.Context().Name() + "@" + digest)
}

func said(img v1.Image) ([]byte, error) {
	file, err := img.ConfigFile()
	if err != nil {
		return nil, err
	}
	config := file.Config
	env := make(map[string]string, len(config.Env))
	for _, pair := range config.Env {
		key, value, _ := strings.Cut(pair, "=")
		env[key] = value
	}
	return json.Marshal(says{
		Command:    append([]string{}, config.Entrypoint...),
		Args:       append([]string{}, config.Cmd...),
		Env:        env,
		Workdir:    config.WorkingDir,
		User:       config.User,
		StopSignal: config.StopSignal,
	})
}

//export virtax_images_resolve
func virtax_images_resolve(image, username, password, reachText, architecture *C.char, stallMillis C.uint64_t, digest, reason **C.char) (code C.int) {
	defer caught(func(why string) {
		*reason = told(why)
		code = unusable
	})
	reference, err := name.ParseReference(C.GoString(image))
	if err != nil {
		*reason = toldOf("resolving the image", err)
		return unusable
	}
	r, err := reachOf(C.GoString(reachText))
	if err != nil {
		*reason = toldOf("resolving the image", err)
		return unusable
	}
	stalling := watchdog("the registry", stallMillis)
	defer stalling.stop()
	img, err := fetch(stalling.ctx, reference, C.GoString(username), C.GoString(password), r, C.GoString(architecture), false)
	if err != nil {
		err = stalling.why(err)
		*reason = toldOf("resolving the image", err)
		return answered(err)
	}
	resolved, err := img.Digest()
	if err != nil {
		err = stalling.why(err)
		*reason = toldOf("resolving the image", err)
		return answered(err)
	}
	*digest = C.CString(resolved.String())
	return done
}

//export virtax_images_from_image
func virtax_images_from_image(image, digest, username, password, reachText, architecture, scratch *C.char, stallMillis, mostUnpacked C.uint64_t, write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, saysJSON, reason **C.char) (code C.int) {
	most := uint64(mostUnpacked)
	defer caught(func(why string) {
		*reason = told(why)
		code = unusable
	})
	into := &sink{doing: "making a disk of the image", write: write, context: context}
	reference, err := pinned(C.GoString(image), C.GoString(digest))
	if err != nil {
		return into.failed(err, reason)
	}
	r, err := reachOf(C.GoString(reachText))
	if err != nil {
		return into.failed(err, reason)
	}
	stalling := watchdog("the registry", stallMillis)
	defer stalling.stop()
	img, err := fetch(stalling.ctx, reference, C.GoString(username), C.GoString(password), r, C.GoString(architecture), true)
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	text, err := said(img)
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	files, found, err := extracted(img, int64(min(most, math.MaxInt64)), C.GoString(scratch))
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	defer files.Close()
	from := &watched{from: files, stalling: stalling}
	if err := fileSystem(from, into); err != nil {
		if from.err != nil && !into.refused {
			err = from.err
		}
		if past := found.beyond(); past != nil && !into.refused {
			err = past
		}
		return into.failed(stalling.why(err), reason)
	}
	if err := found.ended(from); err != nil {
		return into.failed(stalling.why(err), reason)
	}
	*size = C.uint64_t(into.end)
	*saysJSON = C.CString(string(text))
	return done
}

//export virtax_images_files
func virtax_images_files(image, digest, username, password, reachText, architecture, scratch *C.char, stallMillis C.uint64_t, write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, saysJSON, reason **C.char) (code C.int) {
	defer caught(func(why string) {
		*reason = told(why)
		code = unusable
	})
	into := &sink{doing: "unpacking the image's files", write: write, context: context}
	reference, err := pinned(C.GoString(image), C.GoString(digest))
	if err != nil {
		return into.failed(err, reason)
	}
	r, err := reachOf(C.GoString(reachText))
	if err != nil {
		return into.failed(err, reason)
	}
	stalling := watchdog("the registry", stallMillis)
	defer stalling.stop()
	img, err := fetch(stalling.ctx, reference, C.GoString(username), C.GoString(password), r, C.GoString(architecture), true)
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	text, err := said(img)
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	files, found, err := extracted(img, 0, C.GoString(scratch))
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	defer files.Close()
	from := &watched{from: files, stalling: stalling}
	if _, err := io.CopyBuffer(into, from, make([]byte, 1<<20)); err != nil {
		if from.err != nil && !into.refused {
			err = from.err
		}
		return into.failed(stalling.why(err), reason)
	}
	if err := found.ended(from); err != nil {
		return into.failed(stalling.why(err), reason)
	}
	*size = C.uint64_t(into.end)
	*saysJSON = C.CString(string(text))
	return done
}

//export virtax_images_empty
func virtax_images_empty(write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, reason **C.char) (code C.int) {
	defer caught(func(why string) {
		*reason = told(why)
		code = unusable
	})
	into := &sink{doing: "making an empty disk", write: write, context: context}
	var nothing bytes.Buffer
	if err := tar.NewWriter(&nothing).Close(); err != nil {
		return into.failed(err, reason)
	}
	if err := fileSystem(&nothing, into); err != nil {
		return into.failed(err, reason)
	}
	*size = C.uint64_t(into.end)
	return done
}

//export virtax_images_from_url
func virtax_images_from_url(url, reachText *C.char, stallMillis C.uint64_t, write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, reason **C.char) (code C.int) {
	defer caught(func(why string) {
		*reason = told(why)
		code = unusable
	})
	into := &sink{doing: "fetching the URL", write: write, context: context}
	r, err := urlReach(C.GoString(reachText))
	if err != nil {
		return into.failed(err, reason)
	}
	stalling := watchdog("the address", stallMillis)
	defer stalling.stop()
	request, err := http.NewRequestWithContext(stalling.ctx, http.MethodGet, C.GoString(url), nil)
	if err != nil {
		return into.failed(unnamed(err), reason)
	}
	answer, err := (&http.Client{Transport: r.transport()}).Do(request)
	if err != nil {
		return into.failed(unnamed(stalling.why(err)), reason)
	}
	defer answer.Body.Close()
	if answer.StatusCode != http.StatusOK {
		return into.failed(&statusError{code: answer.StatusCode}, reason)
	}
	body := &watched{from: answer.Body, stalling: stalling}
	if _, err := io.CopyBuffer(into, body, make([]byte, 1<<20)); err != nil {
		err = stalling.why(err)
		if errors.Is(err, io.ErrUnexpectedEOF) {
			err = &cutShort{err}
		}
		return into.failed(unnamed(err), reason)
	}
	*size = C.uint64_t(into.end)
	return done
}

// cutShort is a body that ended before its Content-Length: the connection
// was cut, which asking again may mend.
type cutShort struct{ err error }

func (c *cutShort) Error() string {
	return "the body ended before its length: " + c.err.Error()
}

func (c *cutShort) Unwrap() error { return c.err }

// unnamed is err with the URL it names, if any, said as shown says it: a
// URL's query may carry a signature, and a reason is kept on the record.
func unnamed(err error) error {
	var named *neturl.Error
	if errors.As(err, &named) {
		named.URL = shown(named.URL)
		if named.Op == "parse" {
			// Its own error repeats a piece of the URL.
			named.Err = errors.New("it does not parse as a URL")
		}
	}
	return err
}

// shown is raw without its user, query and fragment: its scheme, host and
// path alone.
//
// All up to the last '@' is left out before it is read, as a password may
// hold a '/', '?' or '#'; when that changes the host the whole URL reads
// to (an '@' in its path or query), or what is left does not read as a URL
// with a host, it is "the URL".
func shown(raw string) string {
	unnamed := raw
	if scheme, rest, ok := strings.Cut(raw, "://"); ok {
		if at := strings.LastIndexByte(rest, '@'); at >= 0 {
			unnamed = scheme + "://" + rest[at+1:]
		}
	}
	parsed, err := neturl.Parse(unnamed)
	if err != nil || parsed.Host == "" {
		return "the URL"
	}
	if whole, err := neturl.Parse(raw); err == nil && whole.Host != parsed.Host {
		return "the URL"
	}
	return (&neturl.URL{Scheme: parsed.Scheme, Host: parsed.Host, Path: parsed.Path}).String()
}

//export virtax_images_free
func virtax_images_free(text *C.char) {
	C.free(unsafe.Pointer(text))
}

//export virtax_images_go_version
func virtax_images_go_version(buffer *C.char, size C.size_t) C.size_t {
	written := copy(unsafe.Slice((*byte)(unsafe.Pointer(buffer)), int(size)), runtime.Version())
	return C.size_t(written)
}

func main() {}
