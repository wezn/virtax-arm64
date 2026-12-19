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
	"net/http"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/boxd-sh/tar2ext4/ext4/tar2ext4"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

const (
	done     C.int = 0
	unusable C.int = 1
	refused  C.int = 2
)

var errRefused = errors.New("the sink refused a write")

type sink struct {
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
		return s.at, fmt.Errorf("seek whence %d", whence)
	}
	if offset < 0 {
		return s.at, fmt.Errorf("seek to %d", offset)
	}
	s.at = offset
	return s.at, nil
}

func (s *sink) Read([]byte) (int, error) {
	return 0, errors.New("the sink cannot be read")
}

func (s *sink) failed(err error, reason **C.char) C.int {
	if s.refused {
		*reason = C.CString(errRefused.Error())
		return refused
	}
	*reason = C.CString(err.Error())
	return unusable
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
					s.cancel(fmt.Errorf("nothing came from %s for %s", what, after))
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
		remote.WithTransport(r.transport()),
		remote.WithAuth(authenticator(username, password)),
	}
	img, err := remote.Image(reference, append(options, remote.WithPlatform(v1.Platform{OS: "linux", Architecture: architecture}))...)
	if err != nil {
		if offered := variants(reference, options); len(offered) > 0 {
			return nil, fmt.Errorf("%s has no variant for linux/%s; it has %s", reference, architecture, strings.Join(offered, ", "))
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
		return nil, fmt.Errorf("%s is for %s/%s, and the disk was asked for linux/%s", reference, file.OS, file.Architecture, architecture)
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
func virtax_images_resolve(image, username, password, reachText, architecture *C.char, stallMillis C.uint64_t, digest, reason **C.char) C.int {
	reference, err := name.ParseReference(C.GoString(image))
	if err != nil {
		*reason = C.CString(err.Error())
		return unusable
	}
	r, err := reachOf(C.GoString(reachText))
	if err != nil {
		*reason = C.CString(err.Error())
		return unusable
	}
	stalling := watchdog("the registry", stallMillis)
	defer stalling.stop()
	img, err := fetch(stalling.ctx, reference, C.GoString(username), C.GoString(password), r, C.GoString(architecture), false)
	if err != nil {
		*reason = C.CString(stalling.why(err).Error())
		return unusable
	}
	resolved, err := img.Digest()
	if err != nil {
		*reason = C.CString(err.Error())
		return unusable
	}
	*digest = C.CString(resolved.String())
	return done
}

//export virtax_images_from_image
func virtax_images_from_image(image, digest, username, password, reachText, architecture *C.char, stallMillis C.uint64_t, write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, saysJSON, reason **C.char) C.int {
	into := &sink{write: write, context: context}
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
	files, found, err := extracted(img)
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	defer files.Close()
	from := &watched{from: files, stalling: stalling}
	if err := fileSystem(from, into); err != nil {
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

//export virtax_images_files
func virtax_images_files(image, digest, username, password, reachText, architecture *C.char, stallMillis C.uint64_t, write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, saysJSON, reason **C.char) C.int {
	into := &sink{write: write, context: context}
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
	files, found, err := extracted(img)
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
func virtax_images_empty(write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, reason **C.char) C.int {
	into := &sink{write: write, context: context}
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
func virtax_images_from_url(url, reachText *C.char, stallMillis C.uint64_t, write C.virtax_images_write, context unsafe.Pointer, size *C.uint64_t, reason **C.char) C.int {
	into := &sink{write: write, context: context}
	r, err := urlReach(C.GoString(reachText))
	if err != nil {
		return into.failed(err, reason)
	}
	stalling := watchdog("the address", stallMillis)
	defer stalling.stop()
	request, err := http.NewRequestWithContext(stalling.ctx, http.MethodGet, C.GoString(url), nil)
	if err != nil {
		return into.failed(err, reason)
	}
	answer, err := (&http.Client{Transport: r.transport()}).Do(request)
	if err != nil {
		return into.failed(stalling.why(err), reason)
	}
	defer answer.Body.Close()
	if answer.StatusCode != http.StatusOK {
		return into.failed(fmt.Errorf("the server answered %s", answer.Status), reason)
	}
	body := &watched{from: answer.Body, stalling: stalling}
	if _, err := io.CopyBuffer(into, body, make([]byte, 1<<20)); err != nil {
		return into.failed(stalling.why(err), reason)
	}
	*size = C.uint64_t(into.end)
	return done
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
