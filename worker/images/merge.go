package main

import (
	"archive/tar"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"
)

// The image specification's whiteouts (its layer.md): an entry named
// `.wh.<name>` removes <name>, and all under it, from the layers below its
// own; one named `.wh..wh..opq` in a directory makes the directory opaque,
// hiding everything the layers below have in it, while what its own layer
// has in it stays, before the marker or after it.
const (
	whiteout = ".wh."
	opaque   = ".wh..wh..opq"
)

// merged is the files of `img`'s layers as one tar, merged as the image
// specification has them. It is mutate.Extract of go-containerregistry
// v0.20.2 in all but two things: an opaque directory, which that does not
// know, and a whiteout that names no sibling, which that applies to its own
// directory or the one above: the same layers read in the same order, from the topmost down, each
// entry taken from the first layer that names it, names cleaned, headers
// kept as their layer has them (owner, mode, times, links) and written as
// PAX, a file that replaces a directory hiding what was below in it, and the
// tar ended before a failure to read a layer is told on the stream.
func merged(img v1.Image, scratch string) io.ReadCloser {
	r, w := io.Pipe()
	go func() {
		w.CloseWithError(merge(img, w, scratch))
	}()
	return r
}

func merge(img v1.Image, w io.Writer, scratch string) error {
	out := tar.NewWriter(w)
	defer out.Close()
	layers, err := img.Layers()
	if err != nil {
		return fmt.Errorf("retrieving image layers: %w", err)
	}
	// Each name taken, and whether it hides what the layers below have of it
	// and under it (a whiteout, or anything but a directory); the
	// directories made opaque by a layer above the one being read.
	taken := map[string]bool{}
	opaqued := map[string]bool{}
	for i := len(layers) - 1; i >= 0; i-- {
		from, err := layers[i].Uncompressed()
		if err != nil {
			return fmt.Errorf("reading layer contents: %w", err)
		}
		defer from.Close()
		// What this layer makes opaque hides only the layers below it: kept
		// aside until the whole layer is read.
		opaquedHere := map[string]bool{}
		hidden := &hiddenFiles{byName: map[string]*hiddenFile{}, scratch: scratch}
		// The names this layer took: a second entry of one is no other
		// name's content.
		takenHere := map[string]bool{}
		defer hidden.forget()
		files := tar.NewReader(from)
		for {
			header, err := files.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return fmt.Errorf("reading tar: %w", err)
			}
			header.Name = rooted(header.Name)
			if header.Typeflag == tar.TypeLink {
				header.Linkname = rooted(header.Linkname)
			}
			header.Format = tar.FormatPAX
			base := filepath.Base(header.Name)
			dir := filepath.Dir(header.Name)
			if base == opaque {
				opaquedHere[dir] = true
				continue
			}
			removed := strings.HasPrefix(base, whiteout)
			if removed {
				base = base[len(whiteout):]
				// A whiteout names a sibling in its directory. One whose rest
				// names none ("", "." or "..") would remove its own directory
				// or the one above it, which no tool writes and the
				// specification does not have: it is passed over, neither
				// applied nor written to the disk. Not refused: the image
				// stays usable, and nothing of it is lost but a name that
				// could never be a file.
				if base == "" || base == "." || base == ".." {
					continue
				}
			}
			name := filepath.Join(dir, base)
			if header.Typeflag == tar.TypeDir {
				name = header.Name
			}
			_, above := taken[name]
			if above || under(taken, name) || within(opaqued, name) {
				// A file hidden by a layer above may still be this layer's
				// content of another name of it, a hard link that stays:
				// kept until the layer is read. Not one this layer gave
				// twice: the name keeps its first entry, and a link to it
				// is a link to that.
				if !removed && isFile(header) && !takenHere[name] {
					if err := hidden.keep(header, files); err != nil {
						return err
					}
				}
				continue
			}
			taken[name] = removed || header.Typeflag != tar.TypeDir
			takenHere[name] = true
			if removed {
				continue
			}
			if header.Typeflag == tar.TypeLink {
				if kept := hidden.of(header.Linkname); kept != nil {
					// The first name of the file that stays takes its
					// content; every later one is a link to it.
					if kept.writtenAs != "" {
						header.Linkname = kept.writtenAs
					} else {
						if err := kept.write(out, header.Name); err != nil {
							return err
						}
						kept.writtenAs = header.Name
						continue
					}
				}
			}
			if err := out.WriteHeader(header); err != nil {
				return err
			}
			if header.Size > 0 {
				if _, err := io.CopyN(out, files, header.Size); err != nil {
					return err
				}
			}
		}
		hidden.forget()
		for dir := range opaquedHere {
			opaqued[dir] = true
		}
	}
	return nil
}

// under says whether a directory above `name` was taken as hiding what is
// under it: removed, or replaced by something not a directory.
func under(taken map[string]bool, name string) bool {
	for name != "" {
		dir := filepath.Dir(name)
		if dir == name {
			return false
		}
		if taken[dir] {
			return true
		}
		name = dir
	}
	return false
}

// within says whether `name` lies in a directory a layer above made opaque.
func within(opaqued map[string]bool, name string) bool {
	for name != "" {
		dir := filepath.Dir(name)
		if dir == name {
			return false
		}
		if opaqued[dir] {
			return true
		}
		name = dir
	}
	return false
}

// rooted is a layer's name for an entry as a name from the disk's root,
// without the root: "/var/x", "./var/x" and "var/x" are the same name, and a
// name that climbs with ".." stops at the root ("../../etc/x" is "etc/x").
// The root itself is ".".
func rooted(name string) string {
	cleaned := filepath.Clean("/" + name)
	if cleaned == "/" {
		return "."
	}
	return cleaned[1:]
}

func isFile(header *tar.Header) bool {
	return header.Typeflag == tar.TypeReg || header.Typeflag == tar.TypeRegA
}

// A file of the layer being read whose name a layer above took: kept until
// the layer ends, in case a hard link of the layer names it under a name
// that stays. Its bytes are in memory while small, else in a file of its own
// in the scratch directory the worker gives, on its disk: removed from it at
// once (nothing is left there, whatever becomes of the conversion), and
// closed when the layer is read.
type hiddenFile struct {
	header    tar.Header
	small     []byte
	big       *os.File
	writtenAs string
}

// What is kept in memory of one layer's hidden files, at most: past it, a
// file's bytes go to a temporary file. A variable for the tests alone.
var hiddenInMemory int64 = 16 << 20

type hiddenFiles struct {
	byName   map[string]*hiddenFile
	inMemory int64
	scratch  string
}

func (h *hiddenFiles) keep(header *tar.Header, from io.Reader) error {
	// The first entry of a name is the one kept, as the first is the one a
	// merge writes.
	if h.byName[header.Name] != nil {
		return nil
	}
	kept := &hiddenFile{header: *header}
	switch {
	case header.Size <= hiddenInMemory-h.inMemory:
		var b bytes.Buffer
		if _, err := io.CopyN(&b, from, header.Size); err != nil {
			return err
		}
		kept.small = b.Bytes()
		h.inMemory += header.Size
	default:
		if h.scratch == "" {
			return oursf("a file a layer above hides is too big to keep in memory, and no scratch directory is given")
		}
		big, err := os.CreateTemp(h.scratch, "virtax-hidden-*")
		if err != nil {
			return fmt.Errorf("keeping a file a layer above hides: %w", err)
		}
		_ = os.Remove(big.Name())
		if _, err := io.CopyN(big, from, header.Size); err != nil {
			big.Close()
			return err
		}
		kept.big = big
	}
	h.byName[header.Name] = kept
	return nil
}

func (h *hiddenFiles) of(name string) *hiddenFile {
	return h.byName[name]
}

func (h *hiddenFiles) forget() {
	for _, kept := range h.byName {
		if kept.big != nil {
			kept.big.Close()
		}
	}
	h.byName = map[string]*hiddenFile{}
	h.inMemory = 0
}

// write writes the hidden file under `name`, with its own header but that
// name.
func (f *hiddenFile) write(out *tar.Writer, name string) error {
	header := f.header
	header.Name = name
	if err := out.WriteHeader(&header); err != nil {
		return err
	}
	if f.big == nil {
		_, err := out.Write(f.small)
		return err
	}
	if _, err := f.big.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err := io.CopyN(out, f.big, f.header.Size)
	return err
}
