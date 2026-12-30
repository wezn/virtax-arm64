package main

import (
	"bytes"
	"crypto/sha256"
	"io"
	"testing"
)

// A layer's read past the most its image may unpack to gives on only the
// bytes within it, with the error: nothing past the most goes on toward the
// disk.
func TestAReadPastTheMostGivesOnlyTheBytesWithinIt(t *testing.T) {
	found := &checks{most: 60}
	r := &checkedReader{
		from:  io.NopCloser(bytes.NewReader(make([]byte, 100))),
		hash:  sha256.New(),
		layer: &checkedLayer{checks: found},
	}
	n, err := r.Read(make([]byte, 100))
	if err == nil {
		t.Fatal("a read past the most is not refused")
	}
	if n != 60 {
		t.Fatalf("the read gives on %d bytes, past the most of 60", n)
	}
	if n, err := r.Read(make([]byte, 100)); n != 0 || err == nil {
		t.Fatalf("a read after the most gives %d bytes and %v", n, err)
	}
}
