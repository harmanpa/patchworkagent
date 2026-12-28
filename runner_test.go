package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// expand decodes an input as the agent receives it and writes it out.
func expand(t *testing.T, dir string, name string, input string) {
	t.Helper()
	var content interface{}
	if err := json.Unmarshal([]byte(input), &content); err != nil {
		t.Fatal(err)
	}
	if err := ExpandContextFile(dir, "", name, content); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("expected %s: %v", path, err)
	}
	return string(data)
}

func TestArtefactWithContentType(t *testing.T) {
	dir := t.TempDir()
	expand(t, dir, "file", `{"name":"a.txt","contentType":"text/plain","uri":"data:text/plain;base64,aGVsbG8="}`)
	if got := read(t, filepath.Join(dir, "file.txt")); got != "hello" {
		t.Fatalf("got %q", got)
	}
}

// A browser gives no type for a .las file, and patchwork sends that as null.
func TestArtefactWithNullContentTypeIsDownloaded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("LASF"))
	}))
	defer server.Close()
	dir := t.TempDir()
	expand(t, dir, "files_0", `{"name":"Survey – Kerbs.las","contentType":null,"uri":"`+server.URL+`/blob"}`)
	if got := read(t, filepath.Join(dir, "files_0.las")); got != "LASF" {
		t.Fatalf("got %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "files_0.json")); err == nil {
		t.Fatal("the artefact was also written as JSON")
	}
}

func TestArtefactWithNullContentTypeEmbedded(t *testing.T) {
	dir := t.TempDir()
	expand(t, dir, "file", `{"name":"a.laz","contentType":null,"uri":"data:application/octet-stream;base64,aGVsbG8="}`)
	if got := read(t, filepath.Join(dir, "file.laz")); got != "hello" {
		t.Fatalf("got %q", got)
	}
}

// Without a contentType field at all it is just an object with a name.
func TestObjectWithoutContentTypeFieldStaysJson(t *testing.T) {
	dir := t.TempDir()
	expand(t, dir, "link", `{"name":"docs","uri":"https://example.com"}`)
	read(t, filepath.Join(dir, "link.json"))
}

// An empty artefact (null name and uri) has nothing to write a file from.
func TestEmptyArtefactStaysJson(t *testing.T) {
	dir := t.TempDir()
	expand(t, dir, "file", `{"name":null,"contentType":null,"uri":null,"hashString":"e3b0"}`)
	read(t, filepath.Join(dir, "file.json"))
}
