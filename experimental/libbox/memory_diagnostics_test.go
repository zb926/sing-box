package libbox

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestWriteMemoryDiagnostics(t *testing.T) {
	directory := t.TempDir()
	if err := WriteMemoryDiagnostics(directory); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(directory, "go-memory.json"))
	if err != nil {
		t.Fatal(err)
	}
	var summary map[string]uint64
	if err := json.Unmarshal(data, &summary); err != nil {
		t.Fatal(err)
	}
	if summary["heap_alloc"] == 0 || summary["goroutines"] == 0 {
		t.Fatalf("missing runtime statistics: %s", data)
	}
	file, err := os.Open(filepath.Join(directory, "heap.pprof"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	profile, err := io.ReadAll(reader)
	if err != nil || len(profile) == 0 {
		t.Fatalf("invalid heap profile: bytes=%d err=%v", len(profile), err)
	}
}

func TestWriteMemoryDiagnosticsInvalidDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := WriteMemoryDiagnostics(path); err == nil {
		t.Fatal("expected file-as-directory error")
	}
}
