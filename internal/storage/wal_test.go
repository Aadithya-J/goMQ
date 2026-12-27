package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func replayKeys(t *testing.T, path string) []string {
	t.Helper()
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	var keys []string
	if err := w.Replay(func(r Record) error { keys = append(keys, r.Key); return nil }); err != nil {
		t.Fatalf("replay: %v", err)
	}
	return keys
}

func writeKeys(t *testing.T, path string, keys ...string) {
	t.Helper()
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		if err := w.Write(Record{Type: RecordTypePublish, Key: k, Value: []byte("hello")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// A crash can leave the last record half written. Cut the file at every point
// inside that record and check the earlier records still load, and that new
// writes after recovery are readable.
func TestReplayDropsTornLastRecord(t *testing.T) {
	src := filepath.Join(t.TempDir(), "src.wal")
	writeKeys(t, src, "a", "b")
	full, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	recordSize := len(full) / 2

	for cut := recordSize + 1; cut < len(full); cut++ {
		path := filepath.Join(t.TempDir(), "q.wal")
		if err := os.WriteFile(path, full[:cut], 0644); err != nil {
			t.Fatal(err)
		}
		if got := replayKeys(t, path); len(got) != 1 || got[0] != "a" {
			t.Fatalf("cut at %d: got %v, want [a]", cut, got)
		}
		writeKeys(t, path, "c")
		if got := replayKeys(t, path); len(got) != 2 || got[1] != "c" {
			t.Fatalf("cut at %d: after new write got %v, want [a c]", cut, got)
		}
	}
}

func TestReplayReportsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.wal")
	writeKeys(t, path, "a", "b")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2-1] ^= 0xff
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Replay(func(Record) error { return nil }); err != ErrCRCMismatch {
		t.Fatalf("got %v, want ErrCRCMismatch", err)
	}
}

func BenchmarkAppend(b *testing.B) {
	w, err := OpenWAL(filepath.Join(b.TempDir(), "bench.wal"))
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	rec := Record{Type: RecordTypePublish, Key: "msg", Value: make([]byte, 256)}
	b.ReportAllocs()
	for b.Loop() {
		if err := w.Write(rec); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "appends/s")
}
