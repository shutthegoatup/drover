package drover

import (
	"testing"
)

func TestAttemptLogChunks(t *testing.T) {
	l := attemptLog{unsent: []byte("héllo")}
	c := l.chunk(2)
	if c == nil || c.text != "h" || c.seq != 0 {
		t.Fatalf("first chunk %+v, want the whole runes that fit", c)
	}
	if again := l.chunk(2); again != c {
		t.Fatalf("unacknowledged chunk not resent: %+v", again)
	}
	l.acked(c)
	if c := l.chunk(1); c != nil {
		t.Fatalf("chunk %+v from a budget smaller than the next rune", c)
	}
	c = l.chunk(10)
	if c == nil || c.text != "éllo" || c.seq != 1 {
		t.Fatalf("second chunk %+v", c)
	}
	l.acked(c)
	if c := l.chunk(10); c != nil {
		t.Fatalf("chunk %+v with nothing left", c)
	}
}

func TestAttemptLogIsCapped(t *testing.T) {
	w := &Worker{cfg: WorkerConfig{MaxLog: 5}}
	a := &attempt{}
	for _, s := range []string{"abc", "defg", "more"} {
		if n, err := (logWriter{w, a}).Write([]byte(s)); n != len(s) || err != nil {
			t.Fatalf("Write(%q) = %d, %v", s, n, err)
		}
	}
	if got, want := string(a.log.unsent), "abcde[drover: log cut at WorkerConfig.MaxLog]\n"; got != want {
		t.Fatalf("kept %q, want %q", got, want)
	}
}

// Cleaned as it is written, a chunk taken from the log is never cut afterwards.
func TestAttemptLogIsCleanedAsWritten(t *testing.T) {
	w := &Worker{cfg: WorkerConfig{MaxLog: 1 << 20}}
	a := &attempt{}
	if _, err := (logWriter{w, a}).Write([]byte("a\x00\xff")); err != nil {
		t.Fatal(err)
	}
	if c := a.log.chunk(4); c == nil || c.text != "a�" {
		t.Fatalf("chunk %+v, want whole cleaned runes", c)
	}
}
