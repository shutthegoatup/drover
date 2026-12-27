package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/shutthegoatup/drover/drovermigrate"
)

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func TestWriteReplacesEarlierFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "drover")
	if err := write(dir, "drover", drovermigrate.FormatTern); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README"), []byte("kept"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := write(dir, "drover", drovermigrate.FormatGoose); err != nil {
		t.Fatal(err)
	}
	files, err := drovermigrate.Files("drover", drovermigrate.FormatGoose)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"README"}
	for _, f := range files {
		want = append(want, f.Name)
		got, err := os.ReadFile(filepath.Join(dir, f.Name))
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(f.Data) {
			t.Errorf("%s differs from MigrationFiles", f.Name)
		}
	}
	slices.Sort(want)
	if got := names(t, dir); !slices.Equal(got, want) {
		t.Fatalf("directory holds %v, want %v", got, want)
	}
}

func TestWriteRefusesUnknownFormat(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "drover")
	if err := write(dir, "drover", "flyway"); err == nil {
		t.Fatal("wrote an unknown format")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("made the directory for an unknown format: %v", err)
	}
}
