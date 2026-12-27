// Command drover-migrations writes drover's migrations as the files of another migration
// tool, for a host that runs its DDL with that tool instead of drovermigrate:
//
//	go run github.com/shutthegoatup/drover/cmd/drover-migrations@latest -format goose -out db/drover
//
// It needs no database. Run it again after upgrading drover: it replaces the drover files
// in the directory, those of any format, with the current ones, and leaves other files be.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/shutthegoatup/drover/drovermigrate"
)

func main() {
	format := flag.String("format", "", "the migration tool: "+formats())
	schema := flag.String("schema", "drover", "the schema drover's tables are in, as Config.Schema")
	out := flag.String("out", "", "the directory to write the files to, made if missing")
	flag.Parse()
	if *format == "" || *out == "" || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := write(*out, *schema, drovermigrate.Format(*format)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func write(dir, schema string, format drovermigrate.Format) error {
	files, err := drovermigrate.Files(schema, format)
	if err != nil {
		return err
	}
	// Migrations are source files, read by people and by the deploy, not secrets.
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // see above
		return err
	}
	// Files an earlier run wrote, in this format or another, would otherwise linger beside
	// the new ones.
	old, err := filepath.Glob(filepath.Join(dir, "[0-9]*_drover_*.sql"))
	if err != nil {
		return err
	}
	for _, f := range old {
		if err := os.Remove(f); err != nil {
			return err
		}
	}
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f.Name), f.Data, 0o644); err != nil { //nolint:gosec // see above
			return err
		}
	}
	return nil
}

func formats() string {
	var names []string
	for _, f := range drovermigrate.Formats() {
		names = append(names, string(f))
	}
	return strings.Join(names, ", ")
}
