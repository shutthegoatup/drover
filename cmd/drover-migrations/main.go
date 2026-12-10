// Command drover-migrations writes drover's migrations as the files of another migration
// tool, for a host that runs its DDL with that tool instead of Client.Migrate:
//
//	go run github.com/shutthegoatup/drover/cmd/drover-migrations@latest -format goose -out db/drover
//
// It needs no database. Run it again after upgrading drover: it rewrites every file, adding
// those for new versions.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/shutthegoatup/drover"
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
	if err := write(*out, *schema, drover.MigrationFormat(*format)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func write(dir, schema string, format drover.MigrationFormat) error {
	files, err := drover.MigrationFiles(schema, format)
	if err != nil {
		return err
	}
	// Migrations are source files, read by people and by the deploy, not secrets.
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // see above
		return err
	}
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f.Name), f.Data, 0o644); err != nil { //nolint:gosec // see above
			return err
		}
	}
	return nil
}

func formats() string {
	names := make([]string, len(drover.MigrationFormats))
	for i, f := range drover.MigrationFormats {
		names[i] = string(f)
	}
	return strings.Join(names, ", ")
}
