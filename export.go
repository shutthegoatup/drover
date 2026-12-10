package drover

import (
	"fmt"
	"strings"
)

// MigrationFormat names a migration tool whose file layout MigrationFiles writes.
type MigrationFormat string

const (
	// MigrationFormatGoose is pressly/goose: one NNNNN_drover_name.sql file per step, with
	// -- +goose Up and Down sections, each sent as one statement.
	MigrationFormatGoose MigrationFormat = "goose"
	// MigrationFormatGolangMigrate is golang-migrate: NNNNNN_drover_name.up.sql and
	// .down.sql for each step. Atlas reads it too, with
	// atlas migrate import --from "file://dir?format=golang-migrate".
	MigrationFormatGolangMigrate MigrationFormat = "golang-migrate"
	// MigrationFormatTern is jackc/tern: one NNN_drover_name.sql file per step, its down
	// SQL below tern's "---- create above / drop below ----" line.
	MigrationFormatTern MigrationFormat = "tern"
)

// MigrationFormats lists the formats MigrationFiles writes.
func MigrationFormats() []MigrationFormat {
	return []MigrationFormat{MigrationFormatGoose, MigrationFormatGolangMigrate, MigrationFormatTern}
}

// MigrationFile is one file of a migration tool's directory.
type MigrationFile struct {
	Name string
	Data []byte
}

// MigrationFiles lays out drover's migrations for schema, "drover" if empty, as the files of
// format, for a host that runs its DDL with its own migration tool.
//
// The files number drover's versions from 1, so give them a directory of their own and a
// version table of their own in another schema (goose's -table, golang-migrate's
// x-migrations-table, tern's version table) rather than mixing them with the host's.
//
// Each file records its version in drover's own table too, so an older drover knows what
// the schema requires, and Migrate finds the work done. The reverse does not hold: a step
// Migrate has applied cannot then be applied by the tool. So a host that runs the files
// should not call Migrate; it can call CheckSchema at start instead.
//
// Each step must run in a transaction of its own, as each of these tools does unless told
// otherwise: do not use goose's NO TRANSACTION, tern's disable-tx, or golang-migrate's
// x-multi-statement, which commits statement by statement.
func MigrationFiles(schema string, format MigrationFormat) ([]MigrationFile, error) {
	if schema == "" {
		schema = defaultSchema
	}
	if err := checkSchema(schema); err != nil {
		return nil, err
	}
	steps, err := migrationSteps(schema, newSchemaSQL(schema))
	if err != nil {
		return nil, err
	}
	var out []MigrationFile
	for _, m := range steps {
		up, down := strings.TrimSpace(m.SQL)+"\n", strings.TrimSpace(m.Down)+"\n"
		switch format {
		case MigrationFormatGoose:
			out = append(out, MigrationFile{
				Name: fmt.Sprintf("%05d_drover_%s.sql", m.Version, m.Name),
				Data: []byte("-- +goose Up\n-- +goose StatementBegin\n" + up + "-- +goose StatementEnd\n\n" +
					"-- +goose Down\n-- +goose StatementBegin\n" + down + "-- +goose StatementEnd\n"),
			})
		case MigrationFormatGolangMigrate:
			out = append(out,
				MigrationFile{Name: fmt.Sprintf("%06d_drover_%s.up.sql", m.Version, m.Name), Data: []byte(up)},
				MigrationFile{Name: fmt.Sprintf("%06d_drover_%s.down.sql", m.Version, m.Name), Data: []byte(down)},
			)
		case MigrationFormatTern:
			out = append(out, MigrationFile{
				Name: fmt.Sprintf("%03d_drover_%s.sql", m.Version, m.Name),
				Data: []byte(up + "\n---- create above / drop below ----\n\n" + down),
			})
		default:
			return nil, fmt.Errorf("drover: unknown migration format %q; the formats are %s", format, formatList())
		}
	}
	return out, nil
}

func formatList() string {
	var names []string
	for _, f := range MigrationFormats() {
		names = append(names, string(f))
	}
	return strings.Join(names, ", ")
}
