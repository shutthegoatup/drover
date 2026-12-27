package drovermigrate_test

import (
	"fmt"
	"log"

	"github.com/shutthegoatup/drover/drovermigrate"
)

// Print the schema's DDL, to apply with your own migration tooling instead of Migrate.
func ExampleMigrator_Migrations() {
	var m *drovermigrate.Migrator

	steps, err := m.Migrations()
	if err != nil {
		log.Fatal(err)
	}
	for _, step := range steps {
		fmt.Printf("-- drover migration %d\nBEGIN;\n%sCOMMIT;\n", step.Version, step.SQL)
	}
}

// Write drover's migrations for golang-migrate, into a directory of their own.
func ExampleFiles() {
	files, err := drovermigrate.Files("drover", drovermigrate.FormatGolangMigrate)
	if err != nil {
		log.Fatal(err)
	}
	for _, f := range files[:4] {
		fmt.Println(f.Name)
	}
	// Output:
	// 000001_drover_init.up.sql
	// 000001_drover_init.down.sql
	// 000002_drover_requires.up.sql
	// 000002_drover_requires.down.sql
}
