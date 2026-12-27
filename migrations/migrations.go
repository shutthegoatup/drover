// Package migrations embeds drover's schema: the SQL files drovermigrate applies.
package migrations

import "embed"

// Files holds each step as NNN_name.up.sql and NNN_name.down.sql, with a marker where the
// schema's name goes. drovermigrate.Migrator.Migrations gives them written for a schema.
//
// It is for drovermigrate: these files do not run as they are.
//
//go:embed *.sql
var Files embed.FS
