// Package schematest describes a drover schema so that schemas reached by different routes,
// such as a fresh install, an upgrade, or another migration tool, can be compared.
package schematest

import (
	"context"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
)

// Querier is what Catalog reads the catalog through, usually a *pgxpool.Pool.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

var queries = []string{
	// Every relation: tables, indexes, sequences, views and composite types, with their
	// storage options and comments.
	`SELECT format('relation %s kind=%s options=%s comment=%s', r.relname, r.relkind,
	     coalesce(array_to_string(r.reloptions, ','), '-'), coalesce(obj_description(r.oid, 'pg_class'), '-'))
	 FROM pg_class AS r JOIN pg_namespace AS n ON n.oid = r.relnamespace WHERE n.nspname = $1`,
	// Columns in order, counting only live ones: a dropped column leaves a gap in attnum.
	`SELECT format('column %s.%s #%s %s null=%s default=%s identity=%s generated=%s collation=%s comment=%s',
	     r.relname, a.attname, row_number() OVER (PARTITION BY r.oid ORDER BY a.attnum),
	     format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, coalesce(pg_get_expr(d.adbin, d.adrelid), '-'),
	     a.attidentity, a.attgenerated, coalesce(co.collname, '-'), coalesce(col_description(r.oid, a.attnum), '-'))
	 FROM pg_attribute AS a
	 JOIN pg_class AS r ON r.oid = a.attrelid
	 JOIN pg_namespace AS n ON n.oid = r.relnamespace
	 LEFT JOIN pg_attrdef AS d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
	 LEFT JOIN pg_collation AS co ON co.oid = a.attcollation AND a.attcollation <> 100
	 WHERE n.nspname = $1 AND a.attnum > 0 AND NOT a.attisdropped`,
	`SELECT format('index %s %s', i.indexname, i.indexdef) FROM pg_indexes AS i WHERE i.schemaname = $1`,
	// Constraints on tables and on domains.
	`SELECT format('constraint %s.%s %s', coalesce(r.relname, ty.typname), k.conname, pg_get_constraintdef(k.oid))
	 FROM pg_constraint AS k
	 JOIN pg_namespace AS n ON n.oid = k.connamespace
	 LEFT JOIN pg_class AS r ON r.oid = k.conrelid
	 LEFT JOIN pg_type AS ty ON ty.oid = k.contypid
	 WHERE n.nspname = $1`,
	// Enums with their labels in order, domains with their base type, composite types.
	`SELECT format('type %s kind=%s base=%s labels=%s', t.typname, t.typtype,
	     CASE WHEN t.typtype = 'd' THEN format_type(t.typbasetype, t.typtypmod) ELSE '-' END,
	     coalesce((SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder) FROM pg_enum AS e WHERE e.enumtypid = t.oid), '-'))
	 FROM pg_type AS t
	 JOIN pg_namespace AS n ON n.oid = t.typnamespace
	 LEFT JOIN pg_class AS r ON r.oid = t.typrelid
	 WHERE n.nspname = $1 AND t.typtype IN ('e', 'd', 'c') AND (t.typrelid = 0 OR r.relkind = 'c')`,
	`SELECT format('function %s', pg_get_functiondef(p.oid))
	 FROM pg_proc AS p JOIN pg_namespace AS n ON n.oid = p.pronamespace WHERE n.nspname = $1`,
	`SELECT format('trigger %s', pg_get_triggerdef(g.oid))
	 FROM pg_trigger AS g JOIN pg_class AS r ON r.oid = g.tgrelid JOIN pg_namespace AS n ON n.oid = r.relnamespace
	 WHERE n.nspname = $1 AND NOT g.tgisinternal`,
	`SELECT format('view %s %s', v.viewname, v.definition) FROM pg_views AS v WHERE v.schemaname = $1`,
	`SELECT format('policy %s.%s %s %s', p.tablename, p.policyname, p.cmd, coalesce(p.qual, '-'))
	 FROM pg_policies AS p WHERE p.schemaname = $1`,
}

// Catalog describes every object in schema, and the versions drover recorded there, in a
// form that does not depend on the schema's name or the order the objects were made in.
func Catalog(ctx context.Context, db Querier, schema string) (string, error) {
	all := append(slices.Clip(queries),
		"SELECT format('version %s requires=%s', version, requires) FROM "+pgx.Identifier{schema}.Sanitize()+".migration")
	var lines []string
	for i, q := range all {
		var args []any
		if i < len(queries) {
			args = []any{schema}
		}
		rows, err := db.Query(ctx, q, args...)
		if err != nil {
			return "", err
		}
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return "", err
		}
		for _, line := range got {
			lines = append(lines, strings.ReplaceAll(line, schema, "SCHEMA"))
		}
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n"), nil
}

// Diff lists the lines only want has, marked -, and those only got has, marked +.
func Diff(want, got string) string {
	wantSet := map[string]bool{}
	for _, l := range strings.Split(want, "\n") {
		wantSet[l] = true
	}
	gotSet := map[string]bool{}
	for _, l := range strings.Split(got, "\n") {
		gotSet[l] = true
	}
	var diff []string
	for l := range wantSet {
		if !gotSet[l] {
			diff = append(diff, "- "+l)
		}
	}
	for l := range gotSet {
		if !wantSet[l] {
			diff = append(diff, "+ "+l)
		}
	}
	slices.Sort(diff)
	return strings.Join(diff, "\n")
}
