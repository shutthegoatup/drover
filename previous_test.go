package drover

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// refusesNewerSchemas lists the releases whose Migrate refuses any schema newer than they
// know. From the release after them, a drover keeps running beside a newer one.
var refusesNewerSchemas = map[string]bool{"v0.1.0": true, "v0.2.0": true}

// TestPreviousRelease runs the last release beside this drover, in the order a rolling
// deploy does: the old drover migrates and sends, this one migrates, then the old one
// starts again and works jobs from both. internal/previous pins the release; CI moves it to
// the latest tag first.
func TestPreviousRelease(t *testing.T) {
	if os.Getenv("DROVER_TEST_PREVIOUS") == "" {
		t.Skip("set DROVER_TEST_PREVIOUS=1 to build and run the last release")
	}
	ctx := t.Context()
	bin := filepath.Join(t.TempDir(), "previous")
	build := exec.CommandContext(ctx, "go", "-C", "internal/previous", "build", "-o", bin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building the last release: %v\n%s", err, out)
	}
	run := func(args ...string) (string, int) {
		out, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
		if exit, ok := errors.AsType[*exec.ExitError](err); ok {
			return string(out), exit.ExitCode()
		}
		if err != nil {
			t.Fatal(err)
		}
		return string(out), 0
	}
	version, _ := run("version")
	version = strings.TrimSpace(version)
	t.Logf("previous release: %s", version)

	c, _ := newClient(t, Config{})
	if _, err := pool(t).Exec(ctx, "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	if out, code := run("before", c.Schema()); code != 0 {
		t.Fatalf("%s before: exit %d\n%s", version, code, out)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatalf("Migrate over %s's schema: %v", version, err)
	}
	send(t, c, "previous", "sent by this drover")

	out, code := run("after", c.Schema())
	switch {
	case code == 3 && refusesNewerSchemas[version]:
		t.Logf("%s refuses a newer schema, as it was released to", version)
		jobs, err := c.Fetch(ctx, "previous", 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs) != 4 {
			t.Fatalf("this drover fetched %d of the jobs, want 4", len(jobs))
		}
	case code != 0:
		t.Fatalf("%s after this drover migrated: exit %d\n%s", version, code, out)
	default:
		d, err := c.Depth(ctx, "previous")
		if err != nil {
			t.Fatal(err)
		}
		if d.Available != 0 || d.Running != 0 {
			t.Fatalf("after %s worked the queue: %+v, want it empty", version, d)
		}
	}
}
