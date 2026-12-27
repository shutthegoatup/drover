package droverpg

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shutthegoatup/drover"
)

// rateLimitVersion is the schema version that brought rate limits.
const rateLimitVersion = 14

// refusesNewerSchemas lists the releases whose Migrate refuses any schema newer than they
// know, released before the schema recorded which drovers it requires.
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
	build := exec.CommandContext(ctx, "go", "-C", "../internal/previous", "build", "-o", bin, ".")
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

	// The last release reads the database's clock, so this drover must send by it too.
	c, _ := newClient(t, Config{Now: time.Now})
	if _, err := pool(t).Exec(ctx, "DROP SCHEMA "+c.Schema()+" CASCADE"); err != nil {
		t.Fatal(err)
	}
	if out, code := run("before", c.Schema()); code != 0 {
		t.Fatalf("%s before: exit %d\n%s", version, code, out)
	}
	if err := migrator(t, c).Migrate(ctx); err != nil {
		t.Fatalf("Migrate over %s's schema: %v", version, err)
	}
	parent := send(t, c, "previous", "sent by this drover").ID
	// The old drover claims and settles a job in a group, though it knows nothing of them.
	send(t, c, "previous", "grouped", drover.Group("g"))
	// A job waiting among those the old drover works, released an hour later than it is so
	// that it does not count as available when it is.
	child := send(t, c, "previous", "waits", drover.AfterFinished(parent), drover.After(time.Hour)).ID

	out, _ := run("known", c.Schema())
	known, err := strconv.Atoi(strings.TrimSpace(out))
	if err != nil {
		t.Fatalf("%s known: %q", version, out)
	}
	var requires int
	if err := pool(t).QueryRow(ctx, "SELECT coalesce(max(requires), 0) FROM "+c.Schema()+".migration").Scan(&requires); err != nil {
		t.Fatal(err)
	}
	// The old drover may refuse only a schema that a migration marked as requiring a newer
	// drover than it is, or if it predates that marking and the schema is newer at all.
	mayRefuse := requires > known || (refusesNewerSchemas[version] && knownVersions(t) > known)
	// A drover from before rate limits fetches past one, and its fetches are not counted.
	rated := !mayRefuse && known < rateLimitVersion
	if rated {
		declare(t, c, "previous", QueueConfig{RateLimit: 1, RatePeriod: time.Hour})
	}

	out, code := run("after", c.Schema())
	switch {
	case code == 3 && mayRefuse:
		t.Logf("%s, knowing %d versions, refuses a schema that requires %d, as it should", version, known, requires)
		jobs, err := c.Fetch(ctx, "previous", 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs) != 5 {
			t.Fatalf("this drover fetched %d of the jobs, want 5", len(jobs))
		}
	case code != 0:
		t.Fatalf("%s after this drover migrated: exit %d\n%s", version, code, out)
	case requires > known:
		t.Fatalf("%s, knowing %d versions, ran against a schema that requires %d", version, known, requires)
	default:
		d, err := c.Depth(ctx, "previous")
		if err != nil {
			t.Fatal(err)
		}
		if d.Available != 0 || d.Running != 0 {
			t.Fatalf("after %s worked the queue: %+v, want it empty", version, d)
		}
		// An old drover does not release the jobs waiting for one it settles; this one's
		// supervisor does.
		wantState(t, c, parent, drover.StateCompleted)
		if err := NewSupervisor(c, SupervisorConfig{}).RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
		wantState(t, c, child, drover.StateScheduled)
		if !rated {
			return
		}
		send(t, c, "previous", "rated")
		send(t, c, "previous", "rated")
		if jobs := fetch(t, c, "previous", 10); len(jobs) != 1 {
			t.Fatalf("this drover fetched %d jobs after %s's, want the rate's 1", len(jobs), version)
		}
	}
}
