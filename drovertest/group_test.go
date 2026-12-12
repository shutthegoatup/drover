package drovertest_test

import (
	"slices"
	"testing"
	"uuid"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/drovertest"
)

// TestMemoryMatchesClientGroups runs the same scenario on Postgres too.
func TestMemoryGroupLimit(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{MaxRunningPerGroup: 2})
	ids := make([]uuid.UUID, 7)
	for i := range ids {
		ids[i] = uuid.NewV7()
	}
	got := groupScenario(t, m, ids)
	want := []string{
		`took [0:"a" 2:"a" 3:"b"]`,
		`took [4:"" 5:"c" 6:"c"]`,
		`took []`,
		`took [1:"a"]`,
		`took []`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("fetches took\n%q\nwant\n%q", got, want)
	}
}

func TestMemoryGroupsTakeTurns(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{MaxRunningPerGroup: 10})
	for range 4 {
		send(t, m, "q", 0, drover.Group("b"))
		send(t, m, "q", 0, drover.Group("a"))
	}
	send(t, m, "q", 0, drover.Group("c"))
	send(t, m, "q", 0)
	var got []string
	for range 7 {
		got = append(got, claim(t, m, "q").Group)
	}
	if want := []string{"a", "b", "c", "", "a", "b", "a"}; !slices.Equal(got, want) {
		t.Fatalf("fetched from groups %q, want %q", got, want)
	}
}

func TestMemoryKeepsGroup(t *testing.T) {
	m := drovertest.NewMemory(drovertest.MemoryConfig{})
	first := send(t, m, "q", 1, drover.Group("old"), drover.Debounce("d"))
	if j := m.Job(first.ID); j.Group != "old" {
		t.Fatalf("group = %q", j.Group)
	}
	send(t, m, "q", 2, drover.Group("new"), drover.Debounce("d"))
	if j := m.Job(first.ID); j.Group != "new" {
		t.Fatalf("debounced job's group = %q, want the newest send's", j.Group)
	}
	if _, err := m.Send(t.Context(), "q", 1, drover.Group("")); err == nil {
		t.Fatal("an empty group was accepted")
	}
	// Without the limit, groups do not change what Fetch takes.
	for i := range 3 {
		send(t, m, "q", i, drover.Group("g"))
	}
	jobs, err := m.Fetch(t.Context(), "q", 10)
	if err != nil || len(jobs) != 4 {
		t.Fatalf("fetched %d jobs, %v; want all 4", len(jobs), err)
	}
}
