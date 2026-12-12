package groupturn

import (
	"slices"
	"testing"
)

func TestOrder(t *testing.T) {
	groups := []string{"", "a", "b", "c"}
	for _, tt := range []struct {
		after string
		want  []string
	}{
		{"", []string{"a", "b", "c", ""}},
		{"a", []string{"b", "c", "", "a"}},
		{"bb", []string{"c", "", "a", "b"}},
		{"c", []string{"", "a", "b", "c"}},
	} {
		got := slices.SortedFunc(slices.Values(groups), func(a, b string) int { return Compare(tt.after, a, b) })
		if !slices.Equal(got, tt.want) {
			t.Errorf("after %q: %q, want %q", tt.after, got, tt.want)
		}
		if last := Last(tt.after, groups); last != tt.want[len(tt.want)-1] {
			t.Errorf("after %q: Last = %q, want %q", tt.after, last, tt.want[len(tt.want)-1])
		}
	}
	if last := Last("x", nil); last != "" {
		t.Errorf("Last of none = %q", last)
	}
}
