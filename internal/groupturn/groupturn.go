// Package groupturn is the order in which a fetch from a queue with MaxRunningPerGroup
// takes the queue's groups, shared by drover's claim and drovertest.Memory.
package groupturn

import "strings"

// Compare orders groups a and b as a fetch that begins after the group after takes them:
// those after it in byte order first, then from the first, "" being jobs without a group,
// around to it.
func Compare(after, a, b string) int {
	aWrapped, bWrapped := a <= after, b <= after
	switch {
	case aWrapped == bWrapped:
		return strings.Compare(a, b)
	case bWrapped:
		return -1
	default:
		return 1
	}
}

// Last returns the last of groups, by Compare, for the next fetch to begin after: "" if
// there are none.
func Last(after string, groups []string) string {
	var last string
	for i, g := range groups {
		if i == 0 || Compare(after, g, last) > 0 {
			last = g
		}
	}
	return last
}
