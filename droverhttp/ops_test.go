package droverhttp

import (
	"strings"
	"testing"
)

func TestEveryOperationHasAnOp(t *testing.T) {
	for pattern, rt := range specRoutes() {
		id := rt.route.Operation.OperationID
		if ops[strings.ToUpper(id[:1])+id[1:]] == "" {
			t.Errorf("%s (%s) has no Op for Authorize", pattern, id)
		}
	}
}
