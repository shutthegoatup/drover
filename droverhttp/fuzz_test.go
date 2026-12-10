package droverhttp_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/shutthegoatup/drover/droverhttp"
	"github.com/shutthegoatup/drover/drovertest"
)

// FuzzHandler checks that no request makes the handler panic or answer 5xx, and that every
// problem it answers is well formed.
func FuzzHandler(f *testing.F) {
	const job = "/queues/q/jobs/01890a5d-ac96-774b-bcce-b302099a8057"
	for _, seed := range [][3]string{
		{"POST", "/queues/q/fetch", `{"limit":1}`},
		{"POST", "/queues/q/fetch", `{"limit":-1}`},
		{"POST", "/queues/missing/fetch", `{"limit":1}`},
		{"POST", "/leases/extend", `{"leases":[{"queue":"q","id":"01890a5d-ac96-774b-bcce-b302099a8057","attempt":1}]}`},
		{"POST", job + "/complete", `{"attempt":1,"output":{"ok":true}}`},
		{"POST", job + "/fail", `{"attempt":1,"error":{"message":"boom"},"retry_after_ms":1000}`},
		{"POST", job + "/release", `{"attempt":1,"delay_ms":0}`},
		{"POST", job + "/cancel", `{"attempt":1}`},
		{"POST", "/queues/q/jobs/not-a-uuid/complete", `{"attempt":1}`},
		{"GET", "/queues/q/depth", ""},
		{"POST", "/jobs", `{"jobs":[{"queue":"q","id":"01890a5d-ac96-774b-bcce-b302099a8057","unique":{"key":"k","scope":"period"}}]}`},
		{"GET", "/queues/a%2Fb/depth", ""},
		{"DELETE", "/", "{"},
	} {
		f.Add(seed[0], seed[1], seed[2])
	}
	f.Fuzz(func(t *testing.T, method, path, body string) {
		req, err := http.NewRequest(method, "http://drover/"+strings.TrimPrefix(path, "/"), strings.NewReader(body))
		if err != nil {
			t.Skip()
		}
		req.Header.Set("Content-Type", "application/json")
		m := drovertest.NewMemory(drovertest.MemoryConfig{Queues: []string{"q", "a/b"}})
		m.Add("q", 1)
		h := droverhttp.NewHandler(m, droverhttp.HandlerConfig{Logger: discardLogger()})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		if rec.Code >= 500 {
			t.Fatalf("%s %q with body %q: status %d: %s", method, path, body, rec.Code, rec.Body)
		}
		if rec.Header().Get("Content-Type") != "application/problem+json" {
			return
		}
		var p struct {
			Status int    `json:"status"`
			Code   string `json:"code"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatalf("%s %q: problem is not JSON: %v: %s", method, path, err, rec.Body)
		}
		if p.Status != rec.Code || p.Code == "" {
			t.Fatalf("%s %q: status %d, problem %s", method, path, rec.Code, rec.Body)
		}
	})
}
