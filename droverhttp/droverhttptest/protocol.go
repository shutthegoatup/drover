// Package droverhttptest tests servers of the lease protocol that droverhttp specifies.
package droverhttptest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"uuid"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"

	"github.com/shutthegoatup/drover/droverhttp"
)

// Protocol is a server of drover's HTTP lease protocol under test.
type Protocol struct {
	// Handler serves the protocol at its root.
	Handler http.Handler
	// Queue is a queue that exists and is empty when the suite starts.
	Queue string
	// MissingQueue is a queue that does not exist.
	MissingQueue string
	// Add sends a ready job with the payload to the queue and returns its id.
	Add func(t *testing.T, queue string, data any) uuid.UUID
	// Sends reports that the server accepts sendJobs, whose subtests run only then.
	Sends bool
}

// TestProtocol checks that p behaves as droverhttp.Spec describes, and that every response
// matches the spec's schema. Its subtests share p's queue, so they run in sequence.
func TestProtocol(t *testing.T, p Protocol) {
	t.Helper()
	spec, err := openapi3.NewLoader().LoadFromData(droverhttp.Spec())
	if err != nil {
		t.Fatal(err)
	}
	c := &protocolClient{h: p.Handler, spec: spec}
	queue := "/queues/" + url.PathEscape(p.Queue)
	missing := "/queues/" + url.PathEscape(p.MissingQueue)

	t.Run("fetch from an empty queue", func(t *testing.T) {
		resp := c.call(t, "fetchJobs", "POST", queue+"/fetch", `{"limit":10}`)
		resp.status(t, 200)
		if jobs := resp.array(t, "jobs"); len(jobs) != 0 {
			t.Fatalf("fetched %d jobs from an empty queue", len(jobs))
		}
	})

	t.Run("fetch, extend, complete", func(t *testing.T) {
		id := p.Add(t, p.Queue, map[string]any{"n": 1})
		resp := c.call(t, "fetchJobs", "POST", queue+"/fetch", `{"limit":10}`)
		resp.status(t, 200)
		jobs := resp.array(t, "jobs")
		if len(jobs) != 1 {
			t.Fatalf("fetched %d jobs, want 1", len(jobs))
		}
		job := object(t, jobs[0])
		if lease, _ := job["lease_ms"].(float64); job["id"] != id.String() || job["attempt"] != 1.0 || lease <= 0 {
			t.Fatalf("fetched %v", job)
		}
		if data, _ := json.Marshal(job["data"]); string(data) != `{"n":1}` {
			t.Errorf("data = %s", data)
		}

		lease := fmt.Sprintf(`{"queue":%q,"id":%q,"attempt":1,"progress":{"pct":50}}`, p.Queue, id)
		stale := fmt.Sprintf(`{"queue":%q,"id":%q,"attempt":2}`, p.Queue, id)
		resp = c.call(t, "extendLeases", "POST", "/leases/extend", `{"leases":[`+lease+`,`+stale+`]}`)
		resp.status(t, 200)
		ext := resp.array(t, "leases")
		if len(ext) != 2 || object(t, ext[0])["held"] != true || object(t, ext[1])["held"] != false {
			t.Fatalf("extend answered %v, want the first held and the stale one not", ext)
		}

		path := queue + "/jobs/" + id.String()
		c.call(t, "completeJob", "POST", path+"/complete", `{"attempt":2}`).problem(t, 409, "lease_lost")
		c.call(t, "completeJob", "POST", path+"/complete", `{"attempt":1,"output":{"ok":true}}`).status(t, 204)
		c.call(t, "completeJob", "POST", path+"/complete", `{"attempt":1,"output":{"ok":true}}`).status(t, 204)
		c.call(t, "failJob", "POST", path+"/fail", `{"attempt":1}`).problem(t, 409, "lease_lost")
	})

	settles := []struct{ op, action, body string }{
		{"failJob", "fail", `{"attempt":1,"error":{"message":"boom"},"retry_after_ms":3600000}`},
		{"releaseJob", "release", `{"attempt":1,"delay_ms":3600000}`},
		{"cancelJob", "cancel", `{"attempt":1,"reason":{"message":"no"}}`},
	}
	for _, s := range settles {
		t.Run(s.action, func(t *testing.T) {
			id := p.Add(t, p.Queue, 1)
			resp := c.call(t, "fetchJobs", "POST", queue+"/fetch", `{"limit":1}`)
			resp.status(t, 200)
			if jobs := resp.array(t, "jobs"); len(jobs) != 1 || object(t, jobs[0])["id"] != id.String() {
				t.Fatalf("fetched %v, want only job %s", jobs, id)
			}
			path := queue + "/jobs/" + id.String() + "/" + s.action
			c.call(t, s.op, "POST", path, s.body).status(t, 204)
			c.call(t, s.op, "POST", path, s.body).status(t, 204)
		})
	}

	t.Run("depth", func(t *testing.T) {
		p.Add(t, p.Queue, 1)
		resp := c.call(t, "queueDepth", "GET", queue+"/depth", "")
		resp.status(t, 200)
		if n, _ := resp.body["available"].(float64); n < 1 {
			t.Fatalf("depth = %v, want a ready job", resp.body)
		}
	})

	t.Run("missing queue", func(t *testing.T) {
		c.call(t, "fetchJobs", "POST", missing+"/fetch", `{"limit":1}`).problem(t, 404, "queue_not_found")
		c.call(t, "queueDepth", "GET", missing+"/depth", "").problem(t, 404, "queue_not_found")
	})

	t.Run("bad requests", func(t *testing.T) {
		job := queue + "/jobs/" + uuid.NewV7().String()
		for _, r := range []struct{ op, path, body string }{
			{"fetchJobs", queue + "/fetch", `{"limit":0}`},
			{"fetchJobs", queue + "/fetch", `{`},
			{"fetchJobs", queue + "/fetch", `{"limit":1} {"limit":1}`},
			{"fetchJobs", queue + "/fetch", ``},
			{"completeJob", queue + "/jobs/not-a-uuid/complete", `{"attempt":1}`},
			{"completeJob", job + "/complete", `{"attempt":0}`},
			{"failJob", job + "/fail", `{"attempt":1,"error":`},
			{"extendLeases", "/leases/extend", `{"leases":[{"queue":"q","id":"` + uuid.NewV7().String() + `","attempt":0}]}`},
		} {
			c.call(t, r.op, "POST", r.path, r.body).problem(t, 400, "bad_request")
		}
	})

	sendOne := func(id uuid.UUID, fields string) string {
		return fmt.Sprintf(`{"jobs":[{"queue":%q,"id":%q%s}]}`, p.Queue, id, fields)
	}
	if !p.Sends {
		return
	}

	t.Run("send, and send again", func(t *testing.T) {
		id := uuid.NewV7()
		body := sendOne(id, `,"data":{"n":2},"priority":5`)
		for i, dup := range []bool{false, true} {
			resp := c.call(t, "sendJobs", "POST", "/jobs", body)
			resp.status(t, 200)
			sent := resp.array(t, "jobs")
			if len(sent) != 1 || object(t, sent[0])["id"] != id.String() || object(t, sent[0])["duplicate"] != dup {
				t.Fatalf("send %d answered %v, want job %s with duplicate %v", i+1, sent, id, dup)
			}
		}
	})

	t.Run("send that fails", func(t *testing.T) {
		x, y := uuid.NewV7(), uuid.NewV7()
		missing := fmt.Sprintf(`{"jobs":[{"queue":%q,"id":%q}]}`, p.MissingQueue, x)
		c.call(t, "sendJobs", "POST", "/jobs", missing).problem(t, 404, "queue_not_found")
		c.call(t, "sendJobs", "POST", "/jobs", sendOne(x, fmt.Sprintf(`,"depends_on":[%q]`, y))).problem(t, 404, "job_not_found")
		cycle := fmt.Sprintf(`{"jobs":[{"queue":%[1]q,"id":%[2]q,"depends_on":[%[3]q]},{"queue":%[1]q,"id":%[3]q,"depends_on":[%[2]q]}]}`, p.Queue, x, y)
		for _, body := range []string{
			`{"jobs":[]}`,
			fmt.Sprintf(`{"jobs":[{"queue":%q}]}`, p.Queue),
			sendOne(uuid.UUID{}, ""),
			sendOne(x, `,"run_at":"2030-01-01T00:00:00Z","delay_ms":1000`),
			sendOne(x, `,"unique":{"key":"k","scope":"queued"},"debounce":"k"`),
			sendOne(x, `,"unique":{"key":"k","scope":"period"}`),
			sendOne(x, `,"max_attempts":0`),
			sendOne(x, `,"tags":[""]`),
			sendOne(x, `,"tags":["a","a"]`),
			sendOne(x, `,"group":""`),
			sendOne(x, fmt.Sprintf(`,"group":%q`, strings.Repeat("g", 129))),
			cycle,
		} {
			c.call(t, "sendJobs", "POST", "/jobs", body).problem(t, 400, "bad_request")
		}
	})

	t.Run("send with tags, fetched with them", func(t *testing.T) {
		id := uuid.NewV7()
		c.call(t, "sendJobs", "POST", "/jobs", sendOne(id, `,"tags":["b","a"]`)).status(t, 200)
		// Earlier subtests leave ready jobs behind.
		resp := c.call(t, "fetchJobs", "POST", queue+"/fetch", `{"limit":100}`)
		resp.status(t, 200)
		for _, j := range resp.array(t, "jobs") {
			if job := object(t, j); job["id"] == id.String() {
				if tags, _ := json.Marshal(job["tags"]); string(tags) != `["b","a"]` {
					t.Errorf("tags = %s, want those sent", tags)
				}
				return
			}
		}
		t.Fatalf("job %s was not fetched", id)
	})

	t.Run("send with a group, fetched with it", func(t *testing.T) {
		grouped, plain := uuid.NewV7(), uuid.NewV7()
		c.call(t, "sendJobs", "POST", "/jobs", sendOne(grouped, `,"group":"tenant-1"`)).status(t, 200)
		c.call(t, "sendJobs", "POST", "/jobs", sendOne(plain, "")).status(t, 200)
		resp := c.call(t, "fetchJobs", "POST", queue+"/fetch", `{"limit":100}`)
		resp.status(t, 200)
		seen := 0
		for _, j := range resp.array(t, "jobs") {
			job := object(t, j)
			switch job["id"] {
			case grouped.String():
				seen++
				if job["group"] != "tenant-1" {
					t.Errorf("group = %v, want the one sent", job["group"])
				}
			case plain.String():
				seen++
				if g, ok := job["group"]; ok {
					t.Errorf("a job sent without a group has group %v", g)
				}
			}
		}
		if seen != 2 {
			t.Fatalf("fetched %d of the 2 jobs sent", seen)
		}
	})
}

type protocolClient struct {
	h    http.Handler
	spec *openapi3.T
}

type protocolResponse struct {
	code int
	raw  string
	body map[string]any
}

func (c *protocolClient) call(t *testing.T, op, method, path, body string) protocolResponse {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, r)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	c.h.ServeHTTP(rec, req)
	resp := protocolResponse{code: rec.Code, raw: rec.Body.String()}
	if err := c.checkResponse(op, req, rec); err != nil {
		t.Errorf("%s %s: response does not match the spec: %v\n%s", method, path, err, resp.raw)
	}
	if rec.Body.Len() > 0 {
		dec := json.NewDecoder(bytes.NewReader(rec.Body.Bytes()))
		if err := dec.Decode(&resp.body); err != nil {
			t.Errorf("%s %s: body is not a JSON object: %v", method, path, err)
		}
	}
	return resp
}

func (r protocolResponse) array(t *testing.T, field string) []any {
	t.Helper()
	a, ok := r.body[field].([]any)
	if !ok {
		t.Fatalf("%s is not an array: %s", field, r.raw)
	}
	return a
}

func object(t *testing.T, v any) map[string]any {
	t.Helper()
	o, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("%v is not an object", v)
	}
	return o
}

func (r protocolResponse) status(t *testing.T, want int) {
	t.Helper()
	if r.code != want {
		t.Fatalf("status %d, want %d: %s", r.code, want, r.raw)
	}
}

func (r protocolResponse) problem(t *testing.T, status int, code string) {
	t.Helper()
	r.status(t, status)
	if r.body["code"] != code {
		t.Fatalf("problem code %v, want %s: %s", r.body["code"], code, r.raw)
	}
}

// checkResponse checks a response against the operation in the spec.
func (c *protocolClient) checkResponse(opID string, req *http.Request, rec *httptest.ResponseRecorder) error {
	var route *routers.Route
	for path, item := range c.spec.Paths.Map() {
		for method, op := range item.Operations() {
			if op.OperationID == opID {
				route = &routers.Route{Spec: c.spec, Path: path, PathItem: item, Method: method, Operation: op}
			}
		}
	}
	if route == nil {
		return fmt.Errorf("operation %s is not in the spec", opID)
	}
	return openapi3filter.ValidateResponse(req.Context(), &openapi3filter.ResponseValidationInput{
		RequestValidationInput: &openapi3filter.RequestValidationInput{Request: req, Route: route},
		Status:                 rec.Code,
		Header:                 rec.Header(),
		Body:                   io.NopCloser(bytes.NewReader(rec.Body.Bytes())),
		Options: &openapi3filter.Options{
			IncludeResponseStatus: true,
			SchemaValidationOptions: []openapi3.SchemaValidationOption{
				openapi3.WithJSONSchema2020Cache(&openapi3.JSONSchema2020Cache{}),
			},
		},
	})
}
