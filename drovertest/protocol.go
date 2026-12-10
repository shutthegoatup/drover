package drovertest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"uuid"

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
}

// TestProtocol checks that p behaves as droverhttp.Spec describes, and that every response
// matches the spec's schema. Its subtests share p's queue, so they run in sequence.
func TestProtocol(t *testing.T, p Protocol) {
	t.Helper()
	spec, err := loadSpec()
	if err != nil {
		t.Fatal(err)
	}
	c := &protocolClient{h: p.Handler, spec: spec}

	t.Run("fetch from an empty queue", func(t *testing.T) {
		resp := c.call(t, "fetchJobs", "POST", "/queues/"+p.Queue+"/fetch", `{"limit":10}`)
		resp.status(t, 200)
		if jobs := resp.body["jobs"].([]any); len(jobs) != 0 {
			t.Fatalf("fetched %d jobs from an empty queue", len(jobs))
		}
	})

	t.Run("fetch, extend, complete", func(t *testing.T) {
		id := p.Add(t, p.Queue, map[string]any{"n": 1})
		resp := c.call(t, "fetchJobs", "POST", "/queues/"+p.Queue+"/fetch", `{"limit":10}`)
		resp.status(t, 200)
		jobs := resp.body["jobs"].([]any)
		if len(jobs) != 1 {
			t.Fatalf("fetched %d jobs, want 1", len(jobs))
		}
		job := jobs[0].(map[string]any)
		if job["id"] != id.String() || job["attempt"] != 1.0 || job["lease_ms"].(float64) <= 0 {
			t.Fatalf("fetched %v", job)
		}
		if data, _ := json.Marshal(job["data"]); string(data) != `{"n":1}` {
			t.Errorf("data = %s", data)
		}

		lease := fmt.Sprintf(`{"queue":%q,"id":%q,"attempt":1,"progress":{"pct":50}}`, p.Queue, id)
		stale := fmt.Sprintf(`{"queue":%q,"id":%q,"attempt":2}`, p.Queue, id)
		resp = c.call(t, "extendLeases", "POST", "/leases/extend", `{"leases":[`+lease+`,`+stale+`]}`)
		resp.status(t, 200)
		ext := resp.body["leases"].([]any)
		if len(ext) != 2 || ext[0].(map[string]any)["held"] != true || ext[1].(map[string]any)["held"] != false {
			t.Fatalf("extend answered %v, want the first held and the stale one not", ext)
		}

		path := "/queues/" + p.Queue + "/jobs/" + id.String()
		c.call(t, "completeJob", "POST", path+"/complete", `{"attempt":2}`).problem(t, 409, "lease_lost")
		c.call(t, "completeJob", "POST", path+"/complete", `{"attempt":1,"output":{"ok":true}}`).status(t, 204)
		c.call(t, "completeJob", "POST", path+"/complete", `{"attempt":1,"output":{"ok":true}}`).status(t, 204)
		c.call(t, "failJob", "POST", path+"/fail", `{"attempt":1}`).problem(t, 409, "lease_lost")
	})

	settles := []struct{ op, action, body string }{
		{"failJob", "fail", `{"attempt":1,"error":{"message":"boom"},"retry_after_ms":1000}`},
		{"releaseJob", "release", `{"attempt":1,"delay_ms":1000}`},
		{"cancelJob", "cancel", `{"attempt":1,"reason":{"message":"no"}}`},
	}
	for _, s := range settles {
		t.Run(s.action, func(t *testing.T) {
			id := p.Add(t, p.Queue, 1)
			c.call(t, "fetchJobs", "POST", "/queues/"+p.Queue+"/fetch", `{"limit":1}`).status(t, 200)
			path := "/queues/" + p.Queue + "/jobs/" + id.String() + "/" + s.action
			c.call(t, s.op, "POST", path, s.body).status(t, 204)
			c.call(t, s.op, "POST", path, s.body).status(t, 204)
		})
	}

	t.Run("depth", func(t *testing.T) {
		p.Add(t, p.Queue, 1)
		resp := c.call(t, "queueDepth", "GET", "/queues/"+p.Queue+"/depth", "")
		resp.status(t, 200)
		if resp.body["available"].(float64) < 1 {
			t.Fatalf("depth = %v, want a ready job", resp.body)
		}
	})

	t.Run("missing queue", func(t *testing.T) {
		c.call(t, "fetchJobs", "POST", "/queues/"+p.MissingQueue+"/fetch", `{"limit":1}`).problem(t, 404, "queue_not_found")
		c.call(t, "queueDepth", "GET", "/queues/"+p.MissingQueue+"/depth", "").problem(t, 404, "queue_not_found")
	})

	t.Run("bad requests", func(t *testing.T) {
		job := "/queues/" + p.Queue + "/jobs/" + uuid.NewV7().String()
		for _, r := range []struct{ op, path, body string }{
			{"fetchJobs", "/queues/" + p.Queue + "/fetch", `{"limit":0}`},
			{"fetchJobs", "/queues/" + p.Queue + "/fetch", `{`},
			{"completeJob", "/queues/" + p.Queue + "/jobs/not-a-uuid/complete", `{"attempt":1}`},
			{"completeJob", job + "/complete", `{"attempt":0}`},
			{"failJob", job + "/fail", `{"attempt":1,"error":`},
			{"extendLeases", "/leases/extend", `{"leases":[{"queue":"q","id":"` + uuid.NewV7().String() + `","attempt":0}]}`},
		} {
			c.call(t, r.op, "POST", r.path, r.body).problem(t, 400, "bad_request")
		}
	})
}

type protocolClient struct {
	h    http.Handler
	spec map[string]any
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
	if err := c.checkResponse(op, rec); err != nil {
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

// checkResponse checks a response's status and body against the operation in the spec.
func (c *protocolClient) checkResponse(opID string, rec *httptest.ResponseRecorder) error {
	op := findOperation(c.spec, opID)
	if op == nil {
		return fmt.Errorf("operation %s is not in the spec", opID)
	}
	responses := op["responses"].(map[string]any)
	declared, ok := responses[fmt.Sprint(rec.Code)].(map[string]any)
	if !ok {
		return fmt.Errorf("status %d is not declared", rec.Code)
	}
	declared = resolve(c.spec, declared)
	content, _ := declared["content"].(map[string]any)
	if content == nil {
		if rec.Body.Len() > 0 {
			return fmt.Errorf("status %d declares no body", rec.Code)
		}
		return nil
	}
	mediaType, _, _ := strings.Cut(rec.Header().Get("Content-Type"), ";")
	media, ok := content[mediaType].(map[string]any)
	if !ok {
		return fmt.Errorf("content type %q is not declared for %d", mediaType, rec.Code)
	}
	var body any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		return err
	}
	return validate(c.spec, media["schema"].(map[string]any), body, "body")
}

func loadSpec() (map[string]any, error) {
	var spec map[string]any
	if err := json.Unmarshal(droverhttp.Spec, &spec); err != nil {
		return nil, fmt.Errorf("droverhttp.Spec: %w", err)
	}
	return spec, nil
}

func findOperation(spec map[string]any, id string) map[string]any {
	for _, item := range spec["paths"].(map[string]any) {
		for _, op := range item.(map[string]any) {
			if op, ok := op.(map[string]any); ok && op["operationId"] == id {
				return op
			}
		}
	}
	return nil
}

// resolve follows a local $ref.
func resolve(spec, node map[string]any) map[string]any {
	ref, ok := node["$ref"].(string)
	if !ok {
		return node
	}
	cur := any(spec)
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		cur = cur.(map[string]any)[part]
	}
	return resolve(spec, cur.(map[string]any))
}

// validate checks v against the subset of JSON Schema the spec uses.
func validate(spec, schema map[string]any, v any, at string) error {
	schema = resolve(spec, schema)
	if enum, ok := schema["enum"].([]any); ok {
		found := false
		for _, e := range enum {
			found = found || e == v
		}
		if !found {
			return fmt.Errorf("%s: %v is not one of %v", at, v, enum)
		}
	}
	switch schema["type"] {
	case nil:
		return nil
	case "object":
		obj, ok := v.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: %T is not an object", at, v)
		}
		props, _ := schema["properties"].(map[string]any)
		for _, name := range schema["required"].([]any) {
			if _, ok := obj[name.(string)]; !ok {
				return fmt.Errorf("%s: missing %s", at, name)
			}
		}
		for name, val := range obj {
			prop, ok := props[name].(map[string]any)
			if !ok {
				return fmt.Errorf("%s: %s is not in the schema", at, name)
			}
			if err := validate(spec, prop, val, at+"."+name); err != nil {
				return err
			}
		}
	case "array":
		arr, ok := v.([]any)
		if !ok {
			return fmt.Errorf("%s: %T is not an array", at, v)
		}
		for i, item := range arr {
			if err := validate(spec, schema["items"].(map[string]any), item, fmt.Sprintf("%s[%d]", at, i)); err != nil {
				return err
			}
		}
	case "string":
		s, ok := v.(string)
		if !ok {
			return fmt.Errorf("%s: %T is not a string", at, v)
		}
		if schema["format"] == "uuid" {
			if _, err := uuid.Parse(s); err != nil {
				return fmt.Errorf("%s: %q is not a uuid", at, s)
			}
		}
	case "integer":
		n, ok := v.(float64)
		if !ok || n != float64(int64(n)) {
			return fmt.Errorf("%s: %v is not an integer", at, v)
		}
		if minimum, ok := schema["minimum"].(float64); ok && n < minimum {
			return fmt.Errorf("%s: %v is below %v", at, n, minimum)
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return fmt.Errorf("%s: %T is not a boolean", at, v)
		}
	default:
		return fmt.Errorf("%s: unsupported schema type %v", at, schema["type"])
	}
	return nil
}
