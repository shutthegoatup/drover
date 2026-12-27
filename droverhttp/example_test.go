package droverhttp_test

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"

	"github.com/shutthegoatup/drover"
	"github.com/shutthegoatup/drover/droverhttp"
	"github.com/shutthegoatup/drover/drovertest"
)

// A worker leases jobs over HTTP from a host that serves the protocol. Here the host's
// backend is a drovertest.Memory; in production it is a *droverpg.Client.
func Example() {
	backend := drovertest.NewMemory(drovertest.MemoryConfig{})
	backend.Add("thumbnails", map[string]int{"photo": 42})

	mux := http.NewServeMux()
	mux.Handle("/drover/", http.StripPrefix("/drover", droverhttp.NewHandler(backend, droverhttp.HandlerConfig{})))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	client, err := droverhttp.NewClient(srv.URL+"/drover", droverhttp.ClientConfig{})
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	w := drover.NewWorker(client, drover.WorkerConfig{})
	drover.Work(w, "thumbnails", func(ctx context.Context, j *drover.Job[map[string]int]) error {
		defer stop()
		fmt.Println("resizing photo", j.Data["photo"])
		return nil
	})
	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}
	// Output: resizing photo 42
}

// Authorize decides which queues a caller may work. Authenticate the caller in middleware
// in front of the handler.
func ExampleNewHandler_authorize() {
	backend := drovertest.NewMemory(drovertest.MemoryConfig{})
	h := droverhttp.NewHandler(backend, droverhttp.HandlerConfig{
		Authorize: func(r *http.Request, queue string, op droverhttp.Op) error {
			if queue != "thumbnails" {
				return fmt.Errorf("%s is not allowed on queue %q", op, queue)
			}
			return nil
		},
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/queues/payroll/depth", nil))
	fmt.Println(rec.Code)
	// Output: 403
}
