// Command dashboard serves the live ops page (HANDOFF.md 8): it polls every
// worker's Admin.GetStatus (workers found by docker label), Redis and the
// generator once a second, pushes the state over SSE, and exposes the
// controls: budgets, generator knobs, kill/freeze/unfreeze/drain a worker,
// arm a failpoint.
//
//	dashboard --http :8080 --redis redis:6379 --run-id dev --generator http://generator:8081
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"streamcombiner/gen/go/scpb"
)

//go:embed web
var web embed.FS

func main() {
	var (
		httpAddr   = flag.String("http", ":8080", "listen address")
		redisAddr  = flag.String("redis", "localhost:6379", "Redis address")
		runID      = flag.String("run-id", "dev", "run id")
		generator  = flag.String("generator", "http://localhost:8081", "generator API base URL; empty = none")
		socket     = flag.String("docker-socket", "/var/run/docker.sock", "Docker Engine API socket")
		label      = flag.String("worker-label", "streamcombiner.role=worker", "label that marks worker containers")
		workerList = flag.String("workers", "", "name=host:port,... admin addresses; set, it replaces docker discovery")
	)
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr, DialTimeout: 300 * time.Millisecond,
		ReadTimeout: 300 * time.Millisecond, WriteTimeout: 300 * time.Millisecond, MaxRetries: -1})
	defer rdb.Close()
	docker := NewDocker(*socket)
	poller := NewPoller(docker, *label, rdb, *runID, *generator)
	if *workerList != "" {
		for _, kv := range strings.Split(*workerList, ",") {
			name, addr, ok := strings.Cut(kv, "=")
			if !ok {
				log.Fatalf("--workers: want name=host:port, got %q", kv)
			}
			poller.static = append(poller.static, Container{ID: name, Name: name, State: "running", Addr: addr})
		}
	}
	go poller.Run(ctx)
	if poller.static == nil {
		go docker.Deaths(ctx, *label, poller.Died)
	}

	static, _ := fs.Sub(web, "web")
	srv := &http.Server{Addr: *httpAddr, Handler: handler(poller, docker, rdb, *runID, *generator, static)}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	log.Printf("dashboard on %s (run %s)", *httpAddr, *runID)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func handler(p *Poller, d *Docker, rdb *redis.Client, runID, generator string, static fs.FS) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(static))

	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(p.State())
	})

	mux.HandleFunc("GET /api/stream", func(w http.ResponseWriter, r *http.Request) {
		fl, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		ch, cancel := p.Subscribe()
		defer cancel()
		for {
			select {
			case <-r.Context().Done():
				return
			case b := <-ch:
				fmt.Fprintf(w, "data: %s\n\n", b)
				fl.Flush()
			}
		}
	})

	// POST {"campaign_id":4,"budget_micros":20000000}
	mux.HandleFunc("POST /api/budget", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			CampaignID   int64 `json:"campaign_id"`
			BudgetMicros int64 `json:"budget_micros"`
		}
		if err := decode(r, &req); err != nil || req.BudgetMicros < 0 {
			http.Error(w, "want {campaign_id, budget_micros >= 0}", http.StatusBadRequest)
			return
		}
		if err := rdb.HSet(r.Context(), runID+":budget", strconv.FormatInt(req.CampaignID, 10), req.BudgetMicros).Err(); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		p.Note("control", "campaign %d budget set to %d micros", req.CampaignID, req.BudgetMicros)
		w.WriteHeader(http.StatusNoContent)
	})

	// GET or POST (partial JSON) /api/knobs, proxied to the generator.
	knobs := func(w http.ResponseWriter, r *http.Request) {
		if generator == "" {
			http.Error(w, "no generator configured", http.StatusNotFound)
			return
		}
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, generator+"/knobs", r.Body)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		if r.Method == http.MethodPost && resp.StatusCode == http.StatusOK {
			p.Note("control", "generator knobs changed")
		}
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}
	mux.HandleFunc("GET /api/knobs", knobs)
	mux.HandleFunc("POST /api/knobs", knobs)

	// POST /api/workers/{id}/{kill|pause|unpause|start|drain}
	mux.HandleFunc("POST /api/workers/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		c, ok := p.WorkerAddr(r.PathValue("id"))
		if !ok {
			http.Error(w, "unknown worker", http.StatusNotFound)
			return
		}
		action := r.PathValue("action")
		var err error
		if action != "drain" && p.static != nil {
			http.Error(w, "workers are configured by address, not containers", http.StatusBadRequest)
			return
		}
		if action == "drain" {
			err = withAdmin(r.Context(), p, c, func(ctx context.Context, a scpb.AdminClient) error {
				_, err := a.Drain(ctx, &scpb.Empty{})
				return err
			})
		} else {
			err = d.Act(r.Context(), c.ID, action)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		p.Note("control", "%s: %s", c.Name, action)
		w.WriteHeader(http.StatusNoContent)
	})

	// POST /api/workers/{id}/failpoint {"name":"after_redis","probability":0.01}
	mux.HandleFunc("POST /api/workers/{id}/failpoint", func(w http.ResponseWriter, r *http.Request) {
		c, ok := p.WorkerAddr(r.PathValue("id"))
		if !ok {
			http.Error(w, "unknown worker", http.StatusNotFound)
			return
		}
		var req struct {
			Name        string  `json:"name"`
			Probability float64 `json:"probability"`
		}
		if err := decode(r, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		err := withAdmin(r.Context(), p, c, func(ctx context.Context, a scpb.AdminClient) error {
			_, err := a.SetFailpoint(ctx, &scpb.FailpointRequest{Name: req.Name, Probability: req.Probability})
			return err
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		p.Note("control", "%s: failpoint %s armed at %g", c.Name, req.Name, req.Probability)
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func withAdmin(ctx context.Context, p *Poller, c Container, f func(context.Context, scpb.AdminClient) error) error {
	if c.Addr == "" {
		return fmt.Errorf("%s is %s", c.Name, c.State)
	}
	a, err := p.Admin(c.Addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return f(ctx, a)
}

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<16))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}
