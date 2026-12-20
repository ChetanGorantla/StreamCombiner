package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"streamcombiner/gen/go/scpb"
)

// Worker is one worker container and what its Admin.GetStatus returned.
type Worker struct {
	Container
	ID         string             `json:"worker_id"`
	Partitions []Partition        `json:"partitions"`
	Counters   map[string]float64 `json:"counters"`
	Err        string             `json:"error,omitempty"`
}

// Partition is PartitionStatus plus the owner and watermark lags.
type Partition struct {
	Partition         int32    `json:"partition"`
	Owner             string   `json:"owner"`
	Generation        int64    `json:"generation"`
	State             string   `json:"state"`
	NextImpOffset     int64    `json:"next_imp_offset"`
	NextClickOffset   int64    `json:"next_click_offset"`
	ImpLagMs          int64    `json:"imp_lag_ms"`
	ClickLagMs        int64    `json:"click_lag_ms"`
	ImpressionsStored int64    `json:"impressions_stored"`
	ParkedClicks      int64    `json:"parked_clicks"`
	BatchSeq          int64    `json:"batch_seq"`
	Others            []string `json:"others,omitempty"` // other workers claiming it
}

// Campaign is spend against budget for today (UTC).
type Campaign struct {
	ID     int64 `json:"id"`
	Spend  int64 `json:"spend_micros"`
	Budget int64 `json:"budget_micros"`
}

// Event is one line of the event log.
type Event struct {
	Time string `json:"time"`
	Kind string `json:"kind"` // fence, failure, nondeterminism, spend_gap, worker, owner
	Text string `json:"text"`
}

// State is what the page renders, pushed every second.
type State struct {
	Time         string             `json:"time"`
	RunID        string             `json:"run_id"`
	Workers      []Worker           `json:"workers"`
	Partitions   []Partition        `json:"partitions"`
	Totals       map[string]float64 `json:"totals"`  // counters summed over workers
	PerSec       map[string]float64 `json:"per_sec"` // their rate
	P99LatencyMs float64            `json:"p99_latency_ms"`
	Campaigns    []Campaign         `json:"campaigns"`
	RedisErr     string             `json:"redis_error,omitempty"`
	Generator    json.RawMessage    `json:"generator,omitempty"`
	GeneratorErr string             `json:"generator_error,omitempty"`
	DiscoveryErr string             `json:"discovery_error,omitempty"`
	Events       []Event            `json:"events"`
}

const maxEvents = 200

// Poller builds State once a second.
type Poller struct {
	docker    *Docker
	label     string
	static    []Container // from --workers; nil = docker discovery
	rdb       *redis.Client
	runID     string
	generator string
	http      *http.Client

	mu       sync.Mutex
	conns    map[string]*grpc.ClientConn // by address
	state    State
	prev     map[string]Worker // by container id
	prevTot  map[string]float64
	prevTime time.Time
	owners   map[int32]string
	events   []Event
	subs     map[chan []byte]bool
}

func NewPoller(d *Docker, label string, rdb *redis.Client, runID, generator string) *Poller {
	return &Poller{docker: d, label: label, rdb: rdb, runID: runID, generator: generator,
		http: &http.Client{Timeout: 800 * time.Millisecond}, conns: map[string]*grpc.ClientConn{},
		prev: map[string]Worker{}, owners: map[int32]string{}, subs: map[chan []byte]bool{}}
}

func (p *Poller) Run(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		p.poll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Admin returns a client for a worker's admin address.
func (p *Poller) Admin(addr string) (scpb.AdminClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[addr]; ok {
		return scpb.NewAdminClient(c), nil
	}
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	p.conns[addr] = c
	return scpb.NewAdminClient(c), nil
}

// WorkerAddr finds a worker container by id or name.
func (p *Poller) WorkerAddr(id string) (Container, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, w := range p.state.Workers {
		if w.Container.ID == id || w.Name == id {
			return w.Container, true
		}
	}
	return Container{}, false
}

func (p *Poller) poll(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
	defer cancel()
	now := time.Now()
	s := State{Time: now.UTC().Format(time.RFC3339), RunID: p.runID, Totals: map[string]float64{}, PerSec: map[string]float64{}}

	containers := p.static
	if containers == nil {
		var err error
		if containers, err = p.docker.Workers(ctx, p.label); err != nil {
			s.DiscoveryErr = err.Error()
		}
	}
	workers := make([]Worker, len(containers))
	var wg sync.WaitGroup
	for i, c := range containers {
		workers[i] = Worker{Container: c}
		if c.State != "running" || c.Addr == "" {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.status(ctx, &workers[i], now)
		}()
	}
	var campaigns []Campaign
	var redisErr error
	var gen json.RawMessage
	var genErr error
	wg.Add(2)
	go func() { defer wg.Done(); campaigns, redisErr = p.spend(ctx, now) }()
	go func() { defer wg.Done(); gen, genErr = p.generatorStats(ctx) }()
	wg.Wait()
	s.Workers, s.Campaigns, s.Generator = workers, campaigns, gen
	if redisErr != nil {
		s.RedisErr = redisErr.Error()
	}
	if genErr != nil {
		s.GeneratorErr = genErr.Error()
	}

	// Partition table: the highest generation owns a partition; any other
	// worker still reporting it (a zombie) is listed too.
	byPart := map[int32][]Partition{}
	for _, w := range workers {
		for _, pt := range w.Partitions {
			byPart[pt.Partition] = append(byPart[pt.Partition], pt)
		}
		for k, v := range w.Counters {
			if k == "e2e_latency_p99_ms" {
				s.P99LatencyMs = max(s.P99LatencyMs, v)
				continue
			}
			if k == "last_recovery_ms" {
				continue
			}
			s.Totals[k] += v
		}
	}
	for _, claims := range byPart {
		sort.Slice(claims, func(a, b int) bool { return claims[a].Generation > claims[b].Generation })
		top := claims[0]
		for _, c := range claims[1:] {
			top.Others = append(top.Others, fmt.Sprintf("%s (gen %d)", c.Owner, c.Generation))
		}
		s.Partitions = append(s.Partitions, top)
	}
	sort.Slice(s.Partitions, func(a, b int) bool { return s.Partitions[a].Partition < s.Partitions[b].Partition })

	p.mu.Lock()
	defer p.mu.Unlock()
	p.diff(now, workers, s.Partitions)
	if !p.prevTime.IsZero() {
		dt := now.Sub(p.prevTime).Seconds()
		for k, v := range s.Totals {
			// Restarted workers reset their counters: never show a negative rate.
			s.PerSec[k] = max(0, v-p.prevTot[k]) / dt
		}
	}
	p.prevTot, p.prevTime = s.Totals, now
	s.Events = append([]Event(nil), p.events...)
	p.state = s
	b, err := json.Marshal(s)
	if err != nil {
		return
	}
	for ch := range p.subs {
		select {
		case ch <- b:
		default: // a slow client skips a frame
		}
	}
}

func (p *Poller) status(ctx context.Context, w *Worker, now time.Time) {
	c, err := p.Admin(w.Addr)
	if err != nil {
		w.Err = err.Error()
		return
	}
	st, err := c.GetStatus(ctx, &scpb.StatusRequest{})
	if err != nil {
		w.Err = err.Error()
		return
	}
	w.ID, w.Counters = st.GetWorkerId(), st.GetCounters()
	nowMs := now.UnixMilli()
	for _, ps := range st.GetPartitions() {
		pt := Partition{Partition: ps.GetPartition(), Owner: w.Name, Generation: ps.GetGeneration(),
			State: ps.GetState(), NextImpOffset: ps.GetNextImpOffset(), NextClickOffset: ps.GetNextClickOffset(),
			ImpressionsStored: ps.GetImpressionsStored(), ParkedClicks: ps.GetParkedClicks(), BatchSeq: ps.GetBatchSeq()}
		if ps.GetState() != "FAILED" {
			pt.ImpLagMs, pt.ClickLagMs = lag(nowMs, ps.GetImpWm()), lag(nowMs, ps.GetClickWm())
		}
		w.Partitions = append(w.Partitions, pt)
	}
}

// lag is wall clock minus a watermark; -1 when there is no watermark yet.
func lag(nowMs, wm int64) int64 {
	if wm <= 0 {
		return -1
	}
	return nowMs - wm
}

func (p *Poller) spend(ctx context.Context, now time.Time) ([]Campaign, error) {
	var budget, spend *redis.MapStringStringCmd
	_, err := p.rdb.Pipelined(ctx, func(pl redis.Pipeliner) error {
		budget = pl.HGetAll(ctx, p.runID+":budget")
		spend = pl.HGetAll(ctx, p.runID+":spend:"+now.UTC().Format("2006-01-02"))
		return nil
	})
	if err != nil {
		return nil, err
	}
	byID := map[int64]*Campaign{}
	get := func(id string) *Campaign {
		n, _ := strconv.ParseInt(id, 10, 64)
		if byID[n] == nil {
			byID[n] = &Campaign{ID: n}
		}
		return byID[n]
	}
	for id, v := range budget.Val() {
		get(id).Budget, _ = strconv.ParseInt(v, 10, 64)
	}
	for id, v := range spend.Val() {
		get(id).Spend, _ = strconv.ParseInt(v, 10, 64)
	}
	out := make([]Campaign, 0, len(byID))
	for _, c := range byID {
		out = append(out, *c)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out, nil
}

func (p *Poller) generatorStats(ctx context.Context) (json.RawMessage, error) {
	if p.generator == "" {
		return nil, nil
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, p.generator+"/stats", nil)
	resp, err := p.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var raw json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, err
	}
	return raw, nil
}

// diff turns changes since the last poll into events. Called with mu held.
func (p *Poller) diff(now time.Time, workers []Worker, parts []Partition) {
	add := func(kind, format string, args ...any) {
		p.events = append(p.events, Event{Time: now.UTC().Format("15:04:05"), Kind: kind, Text: fmt.Sprintf(format, args...)})
	}
	seen := map[string]bool{}
	for _, w := range workers {
		seen[w.Container.ID] = true
		old, had := p.prev[w.Container.ID]
		if !had {
			add("worker", "%s discovered (%s)", w.Name, w.State)
		} else if old.State != w.State {
			add("worker", "%s %s → %s", w.Name, old.State, w.State)
		}
		if w.Err != "" && (!had || old.Err == "") && w.State == "running" {
			add("worker", "%s admin unreachable: %s", w.Name, w.Err)
		}
		for _, c := range []struct{ key, kind, text string }{
			{"fenced", "fence", "fenced"},
			{"nondeterminism_detected", "nondeterminism", "nondeterminism detected"},
			{"redis_spend_gap", "spend_gap", "Redis spend updates dropped"},
		} {
			if d := w.Counters[c.key] - old.Counters[c.key]; had && w.Counters != nil && old.Counters != nil && d > 0 {
				add(c.kind, "%s: %s (+%.0f)", w.Name, c.text, d)
			}
		}
		for _, pt := range w.Partitions {
			if pt.State != "FAILED" {
				continue
			}
			wasFailed := false
			for _, o := range old.Partitions {
				wasFailed = wasFailed || (o.Partition == pt.Partition && o.State == "FAILED")
			}
			if !wasFailed {
				add("failure", "%s: p%d FAILED", w.Name, pt.Partition)
			}
		}
		// Keep the last counters and partitions seen while the worker is
		// unreachable, so its next answer is compared with them.
		if w.Counters == nil && had {
			w.Counters, w.Partitions = old.Counters, old.Partitions
		}
		p.prev[w.Container.ID] = w
	}
	for id, w := range p.prev {
		if !seen[id] {
			add("worker", "%s removed", w.Name)
			delete(p.prev, id)
		}
	}
	for _, pt := range parts {
		owner := fmt.Sprintf("%s gen %d", pt.Owner, pt.Generation)
		if prev, ok := p.owners[pt.Partition]; ok && prev != owner {
			add("owner", "p%d: %s → %s", pt.Partition, prev, owner)
		}
		p.owners[pt.Partition] = owner
	}
	if len(p.events) > maxEvents {
		p.events = p.events[len(p.events)-maxEvents:]
	}
}

// State is the latest frame.
func (p *Poller) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// Subscribe returns a channel of state frames and its cancel function.
func (p *Poller) Subscribe() (chan []byte, func()) {
	ch := make(chan []byte, 2)
	p.mu.Lock()
	p.subs[ch] = true
	p.mu.Unlock()
	return ch, func() {
		p.mu.Lock()
		delete(p.subs, ch)
		p.mu.Unlock()
	}
}

// Died records a worker container's exit (Docker die event): a worker
// often exits before a poll sees its last counters.
func (p *Poller) Died(name, exitCode string) {
	switch exitCode {
	case "5":
		p.Note("fence", "%s exited 5: fenced", name)
	case "137":
		p.Note("failure", "%s exited 137: killed (or a failpoint fired)", name)
	case "0":
		p.Note("worker", "%s exited 0: drained or stopped", name)
	default:
		p.Note("failure", "%s exited %s", name, exitCode)
	}
}

// Note logs a control action in the event log.
func (p *Poller) Note(kind, format string, args ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, Event{Time: time.Now().UTC().Format("15:04:05"), Kind: kind, Text: fmt.Sprintf(format, args...)})
}
