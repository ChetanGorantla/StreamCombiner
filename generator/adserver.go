package main

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// AdServer enforces daily budgets in live mode (HANDOFF.md 7.3): every
// 500 ms it reads {run_id}:budget and {run_id}:spend:{today UTC} in one
// pipeline and excludes campaigns whose spend reached their budget.
type AdServer struct {
	rdb       redis.UniversalClient
	runID     string
	failOpen  bool
	campaigns []Campaign
	set       func(map[int64]bool)
	now       func() time.Time

	reachable bool
	excluded  map[int64]bool
}

func NewAdServer(rdb redis.UniversalClient, runID string, failOpen bool, campaigns []Campaign,
	set func(map[int64]bool)) *AdServer {
	return &AdServer{rdb: rdb, runID: runID, failOpen: failOpen, campaigns: campaigns, set: set,
		now: time.Now, reachable: true, excluded: map[int64]bool{}}
}

// WriteBudgets stores campaigns.yaml's budgets in {run_id}:budget (7.2).
func (a *AdServer) WriteBudgets(ctx context.Context) error {
	vals := map[string]any{}
	for _, c := range a.campaigns {
		vals[strconv.FormatInt(c.ID, 10)] = c.DailyBudgetMicros
	}
	return a.rdb.HSet(ctx, a.runID+":budget", vals).Err()
}

func (a *AdServer) Run(ctx context.Context) {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		a.Refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Refresh reads budgets and today's spend once and updates the exclusions.
func (a *AdServer) Refresh(ctx context.Context) {
	rctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	day := a.now().UTC().Format("2006-01-02")
	pipe := a.rdb.Pipeline()
	budget := pipe.HGetAll(rctx, a.runID+":budget")
	spend := pipe.HGetAll(rctx, a.runID+":spend:"+day)
	if _, err := pipe.Exec(rctx); err != nil {
		if a.reachable {
			policy := "fail-open: serving every campaign"
			if !a.failOpen {
				policy = "fail-closed: serving no campaign"
			}
			log.Printf("ad server: redis unreachable (%v); %s", err, policy)
		}
		a.reachable = false
		ex := map[int64]bool{}
		if !a.failOpen {
			for _, c := range a.campaigns {
				ex[c.ID] = true
			}
		}
		a.update(ex)
		return
	}
	if !a.reachable {
		log.Printf("ad server: redis reachable again")
	}
	a.reachable = true
	a.update(overBudget(budget.Val(), spend.Val()))
}

// overBudget: campaigns with spend >= budget. A campaign with no budget
// entry is never excluded; malformed values are ignored.
func overBudget(budget, spend map[string]string) map[int64]bool {
	ex := map[int64]bool{}
	for id, b := range budget {
		cid, err1 := strconv.ParseInt(id, 10, 64)
		bm, err2 := strconv.ParseInt(b, 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		sm, _ := strconv.ParseInt(spend[id], 10, 64) // absent = 0
		if sm >= bm {
			ex[cid] = true
		}
	}
	return ex
}

func (a *AdServer) update(ex map[int64]bool) {
	if !sameSet(ex, a.excluded) {
		log.Printf("ad server: excluded campaigns now %v", sortedIDs(ex))
	}
	a.excluded = ex
	a.set(ex)
}

func sameSet(x, y map[int64]bool) bool {
	if len(x) != len(y) {
		return false
	}
	for k := range x {
		if !y[k] {
			return false
		}
	}
	return true
}

func sortedIDs(m map[int64]bool) string {
	ids := make([]int64, 0, len(m))
	for k := range m {
		ids = append(ids, k)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return fmt.Sprint(ids)
}
