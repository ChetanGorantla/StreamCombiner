package check

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Options selects what Run checks.
type Options struct {
	RunID string
	// Days to check spend for ("YYYY-MM-DD"); empty means every day found in
	// Redis or in the output.
	Days []string
	// A day is skipped for its first LatenessMs + GraceMs after midnight UTC
	// (HANDOFF.md 9): its first clicks may still be in flight.
	LatenessMs, GraceMs int64
	Now                 time.Time
}

// Result holds the invariant results (HANDOFF.md 9). Clean() is true when
// all three hold.
type Result struct {
	Files int
	// 1. Billable click_ids that appear more than once.
	DuplicateBillable int
	// 2. Files whose summary disagrees with its records, whose offsets do not
	// continue the previous file's, or after which consumed clicks are not
	// all accounted for (sum in_clicks = sum outputs + pending_clicks).
	ConservationMismatch int
	// 3. Sum over (day, campaign) of |Redis spend − S3 billable cost|.
	SpendDriftMicros int64
	// Files with billable records past their partition's applied mark: their
	// Redis update is still in flight (or was dropped and a later one has not
	// come yet). Not compared, and not drift.
	UnappliedFiles int
	// Summary counts summed over all files (Partition and BatchSeq unused).
	Totals      Summary
	SpendDays   []string
	SkippedDays []string
	Problems    []string
}

// Clean reports whether every invariant holds.
func (r Result) Clean() bool {
	return r.DuplicateBillable == 0 && r.ConservationMismatch == 0 && r.SpendDriftMicros == 0
}

const maxProblems = 20

func (r *Result) problem(format string, args ...any) {
	if len(r.Problems) < maxProblems {
		r.Problems = append(r.Problems, fmt.Sprintf(format, args...))
	}
}

// RedisSnapshot is the run's spend and applied marks, read atomically.
type RedisSnapshot struct {
	Spend   Spend
	Applied map[int32]int64 // partition → last applied batch_seq; absent = none
}

// ReadRedis reads every {run}:spend:{day} hash and {run}:applied:p{ppp} key
// in one MULTI. The spend script updates a batch's spend and its applied
// mark atomically, so the snapshot's spend is exactly the batches up to
// each partition's applied mark (those whose updates were not dropped).
func ReadRedis(ctx context.Context, rdb *redis.Client, runID string) (RedisSnapshot, error) {
	spendKeys, err := scan(ctx, rdb, runID+":spend:*")
	if err != nil {
		return RedisSnapshot{}, err
	}
	appliedKeys, err := scan(ctx, rdb, runID+":applied:p*")
	if err != nil {
		return RedisSnapshot{}, err
	}
	var hashes []*redis.MapStringStringCmd
	var applied []*redis.StringCmd
	_, err = rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		for _, k := range spendKeys {
			hashes = append(hashes, p.HGetAll(ctx, k))
		}
		for _, k := range appliedKeys {
			applied = append(applied, p.Get(ctx, k))
		}
		return nil
	})
	if err != nil && err != redis.Nil {
		return RedisSnapshot{}, fmt.Errorf("redis snapshot: %w", err)
	}
	snap := RedisSnapshot{Spend: Spend{}, Applied: map[int32]int64{}}
	for i, k := range spendKeys {
		day := strings.TrimPrefix(k, runID+":spend:")
		m := map[int64]int64{}
		for c, v := range hashes[i].Val() {
			id, err1 := strconv.ParseInt(c, 10, 64)
			micros, err2 := strconv.ParseInt(v, 10, 64)
			if err1 != nil || err2 != nil {
				return snap, fmt.Errorf("%s: bad entry %q=%q", k, c, v)
			}
			m[id] = micros
		}
		snap.Spend[day] = m
	}
	for i, k := range appliedKeys {
		p, err := strconv.ParseInt(strings.TrimPrefix(k, runID+":applied:p"), 10, 32)
		if err != nil {
			return snap, fmt.Errorf("bad applied key %q", k)
		}
		if applied[i].Err() == redis.Nil {
			continue // deleted between the scan and the MULTI
		}
		seq, err := strconv.ParseInt(applied[i].Val(), 10, 64)
		if err != nil {
			return snap, fmt.Errorf("%s: bad value %q", k, applied[i].Val())
		}
		snap.Applied[int32(p)] = seq
	}
	return snap, nil
}

func scan(ctx context.Context, rdb *redis.Client, pattern string) ([]string, error) {
	var keys []string
	it := rdb.Scan(ctx, 0, pattern, 1000).Iterator()
	for it.Next(ctx) {
		keys = append(keys, it.Val())
	}
	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("scan %s: %w", pattern, err)
	}
	sort.Strings(keys)
	return keys, nil
}

// FactsReader reads a run's output facts: Store (an S3 listing) or Athena.
type FactsReader interface {
	ReadFacts(ctx context.Context, runID string) (Facts, error)
}

// Run reads Redis first, then the output: every batch up to an applied mark
// was PUT before its Redis update, so its file is in the output read after,
// and the comparison is exact even while workers keep writing.
func Run(ctx context.Context, src FactsReader, rdb *redis.Client, o Options) (Result, error) {
	snap, err := ReadRedis(ctx, rdb, o.RunID)
	if err != nil {
		return Result{}, err
	}
	facts, err := src.ReadFacts(ctx, o.RunID)
	if err != nil {
		return Result{}, err
	}
	return EvaluateFacts(facts, snap, o), nil
}

// Facts is what the invariants need from a run's output files: per-file
// summaries and aggregates, by partition (each in batch_seq order), and the
// billable click_ids that appear more than once. Both sources produce it:
// FactsOf from files read from S3, and Athena.ReadFacts from queries.
type Facts struct {
	Files    map[int32][]FileFacts
	Repeated map[string]int // billable click_id → count, only counts > 1
}

// FileFacts is one output file, reduced to what the invariants read.
type FileFacts struct {
	Key      string
	BatchSeq int64
	Summary  Summary
	Counts   Summary // status counts of its records (status fields only)
	Records  int64   // records, BATCH_SUMMARY excluded
	Spend    Spend   // its billable cost by day and campaign
}

// FactsOf reduces files read from S3 to facts.
func FactsOf(files map[int32][]File) Facts {
	f := Facts{Files: map[int32][]FileFacts{}, Repeated: map[string]int{}}
	billable := map[string]int{}
	for p, fs := range files {
		for _, file := range fs {
			ff := FileFacts{Key: file.Key, BatchSeq: file.BatchSeq, Summary: file.Summary,
				Counts: statusCounts(file.Records), Records: int64(len(file.Records)), Spend: Spend{}}
			for _, rec := range file.Records {
				if rec.Status == "BILLABLE" {
					billable[rec.ClickID]++
					ff.Spend.Add(rec)
				}
			}
			f.Files[p] = append(f.Files[p], ff)
		}
	}
	for id, n := range billable {
		if n > 1 {
			f.Repeated[id] = n
		}
	}
	return f
}

// Evaluate checks the invariants over files read after snap.
func Evaluate(files map[int32][]File, snap RedisSnapshot, o Options) Result {
	return EvaluateFacts(FactsOf(files), snap, o)
}

// EvaluateFacts checks the invariants over facts read after snap.
func EvaluateFacts(facts Facts, snap RedisSnapshot, o Options) Result {
	var r Result
	s3spend := Spend{}
	files := facts.Files

	parts := make([]int32, 0, len(files))
	for p := range files {
		parts = append(parts, p)
	}
	sort.Slice(parts, func(a, b int) bool { return parts[a] < parts[b] })
	for _, p := range parts {
		var endImp, endClick, inClicks, outputs int64
		applied, hasApplied := snap.Applied[p]
		for _, f := range files[p] {
			r.Files++
			s := f.Summary
			if !countsMatch(f) {
				r.ConservationMismatch++
				r.problem("%s: summary counts differ from its records", f.Key)
			}
			if s.CoverStartImpOffset != endImp || s.CoverStartClickOffset != endClick {
				r.ConservationMismatch++
				r.problem("%s: covers from imp=%d click=%d, previous file ended at imp=%d click=%d",
					f.Key, s.CoverStartImpOffset, s.CoverStartClickOffset, endImp, endClick)
			}
			endImp, endClick = s.EndImpOffset, s.EndClickOffset
			r.Totals.add(s)
			inClicks += s.InClicks
			outputs += f.Records
			if inClicks != outputs+s.PendingClicks {
				r.ConservationMismatch++
				r.problem("%s: %d clicks in, %d output, %d pending", f.Key, inClicks, outputs, s.PendingClicks)
			}

			applies := hasApplied && f.BatchSeq <= applied
			if applies {
				s3spend.merge(f.Spend)
			}
			if !applies && s.Billable > 0 {
				r.UnappliedFiles++
			}
		}
	}
	for id, n := range facts.Repeated {
		r.DuplicateBillable += n - 1
		r.problem("click_id %s billed %d times", id, n)
	}

	days := o.Days
	if len(days) == 0 {
		seen := map[string]bool{}
		for d := range snap.Spend {
			seen[d] = true
		}
		for d := range s3spend {
			seen[d] = true
		}
		for d := range seen {
			days = append(days, d)
		}
	}
	sort.Strings(days)
	for _, day := range days {
		start, err := time.Parse("2006-01-02", day)
		if err != nil {
			r.problem("bad day %q", day)
			continue
		}
		if o.Now.Before(start.Add(time.Duration(o.LatenessMs+o.GraceMs) * time.Millisecond)) {
			r.SkippedDays = append(r.SkippedDays, day)
			continue
		}
		r.SpendDays = append(r.SpendDays, day)
		campaigns := map[int64]bool{}
		for c := range snap.Spend[day] {
			campaigns[c] = true
		}
		for c := range s3spend[day] {
			campaigns[c] = true
		}
		for c := range campaigns {
			got, want := snap.Spend[day][c], s3spend[day][c]
			if got != want {
				d := got - want
				if d < 0 {
					d = -d
				}
				r.SpendDriftMicros += d
				r.problem("spend %s campaign %d: redis %d, s3 %d", day, c, got, want)
			}
		}
	}
	sort.Strings(r.Problems)
	return r
}

// countsMatch reports whether a file's summary counts are its records'
// status counts, and every record has a known status.
func countsMatch(f FileFacts) bool {
	c, s := f.Counts, f.Summary
	return c.Outputs() == f.Records &&
		c.Billable == s.Billable && c.NonBillable == s.NonBillable &&
		c.Unjoined == s.Unjoined && c.Invalid == s.Invalid && c.Quarantined == s.Quarantined
}

// statusCounts counts records by status; unknown statuses are not counted,
// so they show as Outputs() < len(records).
func statusCounts(records []Record) Summary {
	var c Summary
	for _, r := range records {
		switch r.Status {
		case "BILLABLE":
			c.Billable++
		case "NON_BILLABLE_REPEAT":
			c.NonBillable++
		case "UNJOINED":
			c.Unjoined++
		case "INVALID_OUTSIDE_WINDOW", "INVALID_BEFORE_IMPRESSION":
			c.Invalid++
		case "QUARANTINED_TIMESTAMP":
			c.Quarantined++
		}
	}
	return c
}
