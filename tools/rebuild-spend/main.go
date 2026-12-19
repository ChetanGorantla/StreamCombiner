// Command rebuild-spend recomputes a run's daily spend from its output in S3
// (HANDOFF.md 9) and atomically replaces the Redis hashes: each day is
// written to a temp key and RENAMEd over {run}:spend:{day}, and every
// {run}:applied:p{ppp} is set to the last batch_seq included, so a worker
// replaying an included batch gets DUPLICATE. Use it after a Redis outage
// dropped updates (redis_spend_gap > 0).
//
// The applied marks are per partition, not per day, so every day with spend
// in a batch past the old applied marks must be rebuilt in the same call,
// or that spend would never be applied; the tool refuses otherwise.
//
// Every output file is read once up front. Then, under WATCH on the applied
// keys, the tool reads the marks, lists S3 again and reads only the new
// files (every batch up to a mark was PUT before its Redis update, so it is
// in this listing), and replaces the hashes and marks in one MULTI. A
// worker update in that short window aborts the transaction, and the tool
// retries. Batches past the listing are applied by their workers as usual,
// on top of the rebuilt hash.
//
//	rebuild-spend --endpoint http://localhost:4566 --run-id dev --day 2026-12-19
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"streamcombiner/reconcile/check"
)

const spendTTL = 172800 * time.Second

func main() {
	var (
		endpoint = flag.String("endpoint", os.Getenv("SC_S3_ENDPOINT"), "S3 endpoint (LocalStack); empty = AWS")
		bucket   = flag.String("bucket", "streamcombiner", "bucket")
		region   = flag.String("region", "us-east-1", "region")
		version  = flag.String("output-version", "v2", "output version")
		redisAdr = flag.String("redis", "localhost:6379", "Redis address")
		runID    = flag.String("run-id", "", "run id")
		dayList  = flag.String("day", "", "comma-separated UTC days (YYYY-MM-DD) to rebuild")
		parts    = flag.Int("partitions", 16, "num_partitions")
	)
	flag.Parse()
	if *runID == "" || *dayList == "" {
		log.Fatal("usage: rebuild-spend --run-id RUN --day YYYY-MM-DD[,YYYY-MM-DD]")
	}
	days := strings.Split(*dayList, ",")
	st := check.Store{Client: check.NewS3(*endpoint, *region), Bucket: *bucket, Version: *version}
	rdb := redis.NewClient(&redis.Options{Addr: *redisAdr})
	defer rdb.Close()
	ctx := context.Background()

	cache := map[string]check.File{} // shared by retries: files never change
	if err := st.Refresh(ctx, *runID, cache); err != nil {
		log.Fatal(err)
	}
	for attempt := 1; ; attempt++ {
		n, err := rebuild(ctx, st, rdb, *runID, days, *parts, cache)
		if errors.Is(err, redis.TxFailedErr) && attempt < 20 {
			log.Printf("a worker applied a batch meanwhile; retrying (attempt %d)", attempt)
			continue
		}
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("REBUILT %v from %d files\n", days, n)
		return
	}
}

// Plan is what a rebuild writes.
type Plan struct {
	Spend   check.Spend     // the rebuilt days only
	Applied map[int32]int64 // new applied mark per partition
}

// MakePlan sums billable cost per (day, campaign) over all files, for the
// given days, and sets each partition's applied mark to its last file. It
// fails if a batch past an old applied mark has spend on a day not rebuilt.
func MakePlan(files map[int32][]check.File, oldApplied map[int32]int64, days []string) (Plan, error) {
	want := map[string]bool{}
	for _, d := range days {
		want[d] = true
	}
	p := Plan{Spend: check.Spend{}, Applied: map[int32]int64{}}
	for _, d := range days {
		p.Spend[d] = map[int64]int64{}
	}
	missing := map[string]bool{}
	for part, fs := range files {
		old, has := oldApplied[part]
		for _, f := range fs {
			for _, r := range f.Records {
				if r.Status != "BILLABLE" {
					continue
				}
				day := check.Day(r.ClickTimeMs)
				if want[day] {
					p.Spend.Add(r)
				} else if !has || f.BatchSeq > old {
					missing[day] = true
				}
			}
		}
		if len(fs) == 0 {
			continue
		}
		last := fs[len(fs)-1].BatchSeq
		if has && old > last {
			return p, fmt.Errorf("p%03d: applied mark %d is past the last file %d", part, old, last)
		}
		p.Applied[part] = last
	}
	if len(missing) > 0 {
		var ds []string
		for d := range missing {
			ds = append(ds, d)
		}
		sort.Strings(ds)
		return p, fmt.Errorf("batches past the applied marks also have spend on %v: rebuild those days too", ds)
	}
	return p, nil
}

func rebuild(ctx context.Context, st check.Store, rdb *redis.Client, runID string, days []string, parts int,
	cache map[string]check.File) (int, error) {
	// WATCH every partition's applied key, existing or not, so any worker
	// update (a first one included) aborts the transaction.
	keys := make([]string, parts)
	for p := range keys {
		keys[p] = appliedKey(runID, int32(p))
	}
	n := 0
	err := rdb.Watch(ctx, func(tx *redis.Tx) error {
		// Read the marks under WATCH, then S3: every batch up to a mark has
		// its file there.
		old := map[int32]int64{}
		for p, k := range keys {
			v, err := tx.Get(ctx, k).Result()
			if err == redis.Nil {
				continue
			}
			if err != nil {
				return err
			}
			seq, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("%s: bad value %q", k, v)
			}
			old[int32(p)] = seq
		}
		if err := st.Refresh(ctx, runID, cache); err != nil {
			return err
		}
		files := check.ByPartition(cache)
		plan, err := MakePlan(files, old, days)
		if err != nil {
			return err
		}
		for p, fs := range files {
			if int(p) >= parts {
				return fmt.Errorf("output for p%03d but --partitions=%d", p, parts)
			}
			n += len(fs)
		}
		_, err = tx.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
			for _, day := range days {
				key := runID + ":spend:" + day
				tmp := key + ":rebuild"
				pipe.Del(ctx, tmp)
				if len(plan.Spend[day]) == 0 {
					pipe.Del(ctx, key)
					continue
				}
				vals := make([]any, 0, 2*len(plan.Spend[day]))
				for c, m := range plan.Spend[day] {
					vals = append(vals, strconv.FormatInt(c, 10), m)
				}
				pipe.HSet(ctx, tmp, vals...)
				pipe.Expire(ctx, tmp, spendTTL)
				pipe.Rename(ctx, tmp, key)
			}
			for p, seq := range plan.Applied {
				pipe.Set(ctx, appliedKey(runID, p), seq, 0)
			}
			return nil
		})
		return err
	}, keys...)
	return n, err
}

func appliedKey(runID string, p int32) string {
	return fmt.Sprintf("%s:applied:p%03d", runID, p)
}
