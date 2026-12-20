// Command reconcile checks a run's invariants (HANDOFF.md 9): no billable
// click_id twice, per-partition conservation and contiguous offsets, and
// Redis spend equal to the billable cost in S3. Exit status 1 if any fails.
//
//	reconcile --endpoint http://localhost:4566 --redis localhost:6379 --run-id dev
//
// On AWS, --source athena reads the output through Athena (the Lambda's
// path) instead of listing S3; both must give the same result.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"streamcombiner/reconcile/check"
)

func main() {
	var (
		endpoint = flag.String("endpoint", os.Getenv("SC_S3_ENDPOINT"), "S3 endpoint (LocalStack); empty = AWS")
		bucket   = flag.String("bucket", "streamcombiner", "bucket")
		region   = flag.String("region", "us-east-1", "region")
		version  = flag.String("output-version", "v2", "output version")
		redisAdr = flag.String("redis", "localhost:6379", "Redis address")
		runID    = flag.String("run-id", "dev", "run id")
		days     = flag.String("day", "", "comma-separated UTC days (YYYY-MM-DD) to check spend for; empty = all")
		lateness = flag.Int64("lateness-ms", 5000, "allowed lateness L")
		grace    = flag.Int64("grace-ms", 10000, "grace G")
		source   = flag.String("source", "s3", "where to read the output: s3 (listing) or athena")
		database = flag.String("athena-database", "streamcombiner", "Glue database (--source athena)")
		table    = flag.String("athena-table", "output", "Glue table (--source athena)")
		wg       = flag.String("athena-workgroup", "streamcombiner", "Athena workgroup (--source athena)")
	)
	flag.Parse()
	var src check.FactsReader
	switch *source {
	case "s3":
		src = check.Store{Client: check.NewS3(*endpoint, *region), Bucket: *bucket, Version: *version}
	case "athena":
		src = check.Athena{Client: check.NewAthena(*region), Database: *database, Table: *table, Workgroup: *wg}
	default:
		log.Fatalf("unknown --source %q", *source)
	}
	rdb := redis.NewClient(&redis.Options{Addr: *redisAdr})
	defer rdb.Close()
	o := check.Options{RunID: *runID, LatenessMs: *lateness, GraceMs: *grace, Now: time.Now()}
	if *days != "" {
		o.Days = strings.Split(*days, ",")
	}
	r, err := check.Run(context.Background(), src, rdb, o)
	if err != nil {
		log.Fatal(err)
	}
	for _, p := range r.Problems {
		fmt.Println(p)
	}
	t := r.Totals
	fmt.Printf("totals in_impressions=%d in_clicks=%d in_heartbeats=%d in_quarantined=%d "+
		"billable=%d non_billable=%d unjoined=%d invalid=%d quarantined=%d\n",
		t.InImpressions, t.InClicks, t.InHeartbeats, t.InQuarantined,
		t.Billable, t.NonBillable, t.Unjoined, t.Invalid, t.Quarantined)
	fmt.Printf("files=%d duplicate_billable=%d conservation_mismatch=%d spend_drift_micros=%d "+
		"unapplied_files=%d spend_days=%v skipped_days=%v\n",
		r.Files, r.DuplicateBillable, r.ConservationMismatch, r.SpendDriftMicros,
		r.UnappliedFiles, r.SpendDays, r.SkippedDays)
	if r.Files == 0 {
		fmt.Printf("EMPTY: no output files for run %s\n", *runID)
		os.Exit(1)
	}
	if !r.Clean() {
		fmt.Println("RECONCILE FAILED")
		os.Exit(1)
	}
	fmt.Println("RECONCILE CLEAN")
}
