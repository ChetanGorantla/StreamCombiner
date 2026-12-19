// Command generator produces impression and click traffic (HANDOFF.md 7).
// Phase 2 implements dataset mode: a fixed, seed-deterministic dataset
// written once to Kafka. Live mode and the ad server arrive in phase 3.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	var (
		mode      = flag.String("mode", "dataset", "dataset (live arrives in phase 3)")
		brokers   = flag.String("brokers", "localhost:9092", "Kafka bootstrap servers")
		campaigns = flag.String("campaigns", "generator/campaigns.yaml", "campaigns file")
		startMs   = flag.Int64("start-ms", 0, "event clock start (default: now - 24h)")
		p         = DatasetParams{}
	)
	flag.Uint64Var(&p.Seed, "seed", 1, "dataset seed")
	flag.IntVar(&p.Impressions, "impressions", 5_000_000, "number of impressions")
	flag.IntVar(&p.ImpressionsPerSec, "impressions-per-sec", 20_000, "event-time rate")
	flag.IntVar(&p.Partitions, "partitions", 16, "partitions per topic (must match the topics)")
	flag.Float64Var(&p.CTR, "ctr", 0.02, "probability an impression gets >= 1 click")
	flag.Float64Var(&p.MeanClickDelayMs, "click-delay-mean-ms", 30_000, "mean click delay (exponential, capped at W)")
	flag.Int64Var(&p.ClickWindowMs, "click-window-ms", 3_600_000, "W")
	flag.Int64Var(&p.BatchMaxEventSpanMs, "batch-max-event-span-ms", 2_000, "T of the workers (sentinel heartbeat)")
	flag.Float64Var(&p.RepeatClickProb, "repeat-click-prob", 0.03, "extra real click on the same impression")
	flag.Float64Var(&p.DupSendProb, "dup-send-prob", 0.01, "same click record sent twice")
	flag.Float64Var(&p.LateImpressionProb, "late-impression-prob", 0.01, "impression delivered late")
	flag.Int64Var(&p.LateImpressionDelayMs, "late-impression-delay-ms", 15_000, "lateness of late impressions")
	flag.Int64Var(&p.ClockSkewMs, "clock-skew-ms", 0, "added to click event times")
	flag.Int64Var(&p.HeartbeatIntervalMs, "heartbeat-interval-ms", 200, "per partition, per topic")
	futureTs := flag.Float64("future-ts-prob", 0, "not supported in dataset mode (see docs/DECISIONS.md D-024)")
	flag.Parse()

	if *mode != "dataset" {
		log.Fatalf("mode %q: only dataset mode exists until phase 3", *mode)
	}
	if *futureTs != 0 {
		log.Fatal("future-ts-prob must be 0 in dataset mode: a quarantined record merges " +
			"by broker time, about 24 h after the dataset's event times, so it would " +
			"block its partition's merge forever (docs/DECISIONS.md D-024)")
	}
	var err error
	if p.Campaigns, err = loadCampaigns(*campaigns); err != nil {
		log.Fatal(err)
	}
	p.StartMs = *startMs
	if p.StartMs == 0 {
		p.StartMs = time.Now().Add(-24 * time.Hour).UnixMilli()
	}
	if err := produce(*brokers, p); err != nil {
		log.Fatal(err)
	}
}

func produce(brokers string, p DatasetParams) error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), // partitionFor decides
		kgo.RequiredAcks(kgo.AllISRAcks()),             // idempotent: per-partition order kept
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.MaxBufferedRecords(200_000),
	)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx := context.Background()

	var (
		failed  atomic.Int64
		firstMu sync.Mutex
		first   error
		counts  = map[string]int{}
		start   = time.Now()
	)
	err = GenerateDataset(p, func(r Record) error {
		counts[r.Kind]++
		client.Produce(ctx, &kgo.Record{Topic: r.Topic, Partition: r.Partition, Key: r.Key, Value: r.Value},
			func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Add(1)
					firstMu.Lock()
					if first == nil {
						first = err
					}
					firstMu.Unlock()
				}
			})
		return nil
	})
	if err != nil {
		return err
	}
	if err := client.Flush(ctx); err != nil {
		return err
	}
	if n := failed.Load(); n > 0 {
		return fmt.Errorf("%d records failed to produce; first error: %v", n, first)
	}
	fmt.Fprintf(os.Stderr, "dataset seed=%d start_ms=%d: %d impressions, %d clicks, %d heartbeats in %s\n",
		p.Seed, p.StartMs, counts["impression"], counts["click"], counts["heartbeat"],
		time.Since(start).Round(time.Millisecond))
	return nil
}
