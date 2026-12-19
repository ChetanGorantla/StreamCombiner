// Command generator produces impression and click traffic (HANDOFF.md 7).
//
//	dataset: a fixed, seed-deterministic dataset written once (budgets off).
//	live:    wall-clock traffic forever, with the ad server enforcing daily
//	         budgets from Redis and knobs at POST /knobs.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	var (
		mode      = flag.String("mode", "dataset", "dataset or live")
		brokers   = flag.String("brokers", "localhost:9092", "Kafka bootstrap servers")
		campaigns = flag.String("campaigns", "generator/campaigns.yaml", "campaigns file")
		startMs   = flag.Int64("start-ms", 0, "dataset: event clock start (default: now - 24h)")
		runID     = flag.String("run-id", "dev", "live: namespaces the Redis budget and spend keys")
		redisAddr = flag.String("redis", "localhost:6379", "live: Redis address")
		httpAddr  = flag.String("http", ":8081", "live: knobs and stats API")
		failOpen  = flag.Bool("fail-open", true, "live: keep serving every campaign while Redis is unreachable")
		p         = DatasetParams{}
		futureTs  float64
		pause     string
	)
	flag.Uint64Var(&p.Seed, "seed", 1, "dataset seed")
	flag.IntVar(&p.Impressions, "impressions", 5_000_000, "dataset: number of impressions")
	flag.IntVar(&p.ImpressionsPerSec, "impressions-per-sec", 20_000, "event-time rate")
	flag.IntVar(&p.Partitions, "partitions", 16, "partitions per topic (must match the topics)")
	flag.Float64Var(&p.CTR, "ctr", 0.02, "probability an impression gets >= 1 click")
	flag.Float64Var(&p.MeanClickDelayMs, "click-delay-mean-ms", 30_000, "mean click delay (exponential, capped at W)")
	flag.Int64Var(&p.ClickWindowMs, "click-window-ms", 3_600_000, "W")
	flag.Int64Var(&p.BatchMaxEventSpanMs, "batch-max-event-span-ms", 2_000, "dataset: T of the workers (sentinel heartbeat)")
	flag.Float64Var(&p.RepeatClickProb, "repeat-click-prob", 0.03, "extra real click on the same impression")
	flag.Float64Var(&p.DupSendProb, "dup-send-prob", 0.01, "same click record sent twice")
	flag.Float64Var(&p.LateImpressionProb, "late-impression-prob", 0.01, "impression delivered late")
	flag.Int64Var(&p.LateImpressionDelayMs, "late-impression-delay-ms", 15_000, "lateness of late impressions")
	flag.Int64Var(&p.ClockSkewMs, "clock-skew-ms", 0, "added to click event times")
	flag.Int64Var(&p.HeartbeatIntervalMs, "heartbeat-interval-ms", 200, "per partition, per topic")
	flag.Float64Var(&futureTs, "future-ts-prob", 0, "live only: event stamped 1 year ahead (dataset: see docs/DECISIONS.md D-024)")
	flag.StringVar(&pause, "pause-partition", "", "live: topic:partition to hold back, e.g. impressions:3")
	flag.Parse()

	var err error
	if p.Campaigns, err = loadCampaigns(*campaigns); err != nil {
		log.Fatal(err)
	}
	switch *mode {
	case "dataset":
		if futureTs != 0 {
			log.Fatal("future-ts-prob must be 0 in dataset mode: a quarantined record merges " +
				"by broker time, about 24 h after the dataset's event times, so it would " +
				"block its partition's merge forever (docs/DECISIONS.md D-024)")
		}
		p.StartMs = *startMs
		if p.StartMs == 0 {
			p.StartMs = time.Now().Add(-24 * time.Hour).UnixMilli()
		}
		if err := produce(*brokers, p); err != nil {
			log.Fatal(err)
		}
	case "live":
		k := Knobs{ImpressionsPerSec: p.ImpressionsPerSec, CTR: p.CTR, MeanClickDelayMs: p.MeanClickDelayMs,
			RepeatClickProb: p.RepeatClickProb, DupSendProb: p.DupSendProb,
			LateImpressionProb: p.LateImpressionProb, LateImpressionDelayMs: p.LateImpressionDelayMs,
			ClockSkewMs: p.ClockSkewMs, FutureTsProb: futureTs, HeartbeatIntervalMs: p.HeartbeatIntervalMs}
		if pause != "" {
			topic, part, ok := strings.Cut(pause, ":")
			n, err := strconv.ParseInt(part, 10, 32)
			if !ok || err != nil {
				log.Fatalf("pause-partition %q: want topic:partition", pause)
			}
			k.PausePartition = &TopicPartition{Topic: topic, Partition: int32(n)}
		}
		if err := runLive(*brokers, *redisAddr, *httpAddr, *runID, *failOpen, p, k); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatalf("mode %q: want dataset or live", *mode)
	}
}

func newProducer(brokers string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers),
		kgo.RecordPartitioner(kgo.ManualPartitioner()), // partitionFor decides
		kgo.RequiredAcks(kgo.AllISRAcks()),             // idempotent: per-partition order kept
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.MaxBufferedRecords(200_000),
	)
}

// runLive serves until SIGINT or SIGTERM.
func runLive(brokers, redisAddr, httpAddr, runID string, failOpen bool, p DatasetParams, k Knobs) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client, err := newProducer(brokers)
	if err != nil {
		return err
	}
	defer client.Close()
	g, err := NewLive(p.Partitions, p.ClickWindowMs, p.Campaigns, k)
	if err != nil {
		return err
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr, DialTimeout: 300 * time.Millisecond,
		ReadTimeout: 300 * time.Millisecond, WriteTimeout: 300 * time.Millisecond, MaxRetries: -1})
	defer rdb.Close()
	ads := NewAdServer(rdb, runID, failOpen, p.Campaigns, g.SetExcluded)
	if err := ads.WriteBudgets(ctx); err != nil {
		log.Printf("writing budgets to %s:budget: %v (continuing)", runID, err)
	}
	go ads.Run(ctx)

	srv := &http.Server{Addr: httpAddr, Handler: liveHandler(g)}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http: %v", err)
			stop()
		}
	}()

	var failed atomic.Int64
	log.Printf("live: run_id=%s %d impressions/s, %d partitions, knobs on %s", runID,
		k.ImpressionsPerSec, p.Partitions, httpAddr)
	g.Run(ctx, func(r Record) {
		client.Produce(context.Background(), &kgo.Record{Topic: r.Topic, Partition: r.Partition,
			Key: r.Key, Value: r.Value}, func(_ *kgo.Record, err error) {
			if err != nil && failed.Add(1)%1000 == 1 {
				log.Printf("produce: %v (%d failures)", err, failed.Load())
			}
		})
	})
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	if err := client.Flush(shutdown); err != nil {
		return err
	}
	s := g.Stats()
	log.Printf("live stopped: impressions %v, clicks %d, suppressed %d", s.ImpressionsByCampaign, s.Clicks, s.Suppressed)
	return nil
}

// liveHandler: GET/POST /knobs (POST merges a partial JSON object into the
// current knobs), GET /stats.
func liveHandler(g *Live) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/knobs", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
		case http.MethodPost:
			k := g.Knobs()
			dec := json.NewDecoder(r.Body)
			dec.DisallowUnknownFields()
			if err := dec.Decode(&k); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err := g.SetKnobs(k); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		default:
			http.Error(w, "GET or POST", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, g.Knobs())
	})
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, g.Stats())
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func produce(brokers string, p DatasetParams) error {
	client, err := newProducer(brokers)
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
