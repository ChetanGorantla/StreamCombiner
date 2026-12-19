package main

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"

	"streamcombiner/gen/go/scpb"
)

// Vectors from Kafka's UtilsTest.testMurmur2.
func TestMurmur2MatchesKafka(t *testing.T) {
	cases := map[string]int32{
		"21":                         -973932308,
		"foobar":                     -790332482,
		"a-little-bit-long-string":   -985981536,
		"a-little-bit-longer-string": -1486304829,
		"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
		"abc": 479470107,
	}
	for in, want := range cases {
		if got := murmur2([]byte(in)); got != want {
			t.Errorf("murmur2(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestPartitionForIsInRange(t *testing.T) {
	for i := 0; i < 1000; i++ {
		id := []byte{byte(i), byte(i >> 8), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
		if p := partitionFor(id, 16); p < 0 || p >= 16 {
			t.Fatalf("partition %d out of range", p)
		}
	}
}

func testParams() DatasetParams {
	return DatasetParams{
		Seed: 7, StartMs: 1_767_225_600_000, Impressions: 20_000, ImpressionsPerSec: 20_000,
		Partitions: 4, CTR: 0.05, MeanClickDelayMs: 3_000, ClickWindowMs: 600_000,
		BatchMaxEventSpanMs: 2_000, RepeatClickProb: 0.05, DupSendProb: 0.05,
		LateImpressionProb: 0.05, LateImpressionDelayMs: 15_000, HeartbeatIntervalMs: 200,
		Campaigns: []Campaign{{ID: 1, CPCMicros: 250_000, Weight: 3}, {ID: 2, CPCMicros: 50_000, Weight: 1}},
	}
}

func collect(t *testing.T, p DatasetParams) []Record {
	t.Helper()
	var out []Record
	if err := GenerateDataset(p, func(r Record) error { out = append(out, r); return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}

func digest(rs []Record) [32]byte {
	h := sha256.New()
	for _, r := range rs {
		h.Write([]byte(r.Topic))
		h.Write([]byte{byte(r.Partition)})
		h.Write(r.Key)
		h.Write(r.Value)
	}
	var d [32]byte
	copy(d[:], h.Sum(nil))
	return d
}

func TestDatasetIsDeterministicGivenSeed(t *testing.T) {
	p := testParams()
	a, b := collect(t, p), collect(t, p)
	if digest(a) != digest(b) {
		t.Fatal("same seed produced different datasets")
	}
	p.Seed = 8
	if digest(collect(t, p)) == digest(a) {
		t.Fatal("different seeds produced the same dataset")
	}
}

func TestDatasetShape(t *testing.T) {
	p := testParams()
	recs := collect(t, p)
	impPart := map[string]int32{}
	var lastData int64
	clicks := 0
	type tp struct {
		topic string
		part  int32
	}
	lastTwo := map[tp][]int64{} // final two heartbeat times per topic-partition
	lastHb := map[tp]int64{}
	for _, r := range recs {
		var env scpb.Envelope
		if err := proto.Unmarshal(r.Value, &env); err != nil {
			t.Fatal(err)
		}
		if env.GetEventTimeMs() != r.EventMs {
			t.Fatalf("event time mismatch")
		}
		k := tp{r.Topic, r.Partition}
		switch pl := env.Payload.(type) {
		case *scpb.Envelope_Impression:
			if r.Topic != topicImpressions || len(pl.Impression.ImpressionId) != 16 {
				t.Fatalf("bad impression record")
			}
			if partitionFor(pl.Impression.ImpressionId, p.Partitions) != r.Partition {
				t.Fatalf("impression on the wrong partition")
			}
			impPart[string(pl.Impression.ImpressionId)] = r.Partition
			lastData = max(lastData, r.EventMs)
		case *scpb.Envelope_Click:
			clicks++
			if r.Topic != topicClicks {
				t.Fatalf("click on %s", r.Topic)
			}
			// Co-partitioned with its impression (HANDOFF.md 3.2).
			if partitionFor(pl.Click.ImpressionId, p.Partitions) != r.Partition {
				t.Fatalf("click not on its impression's partition")
			}
			lastData = max(lastData, r.EventMs)
		case *scpb.Envelope_Heartbeat:
			if len(r.Key) != 0 {
				t.Fatalf("heartbeat with a key")
			}
			if r.EventMs < lastHb[k] {
				t.Fatalf("heartbeats went backwards on %v", k)
			}
			lastHb[k] = r.EventMs
			lastTwo[k] = append(lastTwo[k], r.EventMs)
			if len(lastTwo[k]) > 2 {
				lastTwo[k] = lastTwo[k][1:]
			}
		}
	}
	if clicks == 0 || len(impPart) != p.Impressions {
		t.Fatalf("got %d impressions, %d clicks", len(impPart), clicks)
	}
	// Each topic-partition ends: terminal heartbeat, then the sentinel.
	if len(lastTwo) != 2*p.Partitions {
		t.Fatalf("heartbeats on %d topic-partitions", len(lastTwo))
	}
	// last_time is the latest event time before the terminal heartbeats:
	// data or a regular heartbeat (so heartbeats never go backwards).
	final := map[tp]int{}
	var lastTime int64
	for i := len(recs) - 1; i >= 0; i-- {
		k := tp{recs[i].Topic, recs[i].Partition}
		if final[k] < 2 {
			final[k]++
			continue
		}
		lastTime = max(lastTime, recs[i].EventMs)
	}
	if lastTime < lastData {
		t.Fatalf("last_time %d before the last data record %d", lastTime, lastData)
	}
	terminal := lastTime + p.ClickWindowMs + 60_000
	for k, v := range lastTwo {
		if v[0] != terminal || v[1] != terminal+p.BatchMaxEventSpanMs+1_000 {
			t.Fatalf("%v ends with %v, want [%d %d]", k, v, terminal, terminal+p.BatchMaxEventSpanMs+1_000)
		}
	}
	// The last two records of every topic-partition are those heartbeats.
	seen := map[tp]int{}
	for i := len(recs) - 1; i >= 0; i-- {
		k := tp{recs[i].Topic, recs[i].Partition}
		if seen[k] < 2 && recs[i].Kind != "heartbeat" {
			t.Fatalf("%v: data after its terminal heartbeat", k)
		}
		seen[k]++
	}
}

func TestLoadCampaigns(t *testing.T) {
	cs, err := loadCampaigns("campaigns.yaml")
	if err != nil || len(cs) == 0 {
		t.Fatalf("campaigns.yaml: %v", err)
	}
	bad := filepath.Join(t.TempDir(), "c.yaml")
	os.WriteFile(bad, []byte("campaigns:\n  - {id: 1, cpc_micros: 1, weight: 1, typo: 3}\n"), 0o644)
	if _, err := loadCampaigns(bad); err == nil {
		t.Fatal("unknown field accepted")
	}
}
