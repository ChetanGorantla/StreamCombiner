package main

import (
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"streamcombiner/gen/go/scpb"
)

// TopicPartition names one partition of one topic.
type TopicPartition struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
}

// Knobs are the live traffic model (HANDOFF.md 7.2), changeable at runtime
// through POST /knobs.
type Knobs struct {
	ImpressionsPerSec     int             `json:"impressions_per_sec"`
	CTR                   float64         `json:"ctr"`
	MeanClickDelayMs      float64         `json:"click_delay_mean_ms"`
	RepeatClickProb       float64         `json:"repeat_click_prob"`
	DupSendProb           float64         `json:"dup_send_prob"`
	LateImpressionProb    float64         `json:"late_impression_prob"`
	LateImpressionDelayMs int64           `json:"late_impression_delay_ms"`
	ClockSkewMs           int64           `json:"clock_skew_ms"`
	FutureTsProb          float64         `json:"future_ts_prob"`
	HeartbeatIntervalMs   int64           `json:"heartbeat_interval_ms"`
	PausePartition        *TopicPartition `json:"pause_partition"` // null = none
}

func (k Knobs) validate(partitions int) error {
	if k.ImpressionsPerSec < 0 || k.MeanClickDelayMs <= 0 || k.HeartbeatIntervalMs <= 0 ||
		k.LateImpressionDelayMs < 0 {
		return fmt.Errorf("invalid knobs: %+v", k)
	}
	for _, x := range []float64{k.CTR, k.RepeatClickProb, k.DupSendProb, k.LateImpressionProb, k.FutureTsProb} {
		if x < 0 || x > 1 {
			return fmt.Errorf("probability out of range: %v", x)
		}
	}
	if tp := k.PausePartition; tp != nil {
		if (tp.Topic != topicImpressions && tp.Topic != topicClicks) ||
			tp.Partition < 0 || int(tp.Partition) >= partitions {
			return fmt.Errorf("invalid pause_partition %+v", *tp)
		}
	}
	return nil
}

const futureTsOffsetMs = 365 * 24 * 3600 * 1000 // "stamped 1 year ahead"

// Live generates traffic on the wall clock (HANDOFF.md 7.1 live mode).
type Live struct {
	partitions int
	windowMs   int64 // W: caps click delay
	campaigns  []Campaign

	mu       sync.Mutex
	knobs    Knobs
	excluded map[int64]bool // from the ad server
	stats    LiveStats

	// Run's goroutine only.
	rng  *rand.Rand
	h    pendingHeap
	seq  int64
	held map[TopicPartition][]Record // paused topic-partition backlog
}

// LiveStats is what GET /stats reports.
type LiveStats struct {
	ImpressionsByCampaign map[int64]int64 `json:"impressions_by_campaign"`
	Clicks                int64           `json:"clicks"`
	Suppressed            int64           `json:"suppressed"` // impressions not served: every campaign excluded
	Excluded              []int64         `json:"excluded"`
	Held                  int             `json:"held"` // records held for a paused partition
	// Records sent stamped 1 year ahead (future_ts_prob), duplicate sends
	// included: each copy is quarantined.
	FutureImpressions int64 `json:"future_impressions"`
	FutureClicks      int64 `json:"future_clicks"`
}

func NewLive(partitions int, windowMs int64, campaigns []Campaign, k Knobs) (*Live, error) {
	if err := k.validate(partitions); err != nil {
		return nil, err
	}
	return &Live{
		partitions: partitions,
		windowMs:   windowMs,
		campaigns:  campaigns,
		knobs:      k,
		excluded:   map[int64]bool{},
		stats:      LiveStats{ImpressionsByCampaign: map[int64]int64{}},
		rng:        rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0x5c0ffee)),
		held:       map[TopicPartition][]Record{},
	}, nil
}

func (g *Live) Knobs() Knobs {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.knobs
}

func (g *Live) SetKnobs(k Knobs) error {
	if err := k.validate(g.partitions); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.knobs = k
	return nil
}

// SetExcluded replaces the set of campaigns not to serve.
func (g *Live) SetExcluded(ex map[int64]bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.excluded = ex
}

func (g *Live) Stats() LiveStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.stats
	s.ImpressionsByCampaign = map[int64]int64{}
	for k, v := range g.stats.ImpressionsByCampaign {
		s.ImpressionsByCampaign[k] = v
	}
	s.Excluded = nil
	for id := range g.excluded {
		s.Excluded = append(s.Excluded, id)
	}
	return s
}

// Run generates until ctx is done, handing records to produce in order.
func (g *Live) Run(ctx context.Context, produce func(Record)) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	last := time.Now()
	var owed float64
	var nextHb int64
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			g.mu.Lock()
			k := g.knobs
			excluded := g.excluded
			g.mu.Unlock()
			nowMs := now.UnixMilli()
			g.release(k, produce)
			owed += float64(k.ImpressionsPerSec) * now.Sub(last).Seconds()
			last = now
			n := int(owed)
			owed -= float64(n)
			for i := 0; i < n; i++ {
				g.impression(nowMs, k, excluded)
			}
			for g.h.Len() > 0 && g.h[0].deliveryMs <= nowMs {
				g.emit(heap.Pop(&g.h).(pending).rec, k, produce)
			}
			if nowMs >= nextHb {
				g.heartbeats(nowMs, k, produce)
				nextHb = nowMs + k.HeartbeatIntervalMs
			}
		}
	}
}

func (g *Live) newID() []byte {
	b := make([]byte, 16)
	binary.BigEndian.PutUint64(b[:8], g.rng.Uint64())
	binary.BigEndian.PutUint64(b[8:], g.rng.Uint64())
	return b
}

func (g *Live) push(deliveryMs int64, r Record) {
	heap.Push(&g.h, pending{deliveryMs: deliveryMs, seq: g.seq, rec: r})
	g.seq++
}

func (g *Live) stamp(t int64, k Knobs) (int64, bool) {
	if k.FutureTsProb > 0 && g.rng.Float64() < k.FutureTsProb {
		return t + futureTsOffsetMs, true
	}
	return t, false
}

func (g *Live) impression(t int64, k Knobs, excluded map[int64]bool) {
	total := 0
	for _, c := range g.campaigns {
		if !excluded[c.ID] {
			total += c.Weight
		}
	}
	if total == 0 {
		g.mu.Lock()
		g.stats.Suppressed++
		g.mu.Unlock()
		return
	}
	w := g.rng.IntN(total)
	var camp Campaign
	for _, c := range g.campaigns {
		if excluded[c.ID] {
			continue
		}
		if w < c.Weight {
			camp = c
			break
		}
		w -= c.Weight
	}
	impID := g.newID()
	part := partitionFor(impID, g.partitions)
	impTime, impFuture := g.stamp(t, k)
	v, _ := proto.Marshal(&scpb.Envelope{EventTimeMs: impTime, Payload: &scpb.Envelope_Impression{
		Impression: &scpb.Impression{ImpressionId: impID, CampaignId: camp.ID,
			AdId: camp.ID*100 + int64(g.rng.IntN(10)), CpcMicros: camp.CPCMicros}}})
	delivery := t
	if g.rng.Float64() < k.LateImpressionProb {
		delivery += k.LateImpressionDelayMs
	}
	g.push(delivery, Record{Topic: topicImpressions, Partition: part, Key: impID, Value: v,
		EventMs: t, Kind: "impression", Future: impFuture})
	clicks := 0
	if g.rng.Float64() < k.CTR {
		n := 1
		if g.rng.Float64() < k.RepeatClickProb {
			n = 2
		}
		for i := 0; i < n; i++ {
			c := t + min(int64(g.rng.ExpFloat64()*k.MeanClickDelayMs), g.windowMs) + k.ClockSkewMs
			clickTime, clickFuture := g.stamp(c, k)
			cv, _ := proto.Marshal(&scpb.Envelope{EventTimeMs: clickTime, Payload: &scpb.Envelope_Click{
				Click: &scpb.Click{ClickId: g.newID(), ImpressionId: impID, ImpressionTimeMs: t}}})
			r := Record{Topic: topicClicks, Partition: part, Key: impID, Value: cv, EventMs: c, Kind: "click",
				Future: clickFuture}
			g.push(max(c, t), r)
			clicks++
			if g.rng.Float64() < k.DupSendProb {
				g.push(max(c, t), r)
			}
		}
	}
	g.mu.Lock()
	g.stats.ImpressionsByCampaign[camp.ID]++
	g.stats.Clicks += int64(clicks)
	g.mu.Unlock()
}

func (g *Live) heartbeats(t int64, k Knobs, produce func(Record)) {
	v, _ := proto.Marshal(&scpb.Envelope{EventTimeMs: t,
		Payload: &scpb.Envelope_Heartbeat{Heartbeat: &scpb.Heartbeat{}}})
	for _, topic := range []string{topicImpressions, topicClicks} {
		for p := 0; p < g.partitions; p++ {
			g.emit(Record{Topic: topic, Partition: int32(p), Value: v, EventMs: t, Kind: "heartbeat"}, k, produce)
		}
	}
}

// emit produces r, or holds it while its topic-partition is paused (a stuck
// producer: nothing is lost, and order is kept when it resumes).
func (g *Live) emit(r Record, k Knobs, produce func(Record)) {
	tp := TopicPartition{r.Topic, r.Partition}
	if k.PausePartition != nil && *k.PausePartition == tp {
		g.held[tp] = append(g.held[tp], r)
		g.mu.Lock()
		g.stats.Held++
		g.mu.Unlock()
		return
	}
	g.send(r, produce)
}

func (g *Live) send(r Record, produce func(Record)) {
	if r.Future {
		g.mu.Lock()
		if r.Kind == "impression" {
			g.stats.FutureImpressions++
		} else {
			g.stats.FutureClicks++
		}
		g.mu.Unlock()
	}
	produce(r)
}

// release sends the backlog of topic-partitions that are no longer paused.
func (g *Live) release(k Knobs, produce func(Record)) {
	for tp, rs := range g.held {
		if k.PausePartition != nil && *k.PausePartition == tp {
			continue
		}
		for _, r := range rs {
			g.send(r, produce)
		}
		delete(g.held, tp)
		g.mu.Lock()
		g.stats.Held -= len(rs)
		g.mu.Unlock()
	}
}
