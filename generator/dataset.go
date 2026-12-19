package main

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"math/rand/v2"

	"google.golang.org/protobuf/proto"

	"streamcombiner/gen/go/scpb"
)

// Topic names (HANDOFF.md 3.2).
const (
	topicImpressions = "impressions"
	topicClicks      = "clicks"
)

// DatasetParams are the dataset-mode knobs (HANDOFF.md 7.1 and 7.2).
type DatasetParams struct {
	Seed                  uint64
	StartMs               int64 // event clock start; default now - 24h
	Impressions           int
	ImpressionsPerSec     int
	Partitions            int
	CTR                   float64
	MeanClickDelayMs      float64
	ClickWindowMs         int64 // W: caps click delay; terminal heartbeat
	BatchMaxEventSpanMs   int64 // T: sentinel heartbeat
	RepeatClickProb       float64
	DupSendProb           float64
	LateImpressionProb    float64
	LateImpressionDelayMs int64
	ClockSkewMs           int64
	HeartbeatIntervalMs   int64
	Campaigns             []Campaign
}

func (p DatasetParams) validate() error {
	switch {
	case p.Impressions <= 0, p.ImpressionsPerSec <= 0, p.Partitions <= 0,
		p.HeartbeatIntervalMs <= 0, p.ClickWindowMs <= 0,
		p.BatchMaxEventSpanMs <= 0, p.MeanClickDelayMs <= 0,
		len(p.Campaigns) == 0:
		return fmt.Errorf("invalid dataset parameters: %+v", p)
	}
	for _, x := range []float64{p.CTR, p.RepeatClickProb, p.DupSendProb, p.LateImpressionProb} {
		if x < 0 || x > 1 {
			return fmt.Errorf("probability out of range: %v", x)
		}
	}
	return nil
}

// Record is one Kafka record to produce, in production order.
type Record struct {
	Topic     string
	Partition int32
	Key       []byte // impression id; nil for heartbeats
	Value     []byte // serialized Envelope
	EventMs   int64
	Kind      string // "impression", "click", "heartbeat"
	Future    bool   // live: stamped 1 year ahead (future_ts_prob)
}

// pending is a record waiting for its delivery time, or a heartbeat tick.
type pending struct {
	deliveryMs int64
	seq        int64
	tick       bool
	rec        Record
}

type pendingHeap []pending

func (h pendingHeap) Len() int { return len(h) }
func (h pendingHeap) Less(i, j int) bool {
	if h[i].deliveryMs != h[j].deliveryMs {
		return h[i].deliveryMs < h[j].deliveryMs
	}
	return h[i].seq < h[j].seq
}
func (h pendingHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *pendingHeap) Push(x any)   { *h = append(*h, x.(pending)) }
func (h *pendingHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// GenerateDataset emits a deterministic dataset (a pure function of p) in
// production order: nondecreasing delivery time, ties in creation order.
//
// Every partition of each topic gets heartbeats every HeartbeatIntervalMs of
// the event clock, then, after all data, a terminal heartbeat at
// last_time + W + 60 s that flushes everything, and a sentinel heartbeat at
// terminal + T + 1 s so the batch holding that flush is cut (HANDOFF.md 7.1,
// docs/DECISIONS.md D-021).
func GenerateDataset(p DatasetParams, emit func(Record) error) error {
	if err := p.validate(); err != nil {
		return err
	}
	rng := rand.New(rand.NewPCG(p.Seed, p.Seed^0x5c0ffee))
	totalWeight := 0
	for _, c := range p.Campaigns {
		totalWeight += c.Weight
	}
	var (
		h        pendingHeap
		seq      int64
		lastMs   int64 // max event time of any data record or heartbeat
		inFlight int   // non-tick entries in h
	)
	push := func(x pending) {
		x.seq = seq
		seq++
		if !x.tick {
			inFlight++
		}
		heap.Push(&h, x)
	}
	newID := func() []byte {
		b := make([]byte, 16)
		binary.BigEndian.PutUint64(b[:8], rng.Uint64())
		binary.BigEndian.PutUint64(b[8:], rng.Uint64())
		return b
	}
	heartbeats := func(atMs int64) error {
		for _, topic := range []string{topicImpressions, topicClicks} {
			for part := 0; part < p.Partitions; part++ {
				env := &scpb.Envelope{EventTimeMs: atMs,
					Payload: &scpb.Envelope_Heartbeat{Heartbeat: &scpb.Heartbeat{}}}
				v, err := proto.Marshal(env)
				if err != nil {
					return err
				}
				if err := emit(Record{Topic: topic, Partition: int32(part), Value: v,
					EventMs: atMs, Kind: "heartbeat"}); err != nil {
					return err
				}
			}
		}
		return nil
	}
	// Emits everything due at or before nowMs. Ticks re-arm themselves while
	// data is still pending or the impression loop is running.
	drain := func(nowMs int64, generating bool) error {
		for h.Len() > 0 && h[0].deliveryMs <= nowMs {
			x := heap.Pop(&h).(pending)
			if x.tick {
				if err := heartbeats(x.deliveryMs); err != nil {
					return err
				}
				lastMs = max(lastMs, x.deliveryMs)
				if generating || inFlight > 0 {
					push(pending{deliveryMs: x.deliveryMs + p.HeartbeatIntervalMs, tick: true})
				}
				continue
			}
			inFlight--
			lastMs = max(lastMs, x.rec.EventMs)
			if err := emit(x.rec); err != nil {
				return err
			}
		}
		return nil
	}

	push(pending{deliveryMs: p.StartMs, tick: true})
	for i := 0; i < p.Impressions; i++ {
		t := p.StartMs + int64(i)*1000/int64(p.ImpressionsPerSec)
		impID := newID()
		part := partitionFor(impID, p.Partitions)
		w := rng.IntN(totalWeight)
		camp := p.Campaigns[0]
		for _, c := range p.Campaigns {
			if w < c.Weight {
				camp = c
				break
			}
			w -= c.Weight
		}
		imp := &scpb.Envelope{EventTimeMs: t, Payload: &scpb.Envelope_Impression{
			Impression: &scpb.Impression{ImpressionId: impID, CampaignId: camp.ID,
				AdId: camp.ID*100 + int64(rng.IntN(10)), CpcMicros: camp.CPCMicros}}}
		v, err := proto.Marshal(imp)
		if err != nil {
			return err
		}
		delivery := t
		if rng.Float64() < p.LateImpressionProb {
			delivery += p.LateImpressionDelayMs // its clicks may arrive first
		}
		push(pending{deliveryMs: delivery, rec: Record{Topic: topicImpressions,
			Partition: part, Key: impID, Value: v, EventMs: t, Kind: "impression"}})

		if rng.Float64() < p.CTR {
			n := 1
			if rng.Float64() < p.RepeatClickProb {
				n = 2
			}
			for k := 0; k < n; k++ {
				delay := min(int64(rng.ExpFloat64()*p.MeanClickDelayMs), p.ClickWindowMs)
				c := t + delay + p.ClockSkewMs
				clk := &scpb.Envelope{EventTimeMs: c, Payload: &scpb.Envelope_Click{
					Click: &scpb.Click{ClickId: newID(), ImpressionId: impID, ImpressionTimeMs: t}}}
				cv, err := proto.Marshal(clk)
				if err != nil {
					return err
				}
				rec := Record{Topic: topicClicks, Partition: part, Key: impID, Value: cv,
					EventMs: c, Kind: "click"}
				push(pending{deliveryMs: max(c, t), rec: rec})
				if rng.Float64() < p.DupSendProb {
					push(pending{deliveryMs: max(c, t), rec: rec}) // same record twice
				}
			}
		}
		if err := drain(t, true); err != nil {
			return err
		}
	}
	for h.Len() > 0 {
		if err := drain(h[0].deliveryMs, false); err != nil {
			return err
		}
	}
	terminal := lastMs + p.ClickWindowMs + 60_000
	if err := heartbeats(terminal); err != nil {
		return err
	}
	return heartbeats(terminal + p.BatchMaxEventSpanMs + 1_000)
}
