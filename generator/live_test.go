package main

import (
	"container/heap"
	"reflect"
	"testing"
)

func TestOverBudget(t *testing.T) {
	got := overBudget(
		map[string]string{"1": "100", "2": "100", "3": "0", "4": "x"},
		map[string]string{"1": "100", "2": "99", "4": "1000"},
	)
	want := map[int64]bool{1: true, 3: true} // spend >= budget; no budget = never
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func testLive(t *testing.T, k Knobs) *Live {
	t.Helper()
	cs := []Campaign{{ID: 1, CPCMicros: 1, Weight: 1}, {ID: 2, CPCMicros: 1, Weight: 1}}
	g, err := NewLive(4, 600_000, cs, k)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func baseKnobs() Knobs {
	return Knobs{ImpressionsPerSec: 100, CTR: 0.5, MeanClickDelayMs: 1000, HeartbeatIntervalMs: 200}
}

func TestExcludedCampaignsAreNotServed(t *testing.T) {
	g := testLive(t, baseKnobs())
	for i := 0; i < 200; i++ {
		g.impression(1_000, baseKnobs(), map[int64]bool{2: true})
	}
	s := g.Stats()
	if s.ImpressionsByCampaign[2] != 0 || s.ImpressionsByCampaign[1] != 200 {
		t.Fatalf("served %v", s.ImpressionsByCampaign)
	}
	g.impression(1_000, baseKnobs(), map[int64]bool{1: true, 2: true})
	if g.Stats().Suppressed != 1 {
		t.Fatal("an impression was served with every campaign excluded")
	}
}

func TestPausedPartitionIsHeldThenReleasedInOrder(t *testing.T) {
	k := baseKnobs()
	k.PausePartition = &TopicPartition{Topic: topicClicks, Partition: 2}
	g := testLive(t, k)
	var out []Record
	produce := func(r Record) { out = append(out, r) }
	g.heartbeats(1_000, k, produce)
	g.heartbeats(1_200, k, produce)
	for _, r := range out {
		if r.Topic == topicClicks && r.Partition == 2 {
			t.Fatal("produced to the paused topic-partition")
		}
	}
	if len(out) != 2*(2*4-1) || g.Stats().Held != 2 {
		t.Fatalf("produced %d, held %d", len(out), g.Stats().Held)
	}
	out = nil
	k.PausePartition = nil
	g.release(k, produce)
	if len(out) != 2 || out[0].EventMs != 1_000 || out[1].EventMs != 1_200 || g.Stats().Held != 0 {
		t.Fatalf("released %+v", out)
	}
}

func TestKnobsValidation(t *testing.T) {
	k := baseKnobs()
	if err := k.validate(4); err != nil {
		t.Fatal(err)
	}
	bad := []func(*Knobs){
		func(k *Knobs) { k.CTR = 1.5 },
		func(k *Knobs) { k.HeartbeatIntervalMs = 0 },
		func(k *Knobs) { k.PausePartition = &TopicPartition{Topic: "x", Partition: 0} },
		func(k *Knobs) { k.PausePartition = &TopicPartition{Topic: topicClicks, Partition: 4} },
	}
	for i, f := range bad {
		k := baseKnobs()
		f(&k)
		if k.validate(4) == nil {
			t.Errorf("case %d accepted", i)
		}
	}
}

func TestFutureStamps(t *testing.T) {
	k := baseKnobs()
	k.FutureTsProb = 1
	g := testLive(t, k)
	if got, future := g.stamp(5, k); got != 5+futureTsOffsetMs || !future {
		t.Fatalf("stamp = %d, %v", got, future)
	}
	// Every sent copy is counted, by kind.
	var sent []Record
	for i := 0; i < 50; i++ {
		g.impression(1_000, k, nil)
	}
	for g.h.Len() > 0 {
		g.emit(heap.Pop(&g.h).(pending).rec, k, func(r Record) { sent = append(sent, r) })
	}
	var imps, clicks int64
	for _, r := range sent {
		if !r.Future {
			t.Fatal("a record escaped future stamping at probability 1")
		}
		if r.Kind == "impression" {
			imps++
		} else {
			clicks++
		}
	}
	s := g.Stats()
	if s.FutureImpressions != imps || s.FutureClicks != clicks || imps != 50 {
		t.Fatalf("stats %d/%d, sent %d/%d", s.FutureImpressions, s.FutureClicks, imps, clicks)
	}
}
