package main

import (
	"testing"
	"time"

	"streamcombiner/reconcile/check"
)

func rec(id string, campaign, cost int64, at time.Time) check.Record {
	return check.Record{Status: "BILLABLE", ClickID: id, CampaignID: campaign, CostMicros: cost, ClickTimeMs: at.UnixMilli()}
}

func TestPlan(t *testing.T) {
	d1 := time.Date(2026, 12, 18, 23, 0, 0, 0, time.UTC)
	d2 := d1.Add(2 * time.Hour)
	files := map[int32][]check.File{
		0: {{BatchSeq: 3, Records: []check.Record{rec("a", 1, 10, d1)}},
			{BatchSeq: 7, Records: []check.Record{rec("b", 1, 5, d1), rec("c", 2, 1, d2)}}},
		1: {{BatchSeq: 2, Records: []check.Record{{Status: "UNJOINED"}}}},
	}
	// p0's batch 7 was dropped: it has spend on both days.
	old := map[int32]int64{0: 3}
	if _, err := MakePlan(files, old, []string{"2026-12-18"}); err == nil {
		t.Fatal("rebuilding one day must refuse while batch 7 has spend on the next")
	}
	p, err := MakePlan(files, old, []string{"2026-12-18", "2026-12-19"})
	if err != nil {
		t.Fatal(err)
	}
	if p.Spend["2026-12-18"][1] != 15 || p.Spend["2026-12-19"][2] != 1 {
		t.Fatalf("spend %+v", p.Spend)
	}
	if p.Applied[0] != 7 || p.Applied[1] != 2 {
		t.Fatalf("applied %+v", p.Applied)
	}
	// Spend already applied on another day is fine to leave alone.
	if _, err := MakePlan(files, map[int32]int64{0: 7}, []string{"2026-12-18"}); err != nil {
		t.Fatal(err)
	}
	if _, err := MakePlan(files, map[int32]int64{0: 9}, []string{"2026-12-18"}); err == nil {
		t.Fatal("an applied mark past the last file must refuse")
	}
}
