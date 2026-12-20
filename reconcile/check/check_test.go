package check

import (
	"os"
	"strings"
	"testing"
	"time"
)

const day = "2026-12-18"

var dayMs = time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC).UnixMilli()

func bill(id string, campaign, cost int64) Record {
	return Record{Status: "BILLABLE", ClickID: id, CampaignID: campaign, CostMicros: cost, ClickTimeMs: dayMs}
}

// file builds a consistent file covering [from, to) click offsets, with
// imp offsets equal to click offsets for simplicity.
func file(p int32, seq, from, to, pending int64, recs ...Record) File {
	f := File{Key: "k", Partition: p, BatchSeq: seq, Records: recs}
	f.Summary = Summary{Partition: p, BatchSeq: seq,
		CoverStartImpOffset: from, CoverStartClickOffset: from,
		EndImpOffset: to, EndClickOffset: to, InClicks: to - from, PendingClicks: pending}
	for _, r := range recs {
		switch r.Status {
		case "BILLABLE":
			f.Summary.Billable++
		case "UNJOINED":
			f.Summary.Unjoined++
		}
	}
	return f
}

func opts() Options {
	return Options{LatenessMs: 5000, GraceMs: 10000, Now: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)}
}

func clean() (map[int32][]File, RedisSnapshot) {
	files := map[int32][]File{
		0: {
			// 3 clicks in: 2 out, 1 parked.
			file(0, 0, 0, 3, 1, bill("a", 1, 100), Record{Status: "UNJOINED", ClickID: "b"}),
			// 1 more click in; the parked one and it come out.
			file(0, 4, 3, 4, 0, bill("c", 1, 50), bill("d", 2, 70)),
		},
		1: {file(1, 0, 0, 1, 0, bill("e", 2, 30))},
	}
	snap := RedisSnapshot{
		Spend:   Spend{day: {1: 150, 2: 100}},
		Applied: map[int32]int64{0: 4, 1: 0},
	}
	return files, snap
}

func TestCleanRun(t *testing.T) {
	files, snap := clean()
	r := Evaluate(files, snap, opts())
	if !r.Clean() || r.Files != 3 || r.UnappliedFiles != 0 {
		t.Fatalf("want clean, got %+v", r)
	}
}

func TestDuplicateBillable(t *testing.T) {
	files, snap := clean()
	files[1][0].Records[0].ClickID = "a"
	if r := Evaluate(files, snap, opts()); r.DuplicateBillable != 1 {
		t.Fatalf("want 1 duplicate, got %+v", r)
	}
}

func TestConservationGapAndLostClick(t *testing.T) {
	files, snap := clean()
	files[0][1].Summary.CoverStartClickOffset = 2 // gap in coverage
	if r := Evaluate(files, snap, opts()); r.ConservationMismatch == 0 {
		t.Fatalf("offset gap not caught: %+v", r)
	}
	files, snap = clean()
	files[0][0].Summary.PendingClicks = 0 // a click consumed but never output
	if r := Evaluate(files, snap, opts()); r.ConservationMismatch == 0 {
		t.Fatalf("lost click not caught: %+v", r)
	}
	files, snap = clean()
	files[1][0].Summary.Billable = 2 // summary disagrees with records
	if r := Evaluate(files, snap, opts()); r.ConservationMismatch == 0 {
		t.Fatalf("bad counts not caught: %+v", r)
	}
}

func TestSpendDriftAndInFlight(t *testing.T) {
	files, snap := clean()
	snap.Spend[day][2] = 60 // a dropped update
	if r := Evaluate(files, snap, opts()); r.SpendDriftMicros != 40 {
		t.Fatalf("want drift 40, got %+v", r)
	}
	// p0's last batch is PUT but its Redis update is in flight: not drift.
	files, snap = clean()
	snap.Applied[0] = 0
	snap.Spend[day] = map[int64]int64{1: 100, 2: 30}
	r := Evaluate(files, snap, opts())
	if !r.Clean() || r.UnappliedFiles != 1 {
		t.Fatalf("in-flight batch: %+v", r)
	}
}

func TestDaySkippedRightAfterMidnight(t *testing.T) {
	files, snap := clean()
	snap.Spend[day][2] = 0
	o := opts()
	o.Now = time.Date(2026, 12, 18, 0, 0, 10, 0, time.UTC) // < L + G
	r := Evaluate(files, snap, o)
	if r.SpendDriftMicros != 0 || len(r.SkippedDays) != 1 {
		t.Fatalf("want day skipped, got %+v", r)
	}
}

// The decoder reads the encoder's golden file.
func TestParseGoldenFile(t *testing.T) {
	body, err := os.ReadFile("../../joiner/tests/golden/batch_p007_b0000001234.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	var f File
	if err := ParseFile(body, &f); err != nil {
		t.Fatal(err)
	}
	s := f.Summary
	if s.Partition != 7 || s.BatchSeq != 1234 || s.InClicks != 6 || s.PendingClicks != 3 ||
		len(f.Records) != int(s.Outputs()) ||
		!countsMatch(FactsOf(map[int32][]File{7: {f}}).Files[7][0]) {
		t.Fatalf("golden summary %+v, %d records", s, len(f.Records))
	}
	if err := parseKey("R/output/v2/p007/b0000001234_i81204_c40118.jsonl", &f); err != nil ||
		f.Partition != 7 || f.BatchSeq != 1234 {
		t.Fatalf("parseKey: %v %+v", err, f)
	}
	if err := ParseFile([]byte(strings.Split(string(body), "\n")[0]+"\n"), &f); err == nil {
		t.Fatal("a file without a summary must not parse")
	}
}
