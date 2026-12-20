package check

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// athenaRows computes, in Go, what the three queries return for files
// (keys and summaries as the S3 path sees them), following the SQL.
func athenaRows(files map[int32][]File) (fileRows, spendRows, repeatedRows [][]*string) {
	s := func(v any) *string { x := fmt.Sprint(v); return &x }
	billable := map[string]int{}
	for _, fs := range files {
		for _, f := range fs {
			path := "s3://bucket/" + f.Key
			c := statusCounts(f.Records)
			m := f.Summary
			fileRows = append(fileRows, []*string{s(path), s(1), s(len(f.Records)),
				s(c.Billable), s(c.NonBillable), s(c.Unjoined), s(c.Invalid), s(c.Quarantined),
				s(m.BatchSeq), s(m.CoverStartImpOffset), s(m.CoverStartClickOffset),
				s(m.EndImpOffset), s(m.EndClickOffset), s(m.InImpressions), s(m.InClicks),
				s(m.InHeartbeats), s(m.InQuarantined), s(m.Billable), s(m.NonBillable),
				s(m.Unjoined), s(m.Invalid), s(m.Quarantined), s(m.PendingClicks)})
			type group struct{ day, campaign int64 }
			sum := map[group]int64{}
			for _, r := range f.Records {
				if r.Status == "BILLABLE" {
					billable[r.ClickID]++
					sum[group{r.ClickTimeMs / 86_400_000, r.CampaignID}] += r.CostMicros
				}
			}
			for g, v := range sum {
				spendRows = append(spendRows, []*string{s(path), s(g.day), s(g.campaign), s(v)})
			}
		}
	}
	for id, n := range billable {
		if n > 1 {
			repeatedRows = append(repeatedRows, []*string{s(id), s(n)})
		}
	}
	return
}

// keyed gives each file the key the worker would write.
func keyed(files map[int32][]File) map[int32][]File {
	for p, fs := range files {
		for i := range fs {
			fs[i].Key = fmt.Sprintf("R/output/v2/p%03d/b%010d_i%d_c%d.jsonl", p, fs[i].BatchSeq,
				fs[i].Summary.CoverStartImpOffset, fs[i].Summary.CoverStartClickOffset)
		}
	}
	return files
}

// The Athena path yields the same facts, and so the same result, as the S3
// path, for clean and broken runs.
func TestAthenaFactsMatchS3Facts(t *testing.T) {
	files, snap := clean()
	files = keyed(files)
	// A duplicate billable click across partitions, an unknown status and a
	// second campaign-day group make every column matter.
	files[1] = append(files[1], file(1, 1, 1, 3, 0, bill("a", 1, 100), Record{Status: "WHAT", ClickID: "z"}))
	files[1][1].Records[0].ClickTimeMs += 86_400_000
	files = keyed(files)

	want := FactsOf(files)
	got, err := factsFromRows(athenaRows(files))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("athena facts\n%+v\nwant\n%+v", got, want)
	}
	a, b := EvaluateFacts(got, snap, opts()), Evaluate(files, snap, opts())
	if !reflect.DeepEqual(a, b) || a.DuplicateBillable != 1 || a.ConservationMismatch == 0 {
		t.Fatalf("results differ or miss the faults:\n%+v\n%+v", a, b)
	}
}

func TestAthenaRowsRejectMalformedFiles(t *testing.T) {
	files, _ := clean()
	rows, spend, rep := athenaRows(keyed(files))
	set := func(v string) *string { return &v }

	two := append([]*string{}, rows[0]...)
	two[1] = set("2")
	if _, err := factsFromRows([][]*string{two}, spend, rep); err == nil ||
		!strings.Contains(err.Error(), "BATCH_SUMMARY") {
		t.Fatalf("two summaries: %v", err)
	}
	null := append([]*string{}, rows[0]...)
	null[22] = nil
	if _, err := factsFromRows([][]*string{null}, spend, rep); err == nil {
		t.Fatal("a NULL summary field must fail")
	}
	// Spend for a file the files query did not see is ignored (written
	// between the queries, so not yet applied).
	extra := []*string{set("s3://bucket/R/output/v2/p000/b0000000009_i9_c9.jsonl"), set("1"), set("1"), set("5")}
	f, err := factsFromRows(rows, append(spend, extra), rep)
	if err != nil || len(f.Files[0]) != 2 {
		t.Fatalf("late spend row: %v %+v", err, f)
	}
	if f.Files[0][1].BatchSeq != 4 || f.Files[0][1].Key != "R/output/v2/p000/b0000000004_i3_c3.jsonl" {
		t.Fatalf("key or order: %+v", f.Files[0])
	}
}
