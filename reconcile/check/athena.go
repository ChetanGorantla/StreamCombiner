package check

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	"github.com/aws/aws-sdk-go-v2/service/athena/types"
)

// Athena reads a run's facts with queries over the output table, whose
// partition key is run_id (deploy/terraform/athena.tf). Phase 6 replaces the
// S3 listing with it (HANDOFF.md 9).
type Athena struct {
	Client    *athena.Client
	Database  string
	Table     string
	Workgroup string
}

// NewAthena returns a client with the default credential chain.
func NewAthena(region string) *athena.Client {
	cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion(region))
	if err != nil {
		log.Fatalf("aws config: %v", err)
	}
	return athena.NewFromConfig(cfg)
}

// The summary columns, in the order factsFromRows reads them.
const summaryCols = `batch_seq, cover_start_imp_offset, cover_start_click_offset,
  end_imp_offset, end_click_offset, in_impressions, in_clicks, in_heartbeats,
  in_quarantined, billable, non_billable, unjoined, invalid, quarantined, pending_clicks`

func summaryExprs() string {
	var b strings.Builder
	for i, c := range strings.Split(summaryCols, ",") {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "max(CASE WHEN status = 'BATCH_SUMMARY' THEN %s END)", strings.TrimSpace(c))
	}
	return b.String()
}

// Per file: summary lines, records, records by status, then its summary.
var filesQuery = `SELECT "$path",
  count_if(status = 'BATCH_SUMMARY'),
  count_if(status IS DISTINCT FROM 'BATCH_SUMMARY'),
  count_if(status = 'BILLABLE'),
  count_if(status = 'NON_BILLABLE_REPEAT'),
  count_if(status = 'UNJOINED'),
  count_if(status IN ('INVALID_OUTSIDE_WINDOW', 'INVALID_BEFORE_IMPRESSION')),
  count_if(status = 'QUARANTINED_TIMESTAMP'),
  ` + summaryExprs() + `
FROM %s WHERE run_id = ? GROUP BY 1`

// Billable cost per file, UTC day number and campaign. Event times are
// positive, so integer division is the floor.
const spendQuery = `SELECT "$path", click_time_ms / 86400000, campaign_id, sum(cost_micros)
FROM %s WHERE run_id = ? AND status = 'BILLABLE' GROUP BY 1, 2, 3`

const repeatedQuery = `SELECT click_id, count(*)
FROM %s WHERE run_id = ? AND status = 'BILLABLE' GROUP BY 1 HAVING count(*) > 1`

// ReadFacts runs the three queries. Each is consistent on its own; a file
// written between them can appear in one and not another. That is harmless:
// spend is compared only for files up to the applied marks, read before
// (Run's order), which every query sees.
func (a Athena) ReadFacts(ctx context.Context, runID string) (Facts, error) {
	var rows [3][][]*string
	for i, q := range []string{filesQuery, spendQuery, repeatedQuery} {
		r, err := a.query(ctx, fmt.Sprintf(q, a.Table), runID)
		if err != nil {
			return Facts{}, fmt.Errorf("athena query %d: %w", i+1, err)
		}
		rows[i] = r
	}
	return factsFromRows(rows[0], rows[1], rows[2])
}

// query runs a statement with one parameter (the run id) and returns its
// rows without the header.
func (a Athena) query(ctx context.Context, sql, runID string) ([][]*string, error) {
	start, err := a.Client.StartQueryExecution(ctx, &athena.StartQueryExecutionInput{
		QueryString:           aws.String(sql),
		QueryExecutionContext: &types.QueryExecutionContext{Database: aws.String(a.Database)},
		WorkGroup:             aws.String(a.Workgroup),
		ExecutionParameters:   []string{"'" + strings.ReplaceAll(runID, "'", "''") + "'"},
	})
	if err != nil {
		return nil, err
	}
	id := start.QueryExecutionId
	for {
		out, err := a.Client.GetQueryExecution(ctx, &athena.GetQueryExecutionInput{QueryExecutionId: id})
		if err != nil {
			return nil, err
		}
		st := out.QueryExecution.Status
		switch st.State {
		case types.QueryExecutionStateSucceeded:
		case types.QueryExecutionStateFailed, types.QueryExecutionStateCancelled:
			return nil, fmt.Errorf("%s: %s", st.State, aws.ToString(st.StateChangeReason))
		default:
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(500 * time.Millisecond):
			}
			continue
		}
		break
	}
	var rows [][]*string
	pages := athena.NewGetQueryResultsPaginator(a.Client, &athena.GetQueryResultsInput{QueryExecutionId: id})
	header := true
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, row := range page.ResultSet.Rows {
			if header {
				header = false
				continue
			}
			cells := make([]*string, len(row.Data))
			for i, d := range row.Data {
				cells[i] = d.VarCharValue
			}
			rows = append(rows, cells)
		}
	}
	return rows, nil
}

// factsFromRows builds facts from the three queries' rows. A file must have
// exactly one summary line, as ParseFile requires.
func factsFromRows(files, spend, repeated [][]*string) (Facts, error) {
	f := Facts{Files: map[int32][]FileFacts{}, Repeated: map[string]int{}}
	byPath := map[string]*FileFacts{}
	var all []*FileFacts
	for _, row := range files {
		if len(row) != 23 {
			return Facts{}, fmt.Errorf("files row has %d columns", len(row))
		}
		n, err := ints(row[1:])
		if err != nil {
			return Facts{}, fmt.Errorf("%s: %w", str(row[0]), err)
		}
		path := str(row[0])
		if n[0] != 1 {
			return Facts{}, fmt.Errorf("%s: %d BATCH_SUMMARY lines", path, n[0])
		}
		var file File
		if err := parseKey(path, &file); err != nil {
			return Facts{}, err
		}
		s := n[7:]
		ff := &FileFacts{
			Key:      keyOf(path),
			BatchSeq: file.BatchSeq,
			Records:  n[1],
			Counts:   Summary{Billable: n[2], NonBillable: n[3], Unjoined: n[4], Invalid: n[5], Quarantined: n[6]},
			Summary: Summary{
				Partition: file.Partition, BatchSeq: s[0],
				CoverStartImpOffset: s[1], CoverStartClickOffset: s[2], EndImpOffset: s[3], EndClickOffset: s[4],
				InImpressions: s[5], InClicks: s[6], InHeartbeats: s[7], InQuarantined: s[8],
				Billable: s[9], NonBillable: s[10], Unjoined: s[11], Invalid: s[12], Quarantined: s[13],
				PendingClicks: s[14],
			},
			Spend: Spend{},
		}
		byPath[path] = ff
		all = append(all, ff)
	}
	for _, row := range spend {
		if len(row) != 4 {
			return Facts{}, fmt.Errorf("spend row has %d columns", len(row))
		}
		n, err := ints(row[1:])
		if err != nil {
			return Facts{}, fmt.Errorf("spend %s: %w", str(row[0]), err)
		}
		ff := byPath[str(row[0])]
		if ff == nil {
			continue // written after the files query; not applied (see ReadFacts)
		}
		day := Day(n[0] * 86_400_000)
		if ff.Spend[day] == nil {
			ff.Spend[day] = map[int64]int64{}
		}
		ff.Spend[day][n[1]] += n[2]
	}
	for _, row := range repeated {
		if len(row) != 2 {
			return Facts{}, fmt.Errorf("repeated row has %d columns", len(row))
		}
		n, err := ints(row[1:])
		if err != nil {
			return Facts{}, err
		}
		f.Repeated[str(row[0])] = int(n[0])
	}
	for _, ff := range all {
		p := ff.Summary.Partition
		f.Files[p] = append(f.Files[p], *ff)
	}
	for _, fs := range f.Files {
		sort.Slice(fs, func(a, b int) bool { return fs[a].BatchSeq < fs[b].BatchSeq })
	}
	return f, nil
}

// keyOf turns "s3://bucket/key" into "key", as S3 listings name files.
func keyOf(path string) string {
	rest := strings.TrimPrefix(path, "s3://")
	if _, key, ok := strings.Cut(rest, "/"); ok {
		return key
	}
	return path
}

func str(s *string) string { return aws.ToString(s) }

// ints parses cells as int64; a NULL is an error.
func ints(cells []*string) ([]int64, error) {
	out := make([]int64, len(cells))
	for i, c := range cells {
		if c == nil {
			return nil, fmt.Errorf("column %d is NULL", i+1)
		}
		v, err := strconv.ParseInt(*c, 10, 64)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}
