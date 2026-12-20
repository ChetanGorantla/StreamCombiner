// Package check verifies a run's invariants (HANDOFF.md 9) from its output
// files in S3 and its spend in Redis.
package check

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Record is one output line (HANDOFF.md 4.7). Only the fields reconciliation
// reads are decoded.
type Record struct {
	Status      string `json:"status"`
	ClickID     string `json:"click_id"`
	CampaignID  int64  `json:"campaign_id"`
	CostMicros  int64  `json:"cost_micros"`
	ClickTimeMs int64  `json:"click_time_ms"`
}

// Summary is a file's BATCH_SUMMARY line.
type Summary struct {
	Partition             int32 `json:"partition"`
	BatchSeq              int64 `json:"batch_seq"`
	CoverStartImpOffset   int64 `json:"cover_start_imp_offset"`
	CoverStartClickOffset int64 `json:"cover_start_click_offset"`
	EndImpOffset          int64 `json:"end_imp_offset"`
	EndClickOffset        int64 `json:"end_click_offset"`
	InImpressions         int64 `json:"in_impressions"`
	InClicks              int64 `json:"in_clicks"`
	InHeartbeats          int64 `json:"in_heartbeats"`
	InQuarantined         int64 `json:"in_quarantined"`
	Billable              int64 `json:"billable"`
	NonBillable           int64 `json:"non_billable"`
	Unjoined              int64 `json:"unjoined"`
	Invalid               int64 `json:"invalid"`
	Quarantined           int64 `json:"quarantined"`
	PendingClicks         int64 `json:"pending_clicks"`
}

// Outputs is the sum of a summary's status counts.
func (s Summary) Outputs() int64 {
	return s.Billable + s.NonBillable + s.Unjoined + s.Invalid + s.Quarantined
}

func (s *Summary) add(o Summary) {
	s.InImpressions += o.InImpressions
	s.InClicks += o.InClicks
	s.InHeartbeats += o.InHeartbeats
	s.InQuarantined += o.InQuarantined
	s.Billable += o.Billable
	s.NonBillable += o.NonBillable
	s.Unjoined += o.Unjoined
	s.Invalid += o.Invalid
	s.Quarantined += o.Quarantined
}

// File is one output object.
type File struct {
	Key       string
	Partition int32
	BatchSeq  int64
	Records   []Record
	Summary   Summary
}

// Spend is billable cost by UTC day ("YYYY-MM-DD") and campaign.
type Spend map[string]map[int64]int64

// Add adds a billable record.
func (s Spend) Add(r Record) {
	day := Day(r.ClickTimeMs)
	if s[day] == nil {
		s[day] = map[int64]int64{}
	}
	s[day][r.CampaignID] += r.CostMicros
}

func (s Spend) merge(o Spend) {
	for day, m := range o {
		if s[day] == nil {
			s[day] = map[int64]int64{}
		}
		for c, v := range m {
			s[day][c] += v
		}
	}
}

// Day is the UTC day of an event time, as the worker keys spend.
func Day(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006-01-02")
}

// Store reads a run's output objects.
type Store struct {
	Client  *s3.Client
	Bucket  string
	Version string // output version, e.g. "v2"
}

// ReadRun lists and reads every output file of a run, by partition, each
// partition's files in batch_seq order.
func (st Store) ReadRun(ctx context.Context, runID string) (map[int32][]File, error) {
	cache := map[string]File{}
	if err := st.Refresh(ctx, runID, cache); err != nil {
		return nil, err
	}
	return ByPartition(cache), nil
}

// ReadFacts reads every output file of a run and reduces it to facts.
func (st Store) ReadFacts(ctx context.Context, runID string) (Facts, error) {
	files, err := st.ReadRun(ctx, runID)
	if err != nil {
		return Facts{}, err
	}
	return FactsOf(files), nil
}

// Refresh lists the run's output and reads the files not yet in cache
// (output objects never change once written).
func (st Store) Refresh(ctx context.Context, runID string, cache map[string]File) error {
	prefix := runID + "/output/" + st.Version + "/"
	var keys []string
	p := s3.NewListObjectsV2Paginator(st.Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(st.Bucket), Prefix: aws.String(prefix),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("list %s: %w", prefix, err)
		}
		for _, o := range page.Contents {
			if k := aws.ToString(o.Key); cache[k].Key == "" {
				keys = append(keys, k)
			}
		}
	}

	files := make([]File, len(keys))
	errs := make([]error, len(keys))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 16)
	for i, k := range keys {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			files[i], errs[i] = st.read(ctx, k)
		}()
	}
	wg.Wait()
	for i, f := range files {
		if errs[i] != nil {
			return errs[i]
		}
		cache[f.Key] = f
	}
	return nil
}

// ByPartition groups files by partition, each in batch_seq order.
func ByPartition(files map[string]File) map[int32][]File {
	out := map[int32][]File{}
	for _, f := range files {
		out[f.Partition] = append(out[f.Partition], f)
	}
	for _, fs := range out {
		sort.Slice(fs, func(a, b int) bool { return fs[a].BatchSeq < fs[b].BatchSeq })
	}
	return out
}

func (st Store) read(ctx context.Context, key string) (File, error) {
	f := File{Key: key}
	if err := parseKey(key, &f); err != nil {
		return f, err
	}
	o, err := st.Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(st.Bucket), Key: aws.String(key),
	})
	if err != nil {
		return f, fmt.Errorf("get %s: %w", key, err)
	}
	body, err := io.ReadAll(o.Body)
	o.Body.Close()
	if err != nil {
		return f, fmt.Errorf("read %s: %w", key, err)
	}
	if err := ParseFile(body, &f); err != nil {
		return f, fmt.Errorf("%s: %w", key, err)
	}
	if f.Summary.Partition != f.Partition || f.Summary.BatchSeq != f.BatchSeq {
		return f, fmt.Errorf("%s: summary names p%d batch %d", key,
			f.Summary.Partition, f.Summary.BatchSeq)
	}
	return f, nil
}

// parseKey reads p{ppp}/b{seq}_... from an output key.
func parseKey(key string, f *File) error {
	parts := strings.Split(key, "/")
	if len(parts) < 2 {
		return fmt.Errorf("bad output key %q", key)
	}
	pdir, name := parts[len(parts)-2], parts[len(parts)-1]
	p, err := strconv.ParseInt(strings.TrimPrefix(pdir, "p"), 10, 32)
	if err != nil || !strings.HasPrefix(pdir, "p") {
		return fmt.Errorf("bad partition in key %q", key)
	}
	seq, _, ok := strings.Cut(strings.TrimPrefix(name, "b"), "_")
	n, err := strconv.ParseInt(seq, 10, 64)
	if !ok || err != nil || !strings.HasPrefix(name, "b") {
		return fmt.Errorf("bad batch_seq in key %q", key)
	}
	f.Partition, f.BatchSeq = int32(p), n
	return nil
}

// ParseFile decodes a file's records and its final BATCH_SUMMARY line.
func ParseFile(body []byte, f *File) error {
	sc := bufio.NewScanner(bytes.NewReader(body))
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	sawSummary := false
	for sc.Scan() {
		line := sc.Bytes()
		if sawSummary {
			return fmt.Errorf("line after BATCH_SUMMARY")
		}
		if bytes.HasPrefix(line, []byte(`{"status":"BATCH_SUMMARY"`)) {
			if err := json.Unmarshal(line, &f.Summary); err != nil {
				return fmt.Errorf("summary: %w", err)
			}
			sawSummary = true
			continue
		}
		var r Record
		if err := json.Unmarshal(line, &r); err != nil {
			return fmt.Errorf("record: %w", err)
		}
		f.Records = append(f.Records, r)
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if !sawSummary {
		return fmt.Errorf("no BATCH_SUMMARY line")
	}
	return nil
}

// NewS3 returns a client for endpoint (LocalStack, path-style, test
// credentials), or for AWS when endpoint is empty, with the default
// credential chain (environment, profile, instance role).
func NewS3(endpoint, region string) *s3.Client {
	if endpoint != "" {
		return s3.New(s3.Options{
			Region:       region,
			BaseEndpoint: aws.String(endpoint),
			UsePathStyle: true,
			Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
		})
	}
	cfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion(region))
	if err != nil {
		log.Fatalf("aws config: %v", err)
	}
	return s3.NewFromConfig(cfg)
}
