// Command diff-runs compares the output of two runs (HANDOFF.md 10.3
// replay_diff): the same object keys under each run's output prefix, and the
// same bytes in every object. Exit status 1 if they differ.
//
//	diff-runs --endpoint http://localhost:4566 A B
//
// Redis spend comparison arrives with Redis in phase 3.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func main() {
	var (
		endpoint = flag.String("endpoint", os.Getenv("SC_S3_ENDPOINT"), "S3 endpoint (LocalStack); empty = AWS")
		bucket   = flag.String("bucket", "streamcombiner", "bucket")
		region   = flag.String("region", "us-east-1", "region")
		version  = flag.String("output-version", "v1", "output version")
	)
	flag.Parse()
	if flag.NArg() != 2 {
		log.Fatal("usage: diff-runs [flags] RUN_A RUN_B")
	}
	opts := s3.Options{Region: *region}
	if *endpoint != "" {
		opts.BaseEndpoint = aws.String(*endpoint)
		opts.UsePathStyle = true
		opts.Credentials = credentials.NewStaticCredentialsProvider("test", "test", "")
	}
	client := s3.New(opts)
	ctx := context.Background()
	a, b := flag.Arg(0), flag.Arg(1)
	diffs, n, err := diffRuns(ctx, client, *bucket, a, b, *version)
	if err != nil {
		log.Fatal(err)
	}
	for _, d := range diffs {
		fmt.Println(d)
	}
	if n == 0 && len(diffs) == 0 {
		fmt.Printf("EMPTY: no output objects under %s or %s\n", a, b)
		os.Exit(1)
	}
	if len(diffs) > 0 {
		fmt.Printf("DIFFER: %d differences between %s and %s\n", len(diffs), a, b)
		os.Exit(1)
	}
	fmt.Printf("IDENTICAL: %d output objects, same keys and bytes in %s and %s\n", n, a, b)
}

// diffRuns returns one line per difference and the number of objects compared.
func diffRuns(ctx context.Context, c *s3.Client, bucket, a, b, version string) ([]string, int, error) {
	ka, err := list(ctx, c, bucket, a+"/output/"+version+"/")
	if err != nil {
		return nil, 0, err
	}
	kb, err := list(ctx, c, bucket, b+"/output/"+version+"/")
	if err != nil {
		return nil, 0, err
	}
	var diffs []string
	var common []string
	for k := range ka {
		if _, ok := kb[k]; ok {
			common = append(common, k)
		} else {
			diffs = append(diffs, "only in "+a+": "+k)
		}
	}
	for k := range kb {
		if _, ok := ka[k]; !ok {
			diffs = append(diffs, "only in "+b+": "+k)
		}
	}
	sort.Strings(common)
	for _, k := range common {
		ba, err := get(ctx, c, bucket, a+"/output/"+version+"/"+k)
		if err != nil {
			return nil, 0, err
		}
		bb, err := get(ctx, c, bucket, b+"/output/"+version+"/"+k)
		if err != nil {
			return nil, 0, err
		}
		if !bytes.Equal(ba, bb) {
			diffs = append(diffs, "bytes differ: "+k)
		}
	}
	sort.Strings(diffs)
	return diffs, len(common), nil
}

// list returns the keys under prefix, relative to it.
func list(ctx context.Context, c *s3.Client, bucket, prefix string) (map[string]bool, error) {
	keys := map[string]bool{}
	p := s3.NewListObjectsV2Paginator(c, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", prefix, err)
		}
		for _, o := range page.Contents {
			keys[strings.TrimPrefix(aws.ToString(o.Key), prefix)] = true
		}
	}
	return keys, nil
}

func get(ctx context.Context, c *s3.Client, bucket, key string) ([]byte, error) {
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", key, err)
	}
	defer out.Body.Close()
	return io.ReadAll(out.Body)
}
