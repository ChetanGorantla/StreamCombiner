// Package smoke holds infrastructure smoke tests. They need `make up` and are
// skipped unless SC_S3_ENDPOINT is set (`make test-smoke` sets it).
package smoke

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func httpStatus(err error) int {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

// TestS3ConditionalPut verifies the property the writer relies on (HANDOFF.md
// 1, 4.7, 5.3): PUT with If-None-Match: * succeeds once, every later PUT to the
// same key gets 412 whatever its bytes, the first bytes stay, and the ETag of
// a single-part PUT is the hex MD5 of its body.
func TestS3ConditionalPut(t *testing.T) {
	endpoint := os.Getenv("SC_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("SC_S3_ENDPOINT not set; run `make up && make test-smoke`")
	}
	bucket := envOr("SC_S3_BUCKET", "streamcombiner")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Region:       envOr("AWS_REGION", "us-east-1"),
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
	})
	key := fmt.Sprintf("smoke/conditional-put/%d.jsonl", time.Now().UnixNano())
	put := func(body []byte) error {
		_, err := client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucket), Key: aws.String(key),
			Body: bytes.NewReader(body), IfNoneMatch: aws.String("*"),
		})
		return err
	}

	first := []byte(`{"status":"BILLABLE"}` + "\n")
	if err := put(first); err != nil {
		t.Fatalf("first conditional PUT: %v", err)
	}
	if got := httpStatus(put(first)); got != http.StatusPreconditionFailed {
		t.Fatalf("replayed PUT (same bytes): want 412, got %d", got)
	}
	if got := httpStatus(put([]byte("different"))); got != http.StatusPreconditionFailed {
		t.Fatalf("conflicting PUT (different bytes): want 412, got %d", got)
	}

	obj, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer obj.Body.Close()
	stored, _ := io.ReadAll(obj.Body)
	if !bytes.Equal(stored, first) {
		t.Fatalf("object was overwritten: got %q", stored)
	}

	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatalf("HEAD: %v", err)
	}
	sum := md5.Sum(first)
	if etag := strings.Trim(aws.ToString(head.ETag), `"`); etag != hex.EncodeToString(sum[:]) {
		t.Fatalf("ETag %q != MD5 %x", etag, sum)
	}
}
