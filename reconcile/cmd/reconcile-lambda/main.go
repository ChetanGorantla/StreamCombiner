// Command reconcile-lambda runs the reconciliation (HANDOFF.md 9) on an
// EventBridge schedule: Redis first, then the output through Athena. It
// publishes Reconcile/DuplicateBillable, Reconcile/ConservationMismatch and
// Reconcile/SpendDriftMicros, which the alarms in deploy/terraform watch.
//
// Configuration (environment): RUN_ID, REDIS_ADDR, ATHENA_DATABASE,
// ATHENA_TABLE, ATHENA_WORKGROUP, LATENESS_MS, GRACE_MS.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/athena"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/redis/go-redis/v9"

	"streamcombiner/reconcile/check"
)

func main() {
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	src := check.Athena{
		Client:    athena.NewFromConfig(cfg),
		Database:  env("ATHENA_DATABASE"),
		Table:     env("ATHENA_TABLE"),
		Workgroup: env("ATHENA_WORKGROUP"),
	}
	cw := cloudwatch.NewFromConfig(cfg)
	rdb := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR")})
	o := check.Options{RunID: env("RUN_ID"), LatenessMs: envInt("LATENESS_MS"), GraceMs: envInt("GRACE_MS")}

	lambda.Start(func(ctx context.Context) (check.Result, error) {
		o.Now = time.Now()
		r, err := check.Run(ctx, src, rdb, o)
		if err != nil {
			return r, err
		}
		_, err = cw.PutMetricData(ctx, &cloudwatch.PutMetricDataInput{
			Namespace: aws.String("Reconcile"),
			MetricData: []types.MetricDatum{
				metric("DuplicateBillable", float64(r.DuplicateBillable)),
				metric("ConservationMismatch", float64(r.ConservationMismatch)),
				metric("SpendDriftMicros", float64(r.SpendDriftMicros)),
			},
		})
		if err != nil {
			return r, fmt.Errorf("put metrics: %w", err)
		}
		b, _ := json.Marshal(r)
		log.Printf("run %s clean=%v %s", o.RunID, r.Clean(), b)
		return r, nil
	})
}

func metric(name string, v float64) types.MetricDatum {
	return types.MetricDatum{MetricName: aws.String(name), Value: aws.Float64(v), Unit: types.StandardUnitCount}
}

func env(k string) string {
	v := os.Getenv(k)
	if v == "" {
		log.Fatalf("%s is not set", k)
	}
	return v
}

func envInt(k string) int64 {
	v, err := strconv.ParseInt(env(k), 10, 64)
	if err != nil {
		log.Fatalf("%s: %v", k, err)
	}
	return v
}
