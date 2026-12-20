# One alarm per invariant, on any value > 0 (HANDOFF.md 9). No data (the
# Lambda failing or not yet run) shows as INSUFFICIENT_DATA, not OK.
locals {
  reconcile_metrics = {
    duplicate-billable    = "DuplicateBillable"
    conservation-mismatch = "ConservationMismatch"
    spend-drift           = "SpendDriftMicros"
  }
}

resource "aws_cloudwatch_metric_alarm" "reconcile" {
  for_each            = local.reconcile_metrics
  alarm_name          = "${var.name}-${each.key}"
  alarm_description   = "Reconcile/${each.value} > 0 for run ${var.run_id}"
  namespace           = "Reconcile"
  metric_name         = each.value
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "missing"
}
