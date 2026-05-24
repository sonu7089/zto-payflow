resource "aws_sns_topic" "alerts" {
  name = "${var.prefix}-payflow-alerts"
}

# CloudWatch Alarm: Glue Job Failures
resource "aws_cloudwatch_metric_alarm" "glue_job_failure" {
  count               = length(var.glue_job_names)
  alarm_name          = "${var.prefix}-glue-job-failure-${var.glue_job_names[count.index]}"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = "1"
  metric_name         = "FailedJobs"
  namespace           = "Glue"
  period              = "300"
  statistic           = "Sum"
  threshold           = "1"
  alarm_description   = "Triggered if Glue job fails"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    JobName = var.glue_job_names[count.index]
  }
}

# CloudWatch Alarm: SLA Violation (4 hours)
resource "aws_cloudwatch_metric_alarm" "glue_sla_violation" {
  count               = length(var.glue_job_names)
  alarm_name          = "${var.prefix}-glue-sla-violation-${var.glue_job_names[count.index]}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "1"
  metric_name         = "ExecutionTime"
  namespace           = "Glue"
  period              = "300"
  statistic           = "Maximum"
  threshold           = "14400" # 4 hours in seconds
  alarm_description   = "Triggered if Glue job duration exceeds 4 hours SLA"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    JobName = var.glue_job_names[count.index]
  }
}

# CloudWatch Alarm: Data Quality Failures
resource "aws_cloudwatch_metric_alarm" "dq_failure_alarm" {
  alarm_name          = "${var.prefix}-dq-failure-alert"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = "1"
  metric_name         = "dq_records_failed"
  namespace           = "PayFlow/DataQuality"
  period              = "300"
  statistic           = "Sum"
  threshold           = "0"
  alarm_description   = "Triggered if data quality check failures are recorded"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

# CloudWatch Dashboard for Pipeline metrics
resource "aws_cloudwatch_dashboard" "payflow_dashboard" {
  dashboard_name = "${var.prefix}-payflow-analytics-dashboard"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          metrics = [
            for job in var.glue_job_names : ["Glue", "FailedJobs", "JobName", job]
          ]
          period = 300
          stat   = "Sum"
          region = "us-west-2"
          title  = "Glue Job Failures"
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          metrics = [
            for job in var.glue_job_names : ["Glue", "ExecutionTime", "JobName", job]
          ]
          period = 300
          stat   = "Maximum"
          region = "us-west-2"
          title  = "Glue Job Execution Time (Seconds)"
        }
      }
    ]
  })
}
