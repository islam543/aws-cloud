import * as cdk from 'aws-cdk-lib';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import * as cw_actions from 'aws-cdk-lib/aws-cloudwatch-actions';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as sqs from 'aws-cdk-lib/aws-sqs';
import * as sfn from 'aws-cdk-lib/aws-stepfunctions';
import { Construct } from 'constructs';
import { PlatformConfig } from './config';

export interface MonitoringStackProps extends cdk.StackProps {
  readonly config: PlatformConfig;
  readonly ingestionFunction: lambda.IFunction;
  readonly aggregationFunction: lambda.IFunction;
  readonly queryApiFunction: lambda.IFunction;
  readonly dlqReprocessorFunction: lambda.IFunction;
  readonly ingestionDlq: sqs.IQueue;
  readonly stepFunctionsDlq: sqs.IQueue;
  readonly stateMachine: sfn.IStateMachine;
}

/**
 * Monitoring Stack: CloudWatch Alarms + Dashboard
 *
 * Operational philosophy:
 * - Every alarm should be actionable. No alarm fatigue.
 * - Alarms fire on symptoms (error rate, latency, DLQ depth), not causes.
 * - The dashboard shows the full request path so an on-call engineer can
 *   trace a problem from API Gateway through to S3 in one view.
 *
 * Alarm strategy:
 * - P1 (page): DLQ depth > threshold (data loss risk)
 * - P1 (page): Aggregation state machine failure
 * - P2 (notify): Lambda error rate > threshold
 * - P2 (notify): Lambda P99 latency > threshold
 * - P3 (log): Athena query scan cost anomaly
 */
export class MonitoringStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props: MonitoringStackProps) {
    super(scope, id, props);
    const { config } = props;
    const prefix = config.resourcePrefix;

    // ─── SNS Topic for Alarms ─────────────────────────────────────
    //
    // Subscribe your PagerDuty/Opsgenie/email endpoint to this topic.
    // We intentionally don't create subscriptions in IaC to avoid
    // hardcoding notification endpoints.

    const alarmTopic = new sns.Topic(this, 'AlarmTopic', {
      topicName: `${prefix}-alarms`,
      displayName: 'Event Analytics Platform Alarms',
    });

    const alarmAction = new cw_actions.SnsAction(alarmTopic);

    // ─── Lambda Error Alarms ──────────────────────────────────────

    const lambdaFunctions = [
      { name: 'Ingestion', fn: props.ingestionFunction },
      { name: 'Aggregation', fn: props.aggregationFunction },
      { name: 'QueryApi', fn: props.queryApiFunction },
      { name: 'DlqReprocessor', fn: props.dlqReprocessorFunction },
    ];

    const lambdaAlarms: cloudwatch.Alarm[] = [];

    for (const { name, fn } of lambdaFunctions) {
      // Error count alarm
      const errorAlarm = new cloudwatch.Alarm(this, `${name}ErrorAlarm`, {
        alarmName: `${prefix}-${name.toLowerCase()}-errors`,
        alarmDescription: `${name} Lambda error count exceeds ${config.errorAlarmThreshold} in 5 minutes`,
        metric: fn.metricErrors({
          period: cdk.Duration.minutes(5),
          statistic: 'Sum',
        }),
        threshold: config.errorAlarmThreshold,
        evaluationPeriods: 1,
        comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
        treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
      });
      errorAlarm.addAlarmAction(alarmAction);
      lambdaAlarms.push(errorAlarm);

      // P99 duration alarm (only for user-facing Lambdas)
      if (name === 'Ingestion' || name === 'QueryApi') {
        const latencyAlarm = new cloudwatch.Alarm(this, `${name}LatencyAlarm`, {
          alarmName: `${prefix}-${name.toLowerCase()}-p99-latency`,
          alarmDescription: `${name} Lambda P99 latency exceeds ${config.latencyAlarmThresholdMs}ms`,
          metric: fn.metricDuration({
            period: cdk.Duration.minutes(5),
            statistic: 'p99',
          }),
          threshold: config.latencyAlarmThresholdMs,
          evaluationPeriods: 3,
          comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
          treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
        });
        latencyAlarm.addAlarmAction(alarmAction);
        lambdaAlarms.push(latencyAlarm);
      }
    }

    // ─── DLQ Depth Alarms ─────────────────────────────────────────
    //
    // Messages in the DLQ mean events are failing and not being processed.
    // This is a P1 — potential data loss.

    const dlqs = [
      { name: 'IngestionDlq', queue: props.ingestionDlq },
      { name: 'StepFunctionsDlq', queue: props.stepFunctionsDlq },
    ];

    for (const { name, queue } of dlqs) {
      const dlqAlarm = new cloudwatch.Alarm(this, `${name}DepthAlarm`, {
        alarmName: `${prefix}-${name.toLowerCase()}-depth`,
        alarmDescription: `${name} has more than ${config.dlqDepthAlarmThreshold} messages — events are failing`,
        metric: queue.metricApproximateNumberOfMessagesVisible({
          period: cdk.Duration.minutes(5),
          statistic: 'Maximum',
        }),
        threshold: config.dlqDepthAlarmThreshold,
        evaluationPeriods: 1,
        comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_THRESHOLD,
        treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
      });
      dlqAlarm.addAlarmAction(alarmAction);
    }

    // ─── Step Functions Failure Alarm ──────────────────────────────

    const sfnFailureAlarm = new cloudwatch.Alarm(this, 'StateMachineFailureAlarm', {
      alarmName: `${prefix}-sfn-execution-failed`,
      alarmDescription: 'Hourly aggregation state machine execution failed',
      metric: props.stateMachine.metricFailed({
        period: cdk.Duration.hours(1),
        statistic: 'Sum',
      }),
      threshold: 1,
      evaluationPeriods: 1,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });
    sfnFailureAlarm.addAlarmAction(alarmAction);

    // ─── CloudWatch Dashboard ─────────────────────────────────────
    //
    // Layout: 4 rows
    // Row 1: Ingestion — API GW requests, Lambda invocations, errors, P99 latency
    // Row 2: Processing — SFN executions, aggregation Lambda duration, errors
    // Row 3: Serving — Query API invocations, latency, cache hit/miss ratio
    // Row 4: Health — DLQ depths, throttles, concurrent executions

    const dashboard = new cloudwatch.Dashboard(this, 'OperationalDashboard', {
      dashboardName: `${prefix}-operations`,
      periodOverride: cloudwatch.PeriodOverride.AUTO,
    });

    // Row 1: Ingestion pipeline
    dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Ingestion Lambda — Invocations & Errors',
        width: 12,
        left: [
          props.ingestionFunction.metricInvocations({ period: cdk.Duration.minutes(5) }),
          props.ingestionFunction.metricErrors({ period: cdk.Duration.minutes(5) }),
        ],
      }),
      new cloudwatch.GraphWidget({
        title: 'Ingestion Lambda — Duration (P50, P99)',
        width: 12,
        left: [
          props.ingestionFunction.metricDuration({ period: cdk.Duration.minutes(5), statistic: 'p50' }),
          props.ingestionFunction.metricDuration({ period: cdk.Duration.minutes(5), statistic: 'p99' }),
        ],
      }),
    );

    // Row 2: Processing pipeline
    dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Step Functions — Executions',
        width: 12,
        left: [
          props.stateMachine.metricSucceeded({ period: cdk.Duration.hours(1) }),
          props.stateMachine.metricFailed({ period: cdk.Duration.hours(1) }),
          props.stateMachine.metricTimedOut({ period: cdk.Duration.hours(1) }),
        ],
      }),
      new cloudwatch.GraphWidget({
        title: 'Aggregation Lambda — Duration & Errors',
        width: 12,
        left: [
          props.aggregationFunction.metricDuration({ period: cdk.Duration.minutes(5), statistic: 'p99' }),
          props.aggregationFunction.metricErrors({ period: cdk.Duration.minutes(5) }),
        ],
      }),
    );

    // Row 3: Serving pipeline
    dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Query API — Invocations & Errors',
        width: 12,
        left: [
          props.queryApiFunction.metricInvocations({ period: cdk.Duration.minutes(5) }),
          props.queryApiFunction.metricErrors({ period: cdk.Duration.minutes(5) }),
        ],
      }),
      new cloudwatch.GraphWidget({
        title: 'Query API — Latency (P50, P99)',
        width: 12,
        left: [
          props.queryApiFunction.metricDuration({ period: cdk.Duration.minutes(5), statistic: 'p50' }),
          props.queryApiFunction.metricDuration({ period: cdk.Duration.minutes(5), statistic: 'p99' }),
        ],
      }),
    );

    // Row 4: System health
    dashboard.addWidgets(
      new cloudwatch.GraphWidget({
        title: 'Dead Letter Queues — Message Count',
        width: 12,
        left: [
          props.ingestionDlq.metricApproximateNumberOfMessagesVisible({
            period: cdk.Duration.minutes(5),
            label: 'Ingestion DLQ',
          }),
          props.stepFunctionsDlq.metricApproximateNumberOfMessagesVisible({
            period: cdk.Duration.minutes(5),
            label: 'Step Functions DLQ',
          }),
        ],
      }),
      new cloudwatch.GraphWidget({
        title: 'Lambda Throttles',
        width: 12,
        left: [
          props.ingestionFunction.metricThrottles({ period: cdk.Duration.minutes(5) }),
          props.aggregationFunction.metricThrottles({ period: cdk.Duration.minutes(5) }),
          props.queryApiFunction.metricThrottles({ period: cdk.Duration.minutes(5) }),
        ],
      }),
    );

    // ─── Outputs ──────────────────────────────────────────────────

    new cdk.CfnOutput(this, 'AlarmTopicArn', {
      value: alarmTopic.topicArn,
      description: 'SNS topic ARN for alarm notifications — subscribe your on-call endpoint',
      exportName: `${prefix}-alarm-topic-arn`,
    });

    new cdk.CfnOutput(this, 'DashboardUrl', {
      value: `https://${this.region}.console.aws.amazon.com/cloudwatch/home?region=${this.region}#dashboards:name=${prefix}-operations`,
      description: 'CloudWatch dashboard URL',
      exportName: `${prefix}-dashboard-url`,
    });
  }
}
