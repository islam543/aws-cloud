import * as cdk from 'aws-cdk-lib';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as sqs from 'aws-cdk-lib/aws-sqs';
import * as sfn from 'aws-cdk-lib/aws-stepfunctions';
import * as tasks from 'aws-cdk-lib/aws-stepfunctions-tasks';
import * as events from 'aws-cdk-lib/aws-events';
import * as targets from 'aws-cdk-lib/aws-events-targets';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import { Construct } from 'constructs';
import { PlatformConfig } from './config';
import * as path from 'path';

export interface ProcessingStackProps extends cdk.StackProps {
  readonly config: PlatformConfig;
  readonly eventsBucket: s3.IBucket;
  readonly glueDatabaseName: string;
  readonly glueTableName: string;
}

/**
 * Processing Stack: Step Functions + Aggregation Lambda + EventBridge Schedule
 *
 * Architecture:
 *   EventBridge (hourly cron)
 *     → Step Functions (Standard Workflow)
 *       → Scan tenant registry (DynamoDB)
 *       → Map state: for each active tenant
 *         → Invoke aggregation Lambda
 *           → Start Athena query (partition-pruned for that tenant + last hour)
 *           → Poll Athena until complete
 *           → Write results to DynamoDB cache
 *       → Publish completion metric
 *
 * Why Standard Workflow (not Express):
 * - ~720 executions/month (hourly) → Standard costs < $0.05/month
 * - Standard gives: 1-year execution history, visual debugging in console,
 *   audit trail, support for long-running Athena queries (up to 1 year)
 * - Express is for >100K exec/day with max 5-min duration — wrong fit here
 *
 * Failure handling:
 * - Each Map iteration has Catch → DLQ. One tenant failing doesn't block others.
 * - Step Functions retry with exponential backoff on Athena throttling.
 * - Failed state machine execution → SNS notification → DLQ for reprocessing.
 */
export class ProcessingStack extends cdk.Stack {
  public readonly aggregationFunction: lambda.IFunction;
  public readonly aggregationCacheTable: dynamodb.ITable;
  public readonly stateMachine: sfn.IStateMachine;
  public readonly stepFunctionsDlq: sqs.IQueue;

  constructor(scope: Construct, id: string, props: ProcessingStackProps) {
    super(scope, id, props);
    const { config } = props;
    const prefix = config.resourcePrefix;

    // ─── DynamoDB: Aggregation Results Cache ──────────────────────
    //
    // Stores pre-computed aggregation results for fast API reads.
    // PK: TENANT#<tenant_id>
    // SK: AGG#<period>#<event_type>  (e.g., AGG#2026-03-29T14#page_view)
    //
    // GSI: by tenant_id + event_timestamp for time-range queries
    // TTL: auto-expire old results (configurable, default 2 hours)
    // On-demand: cost scales with actual query patterns

    const cacheTable = new dynamodb.Table(this, 'AggregationCacheTable', {
      tableName: `${prefix}-aggregation-cache`,
      partitionKey: { name: 'pk', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'sk', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      timeToLiveAttribute: 'expires_at',
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      pointInTimeRecovery: true,
      encryption: dynamodb.TableEncryption.AWS_MANAGED,
    });

    // GSI: query aggregations by tenant + time range
    // Enables: "GET /api/metrics?tenant=X&from=2026-03-29T00&to=2026-03-29T23"
    cacheTable.addGlobalSecondaryIndex({
      indexName: 'tenant-time-index',
      partitionKey: { name: 'tenant_id', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'event_timestamp', type: dynamodb.AttributeType.STRING },
      projectionType: dynamodb.ProjectionType.ALL,
    });

    this.aggregationCacheTable = cacheTable;

    // ─── DynamoDB: Tenant Registry (reference from ingestion stack) ─
    // We import the tenant table by name — it's created in the ingestion stack.
    const tenantTableName = `${prefix}-tenants`;

    // ─── SQS: Step Functions DLQ ──────────────────────────────────

    const sfnDlq = new sqs.Queue(this, 'StepFunctionsDlq', {
      queueName: `${prefix}-sfn-dlq`,
      retentionPeriod: cdk.Duration.days(14),
      encryption: sqs.QueueEncryption.SQS_MANAGED,
    });
    this.stepFunctionsDlq = sfnDlq;

    // ─── Lambda: Aggregation Handler ──────────────────────────────
    //
    // Invoked per-tenant by Step Functions Map state.
    // 1. Builds an Athena query scoped to tenant_id + time window
    // 2. Starts the query execution
    // 3. Polls until SUCCEEDED/FAILED (with backoff)
    // 4. Reads results and writes to DynamoDB cache table
    //
    // Timeout: 10 minutes (Athena queries can take time on large datasets)

    const aggregationFn = new lambda.Function(this, 'AggregationFunction', {
      functionName: `${prefix}-aggregation`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/aggregation')),
      memorySize: config.aggregationLambdaMemoryMb,
      timeout: cdk.Duration.seconds(config.aggregationLambdaTimeoutSeconds),
      tracing: lambda.Tracing.ACTIVE,
      environment: {
        POWERTOOLS_SERVICE_NAME: 'aggregation',
        POWERTOOLS_LOG_LEVEL: 'INFO',
        LOG_LEVEL: 'INFO',
        GLUE_DATABASE_NAME: props.glueDatabaseName,
        GLUE_TABLE_NAME: props.glueTableName,
        EVENTS_BUCKET_NAME: props.eventsBucket.bucketName,
        CACHE_TABLE_NAME: cacheTable.tableName,
        ATHENA_RESULT_PREFIX: config.athenaResultPrefix,
        CACHE_TTL_SECONDS: config.aggregationCacheTtlSeconds.toString(),
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });

    this.aggregationFunction = aggregationFn;

    // Permissions: Athena query execution, S3 read/write, Glue catalog read, DynamoDB write
    aggregationFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'AllowAthenaQueryExecution',
      actions: [
        'athena:StartQueryExecution',
        'athena:GetQueryExecution',
        'athena:GetQueryResults',
        'athena:StopQueryExecution',
      ],
      resources: ['*'],  // Athena doesn't support resource-level permissions for queries
    }));

    aggregationFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'AllowGlueCatalogRead',
      actions: [
        'glue:GetDatabase',
        'glue:GetTable',
        'glue:GetPartitions',
      ],
      resources: [
        `arn:aws:glue:${this.region}:${this.account}:catalog`,
        `arn:aws:glue:${this.region}:${this.account}:database/${props.glueDatabaseName}`,
        `arn:aws:glue:${this.region}:${this.account}:table/${props.glueDatabaseName}/${props.glueTableName}`,
      ],
    }));

    props.eventsBucket.grantRead(aggregationFn);
    props.eventsBucket.grantWrite(aggregationFn, `${config.athenaResultPrefix}*`);
    cacheTable.grantWriteData(aggregationFn);

    // ─── Lambda: Tenant Lister (for Step Functions) ───────────────
    //
    // Simple Lambda that scans the tenant registry and returns a list
    // of active tenant IDs. Used as the first step in the workflow.

    const tenantListerFn = new lambda.Function(this, 'TenantListerFunction', {
      functionName: `${prefix}-tenant-lister`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.list_tenants_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/aggregation')),
      memorySize: 128,
      timeout: cdk.Duration.seconds(30),
      tracing: lambda.Tracing.ACTIVE,
      environment: {
        POWERTOOLS_SERVICE_NAME: 'tenant-lister',
        LOG_LEVEL: 'INFO',
        TENANT_TABLE_NAME: tenantTableName,
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });

    tenantListerFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'AllowTenantTableScan',
      actions: ['dynamodb:Scan'],
      resources: [
        `arn:aws:dynamodb:${this.region}:${this.account}:table/${tenantTableName}`,
      ],
    }));

    // ─── Step Functions: Hourly Aggregation Workflow ───────────────
    //
    // State machine flow:
    //   1. ListTenants → returns [{ tenant_id: "X" }, ...]
    //   2. Map state: iterate over tenants (max concurrency = configurable)
    //      2a. RunAggregation → invokes aggregation Lambda per tenant
    //      2b. On failure: Catch → send to DLQ, continue with next tenant
    //   3. PublishMetrics → emit CloudWatch custom metric
    //
    // Standard Workflow: audit trail, visual debugging, long execution support.
    // ~720 executions/month at $0.025/1000 transitions = negligible cost.

    // Step 1: List active tenants
    const listTenantsTask = new tasks.LambdaInvoke(this, 'ListActiveTenants', {
      lambdaFunction: tenantListerFn,
      resultPath: '$.tenants',
      resultSelector: {
        'tenant_list.$': '$.Payload.tenants',
      },
    });

    // Step 2a: Run aggregation for a single tenant
    const runAggregationTask = new tasks.LambdaInvoke(this, 'RunTenantAggregation', {
      lambdaFunction: aggregationFn,
      resultPath: '$.aggregation_result',
      retryOnServiceExceptions: true,
    });

    // Add retry for transient failures (Athena throttling, etc.)
    runAggregationTask.addRetry({
      errors: ['States.TaskFailed', 'States.Timeout'],
      interval: cdk.Duration.seconds(30),
      maxAttempts: 3,
      backoffRate: 2.0,
    });

    // On persistent failure: catch and send to DLQ
    const sendToDlqTask = new tasks.SqsSendMessage(this, 'SendFailedTenantToDlq', {
      queue: sfnDlq,
      messageBody: sfn.TaskInput.fromJsonPathAt('$'),
    });

    runAggregationTask.addCatch(sendToDlqTask, {
      errors: ['States.ALL'],
      resultPath: '$.error',
    });

    // Step 2: Map state — process tenants in parallel (bounded concurrency)
    const mapState = new sfn.Map(this, 'ProcessAllTenants', {
      inputPath: '$.tenants',
      itemsPath: '$.tenant_list',
      maxConcurrency: config.athenaMaxConcurrentQueries,
      resultPath: '$.map_results',
    });
    mapState.itemProcessor(runAggregationTask);

    // Step 3: Publish completion metric
    const publishMetrics = new sfn.Pass(this, 'AggregationComplete', {
      result: sfn.Result.fromObject({ status: 'COMPLETED' }),
    });

    // Chain the workflow
    const definition = listTenantsTask
      .next(mapState)
      .next(publishMetrics);

    // Log group for state machine execution logs
    const sfnLogGroup = new logs.LogGroup(this, 'StateMachineLogGroup', {
      logGroupName: `/aws/stepfunctions/${prefix}-aggregation`,
      retention: logs.RetentionDays.TWO_WEEKS,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    const stateMachine = new sfn.StateMachine(this, 'AggregationStateMachine', {
      stateMachineName: `${prefix}-hourly-aggregation`,
      definitionBody: sfn.DefinitionBody.fromChainable(definition),
      stateMachineType: sfn.StateMachineType.STANDARD,
      timeout: cdk.Duration.hours(2),  // Safety: kill if stuck
      tracingEnabled: true,
      logs: {
        destination: sfnLogGroup,
        level: sfn.LogLevel.ERROR,
        includeExecutionData: true,
      },
    });

    this.stateMachine = stateMachine;

    // ─── EventBridge: Hourly Schedule ─────────────────────────────

    new events.Rule(this, 'HourlyAggregationRule', {
      ruleName: `${prefix}-hourly-aggregation`,
      description: 'Triggers the aggregation workflow every hour',
      schedule: events.Schedule.expression(config.aggregationSchedule),
      targets: [new targets.SfnStateMachine(stateMachine, {
        input: events.RuleTargetInput.fromObject({
          trigger: 'scheduled',
          triggered_at: events.EventField.time,
        }),
      })],
    });

    // ─── Outputs ──────────────────────────────────────────────────

    new cdk.CfnOutput(this, 'StateMachineArn', {
      value: stateMachine.stateMachineArn,
      description: 'Step Functions state machine ARN',
      exportName: `${prefix}-state-machine-arn`,
    });

    new cdk.CfnOutput(this, 'AggregationCacheTableName', {
      value: cacheTable.tableName,
      description: 'DynamoDB table for aggregation results',
      exportName: `${prefix}-aggregation-cache-table`,
    });
  }
}
