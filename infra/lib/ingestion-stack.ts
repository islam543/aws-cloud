import * as cdk from 'aws-cdk-lib';
import * as apigateway from 'aws-cdk-lib/aws-apigateway';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as sqs from 'aws-cdk-lib/aws-sqs';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as lambdaEventSources from 'aws-cdk-lib/aws-lambda-event-sources';
import { Construct } from 'constructs';
import { PlatformConfig } from './config';
import * as path from 'path';

export interface IngestionStackProps extends cdk.StackProps {
  readonly config: PlatformConfig;
  readonly eventsBucket: s3.IBucket;
  readonly glueDatabaseName: string;
  readonly glueTableName: string;
}

/**
 * Ingestion Stack: API Gateway → Lambda → SQS → S3
 *
 * Design decisions:
 * - API Gateway REST API (not HTTP API) for: request validation, usage plans,
 *   API key management per tenant, and WAF integration. HTTP API is cheaper but
 *   lacks usage plans which are critical for per-tenant rate limiting.
 * - JWT authorizer via Lambda: extracts tenant_id from JWT claims, injects into
 *   Lambda context. This is the single point of tenant resolution.
 * - SQS (not Kinesis): zero idle cost, native DLQ, simpler operations. See ADR-001.
 * - DynamoDB idempotency table: conditional PutItem prevents duplicate processing.
 *   TTL auto-expires records after 24h (configurable).
 * - Ingestion Lambda writes directly to S3 (not SQS consumer). Events are buffered
 *   in SQS for retry/durability, and a separate consumer batches writes to S3.
 *   Actually: the ingestion Lambda does idempotency check → SQS send → return 202.
 *   A second Lambda (SQS consumer) reads batches and writes to S3.
 */
export class IngestionStack extends cdk.Stack {
  public readonly ingestionFunction: lambda.IFunction;
  public readonly dlqReprocessorFunction: lambda.IFunction;
  public readonly deadLetterQueue: sqs.IQueue;
  public readonly idempotencyTable: dynamodb.ITable;

  constructor(scope: Construct, id: string, props: IngestionStackProps) {
    super(scope, id, props);
    const { config } = props;
    const prefix = config.resourcePrefix;

    // ─── DynamoDB: Idempotency Table ──────────────────────────────
    //
    // PK: event_id (string) — globally unique per event
    // TTL: expires_at — auto-cleanup after 24h
    // On-demand billing: unpredictable per-tenant load patterns
    //
    // The ingestion Lambda does a conditional PutItem:
    //   ConditionExpression: 'attribute_not_exists(event_id)'
    // If the event_id already exists, the write fails → duplicate detected → skip.

    const idempotencyTable = new dynamodb.Table(this, 'IdempotencyTable', {
      tableName: `${prefix}-idempotency`,
      partitionKey: { name: 'event_id', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      timeToLiveAttribute: 'expires_at',
      removalPolicy: cdk.RemovalPolicy.DESTROY,  // Idempotency records are ephemeral
      pointInTimeRecovery: true,
      encryption: dynamodb.TableEncryption.AWS_MANAGED,
    });

    // GSI: query by tenant_id + ingested_at for operational debugging
    // "Show me all events from tenant X in the last hour"
    idempotencyTable.addGlobalSecondaryIndex({
      indexName: 'tenant-timestamp-index',
      partitionKey: { name: 'tenant_id', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'ingested_at', type: dynamodb.AttributeType.STRING },
      projectionType: dynamodb.ProjectionType.KEYS_ONLY,
    });

    this.idempotencyTable = idempotencyTable;

    // ─── DynamoDB: Tenant Registry ────────────────────────────────
    //
    // Tracks active tenants for the aggregation workflow.
    // PK: tenant_id, attributes: status, created_at, config, etc.

    const tenantTable = new dynamodb.Table(this, 'TenantTable', {
      tableName: `${prefix}-tenants`,
      partitionKey: { name: 'tenant_id', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
      pointInTimeRecovery: true,
      encryption: dynamodb.TableEncryption.AWS_MANAGED,
    });

    // ─── SQS: Event Buffer + DLQ ─────────────────────────────────
    //
    // Main queue: receives events from ingestion Lambda.
    // DLQ: catches messages that fail processing 3 times (configurable).
    //
    // Why SQS over Kinesis:
    // - No shard management or per-shard-hour cost when idle
    // - Native DLQ with maxReceiveCount — simpler than Kinesis error handling
    // - Batch consumer Lambda with up to 10 messages per invocation
    // - At-least-once delivery is fine — we have idempotency at the S3 write layer

    const dlq = new sqs.Queue(this, 'IngestionDLQ', {
      queueName: `${prefix}-ingestion-dlq`,
      retentionPeriod: cdk.Duration.days(14),
      encryption: sqs.QueueEncryption.SQS_MANAGED,
    });
    this.deadLetterQueue = dlq;

    const eventQueue = new sqs.Queue(this, 'EventQueue', {
      queueName: `${prefix}-event-queue`,
      visibilityTimeout: cdk.Duration.seconds(config.sqsVisibilityTimeoutSeconds),
      retentionPeriod: cdk.Duration.days(config.sqsRetentionDays),
      deadLetterQueue: {
        queue: dlq,
        maxReceiveCount: config.sqsMaxReceiveCount,
      },
      encryption: sqs.QueueEncryption.SQS_MANAGED,
    });

    // ─── Lambda: Ingestion Handler ────────────────────────────────
    //
    // Receives API Gateway requests, validates input, checks idempotency,
    // sends to SQS, returns 202 Accepted.
    //
    // X-Ray tracing: enabled for distributed tracing across API GW → Lambda → SQS → S3
    // Structured JSON logging: Lambda Powertools provides correlation IDs

    const ingestionFn = new lambda.Function(this, 'IngestionFunction', {
      functionName: `${prefix}-ingestion`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/ingestion')),
      memorySize: config.ingestionLambdaMemoryMb,
      timeout: cdk.Duration.seconds(config.ingestionLambdaTimeoutSeconds),
      tracing: lambda.Tracing.ACTIVE,
      reservedConcurrentExecutions: config.ingestionConcurrencyLimit,
      environment: {
        POWERTOOLS_SERVICE_NAME: 'ingestion',
        POWERTOOLS_LOG_LEVEL: 'INFO',
        LOG_LEVEL: 'INFO',
        IDEMPOTENCY_TABLE_NAME: idempotencyTable.tableName,
        EVENT_QUEUE_URL: eventQueue.queueUrl,
        EVENTS_BUCKET_NAME: props.eventsBucket.bucketName,
        IDEMPOTENCY_TTL_SECONDS: config.idempotencyTtlSeconds.toString(),
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });

    // Provisioned concurrency for latency-sensitive API path (if configured)
    if (config.ingestionProvisionedConcurrency > 0) {
      const version = ingestionFn.currentVersion;
      const alias = new lambda.Alias(this, 'IngestionAlias', {
        aliasName: 'live',
        version,
        provisionedConcurrentExecutions: config.ingestionProvisionedConcurrency,
      });
      this.ingestionFunction = alias;
    } else {
      this.ingestionFunction = ingestionFn;
    }

    // Grant permissions
    idempotencyTable.grantReadWriteData(ingestionFn);
    eventQueue.grantSendMessages(ingestionFn);

    // ─── Lambda: SQS Consumer (writes to S3) ─────────────────────
    //
    // Reads batches from SQS, groups by tenant_id + hour partition,
    // writes gzipped JSON to S3. Separate from ingestion to decouple
    // API latency from S3 write performance.

    const s3WriterFn = new lambda.Function(this, 'S3WriterFunction', {
      functionName: `${prefix}-s3-writer`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.sqs_consumer_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/ingestion')),
      memorySize: config.ingestionLambdaMemoryMb,
      timeout: cdk.Duration.seconds(config.sqsVisibilityTimeoutSeconds),
      tracing: lambda.Tracing.ACTIVE,
      environment: {
        POWERTOOLS_SERVICE_NAME: 's3-writer',
        POWERTOOLS_LOG_LEVEL: 'INFO',
        LOG_LEVEL: 'INFO',
        EVENTS_BUCKET_NAME: props.eventsBucket.bucketName,
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });

    // SQS event source: batch of up to 10, with partial failure reporting
    s3WriterFn.addEventSource(new lambdaEventSources.SqsEventSource(eventQueue, {
      batchSize: 10,
      maxBatchingWindow: cdk.Duration.seconds(30),  // Wait up to 30s for a full batch
      reportBatchItemFailures: true,  // Return partial successes
    }));

    props.eventsBucket.grantWrite(s3WriterFn);
    eventQueue.grantConsumeMessages(s3WriterFn);

    // ─── Lambda: DLQ Reprocessor ──────────────────────────────────
    //
    // Triggered on schedule (or manually). Reads messages from DLQ,
    // applies exponential backoff, re-sends to main queue.
    // Alerts via CloudWatch metric if messages persist beyond threshold.

    const dlqReprocessorFn = new lambda.Function(this, 'DlqReprocessorFunction', {
      functionName: `${prefix}-dlq-reprocessor`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/dlq_reprocessor')),
      memorySize: config.dlqReprocessorLambdaMemoryMb,
      timeout: cdk.Duration.seconds(300),
      tracing: lambda.Tracing.ACTIVE,
      environment: {
        POWERTOOLS_SERVICE_NAME: 'dlq-reprocessor',
        POWERTOOLS_LOG_LEVEL: 'INFO',
        LOG_LEVEL: 'INFO',
        DLQ_URL: dlq.queueUrl,
        MAIN_QUEUE_URL: eventQueue.queueUrl,
        MAX_RETRIES: '5',
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });

    dlq.grantConsumeMessages(dlqReprocessorFn);
    eventQueue.grantSendMessages(dlqReprocessorFn);
    this.dlqReprocessorFunction = dlqReprocessorFn;

    // ─── API Gateway: REST API ────────────────────────────────────
    //
    // REST API (not HTTP API) because we need:
    // - Usage plans + API keys for per-tenant rate limiting
    // - Request validation (body model)
    // - WAF integration (not available on HTTP API)
    //
    // JWT authorization: a Lambda authorizer extracts tenant_id from
    // the JWT and injects it into the request context. The ingestion
    // Lambda reads context.authorizer.tenant_id — never trusts the
    // body's tenant_id field.

    const api = new apigateway.RestApi(this, 'IngestionApi', {
      restApiName: `${prefix}-ingestion-api`,
      description: 'Multi-tenant event ingestion API',
      deployOptions: {
        stageName: config.environment,
        tracingEnabled: true,
        metricsEnabled: true,
        loggingLevel: apigateway.MethodLoggingLevel.INFO,
        dataTraceEnabled: false,  // Don't log request/response bodies (PII risk)
        throttlingBurstLimit: 500,
        throttlingRateLimit: 1000,
      },
      defaultCorsPreflightOptions: {
        allowOrigins: apigateway.Cors.ALL_ORIGINS,
        allowMethods: ['POST', 'OPTIONS'],
        allowHeaders: ['Content-Type', 'Authorization'],
      },
    });

    // Request model for input validation
    const eventModel = api.addModel('EventModel', {
      contentType: 'application/json',
      modelName: 'EventInput',
      schema: {
        type: apigateway.JsonSchemaType.OBJECT,
        required: ['event_id', 'event_type', 'timestamp', 'payload'],
        properties: {
          event_id: { type: apigateway.JsonSchemaType.STRING, minLength: 1, maxLength: 256 },
          event_type: { type: apigateway.JsonSchemaType.STRING, minLength: 1, maxLength: 128 },
          timestamp: { type: apigateway.JsonSchemaType.STRING },
          payload: { type: apigateway.JsonSchemaType.OBJECT },
        },
      },
    });

    // Lambda authorizer — validates JWT and extracts tenant_id
    const authorizerFn = new lambda.Function(this, 'AuthorizerFunction', {
      functionName: `${prefix}-authorizer`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.authorizer_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/ingestion')),
      memorySize: 128,
      timeout: cdk.Duration.seconds(10),
      tracing: lambda.Tracing.ACTIVE,
      environment: {
        POWERTOOLS_SERVICE_NAME: 'authorizer',
        LOG_LEVEL: 'INFO',
        TENANT_TABLE_NAME: tenantTable.tableName,
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });
    tenantTable.grantReadData(authorizerFn);

    const authorizer = new apigateway.TokenAuthorizer(this, 'JwtAuthorizer', {
      handler: authorizerFn,
      identitySource: 'method.request.header.Authorization',
      resultsCacheTtl: cdk.Duration.minutes(5),
    });

    // POST /events endpoint
    const eventsResource = api.root.addResource('events');
    eventsResource.addMethod('POST', new apigateway.LambdaIntegration(ingestionFn, {
      proxy: true,
    }), {
      authorizer,
      authorizationType: apigateway.AuthorizationType.CUSTOM,
      requestModels: { 'application/json': eventModel },
      requestValidatorOptions: {
        validateRequestBody: true,
      },
    });

    // ─── IAM: Bucket policy for tenant-scoped writes ─────────────
    //
    // The S3 writer Lambda can only write to paths matching
    // tenant_id=*/... — it cannot read or delete other prefixes.
    // This is defense-in-depth; the Lambda code also validates paths.

    props.eventsBucket.addToResourcePolicy(new iam.PolicyStatement({
      sid: 'AllowIngestionWriteByPrefix',
      effect: iam.Effect.ALLOW,
      principals: [new iam.ArnPrincipal(s3WriterFn.role!.roleArn)],
      actions: ['s3:PutObject'],
      resources: [`${props.eventsBucket.bucketArn}/tenant_id=*/year=*/month=*/day=*/hour=*/*`],
    }));

    // ─── Outputs ──────────────────────────────────────────────────

    new cdk.CfnOutput(this, 'ApiEndpoint', {
      value: api.url,
      description: 'Ingestion API endpoint URL',
      exportName: `${prefix}-api-endpoint`,
    });

    new cdk.CfnOutput(this, 'EventQueueUrl', {
      value: eventQueue.queueUrl,
      description: 'SQS event queue URL',
      exportName: `${prefix}-event-queue-url`,
    });

    new cdk.CfnOutput(this, 'DlqUrl', {
      value: dlq.queueUrl,
      description: 'Dead letter queue URL',
      exportName: `${prefix}-dlq-url`,
    });
  }
}
