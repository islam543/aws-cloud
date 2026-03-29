/**
 * Centralized, parameterized configuration for the Event Analytics Platform.
 *
 * All tunables are driven by environment variables or sensible defaults.
 * No hardcoded account IDs or credentials anywhere.
 */

export interface PlatformConfig {
  /** Deployment environment name */
  readonly environment: string;
  /** AWS region — resolved at synth time */
  readonly region: string;
  /** Prefix for all resource names to avoid collisions */
  readonly resourcePrefix: string;

  // --- Tenant configuration ---
  /** Expected number of tenants (used for capacity planning, not hard limits) */
  readonly expectedTenantCount: number;

  // --- Ingestion ---
  /** Max Lambda concurrency for the ingestion function */
  readonly ingestionConcurrencyLimit: number;
  /** SQS visibility timeout in seconds */
  readonly sqsVisibilityTimeoutSeconds: number;
  /** SQS message retention in days */
  readonly sqsRetentionDays: number;
  /** Max receive count before message goes to DLQ */
  readonly sqsMaxReceiveCount: number;

  // --- Storage ---
  /** Days before transitioning S3 objects to Glacier */
  readonly s3GlacierTransitionDays: number;
  /** Days before expiring S3 objects entirely (0 = never) */
  readonly s3ExpirationDays: number;

  // --- Processing ---
  /** Aggregation schedule (EventBridge cron expression) */
  readonly aggregationSchedule: string;
  /** Athena query result location prefix */
  readonly athenaResultPrefix: string;
  /** Max concurrent Athena queries per aggregation run */
  readonly athenaMaxConcurrentQueries: number;

  // --- Lambda ---
  /** Memory in MB for ingestion Lambda */
  readonly ingestionLambdaMemoryMb: number;
  /** Memory in MB for aggregation Lambda */
  readonly aggregationLambdaMemoryMb: number;
  /** Memory in MB for query API Lambda */
  readonly queryApiLambdaMemoryMb: number;
  /** Memory in MB for DLQ reprocessor Lambda */
  readonly dlqReprocessorLambdaMemoryMb: number;
  /** Timeout in seconds for ingestion Lambda */
  readonly ingestionLambdaTimeoutSeconds: number;
  /** Timeout in seconds for aggregation Lambda (longer — waits for Athena) */
  readonly aggregationLambdaTimeoutSeconds: number;
  /** Provisioned concurrency for ingestion Lambda (0 = disabled) */
  readonly ingestionProvisionedConcurrency: number;

  // --- DynamoDB ---
  /** TTL in seconds for idempotency records */
  readonly idempotencyTtlSeconds: number;
  /** TTL in seconds for aggregation cache records */
  readonly aggregationCacheTtlSeconds: number;

  // --- Monitoring ---
  /** Error rate threshold (count) to trigger alarm */
  readonly errorAlarmThreshold: number;
  /** DLQ depth threshold to trigger alarm */
  readonly dlqDepthAlarmThreshold: number;
  /** P99 latency threshold in ms for ingestion Lambda */
  readonly latencyAlarmThresholdMs: number;
}

/**
 * Load configuration from environment variables with sensible defaults.
 * Every value is overridable at deploy time via:
 *   PLATFORM_ENV=staging cdk deploy --all
 */
export function loadConfig(): PlatformConfig {
  const env = process.env.PLATFORM_ENV || 'dev';

  return {
    environment: env,
    region: process.env.CDK_DEFAULT_REGION || process.env.AWS_REGION || 'us-east-1',
    resourcePrefix: `evtplat-${env}`,

    // Tenant
    expectedTenantCount: intEnv('TENANT_COUNT', 100),

    // Ingestion
    ingestionConcurrencyLimit: intEnv('INGESTION_CONCURRENCY', 100),
    sqsVisibilityTimeoutSeconds: intEnv('SQS_VISIBILITY_TIMEOUT', 300),
    sqsRetentionDays: intEnv('SQS_RETENTION_DAYS', 14),
    sqsMaxReceiveCount: intEnv('SQS_MAX_RECEIVE_COUNT', 3),

    // Storage
    s3GlacierTransitionDays: intEnv('S3_GLACIER_DAYS', 90),
    s3ExpirationDays: intEnv('S3_EXPIRATION_DAYS', 0),

    // Processing
    aggregationSchedule: process.env.AGGREGATION_SCHEDULE || 'rate(1 hour)',
    athenaResultPrefix: 'athena-results/',
    athenaMaxConcurrentQueries: intEnv('ATHENA_MAX_CONCURRENT', 10),

    // Lambda
    ingestionLambdaMemoryMb: intEnv('INGESTION_LAMBDA_MEMORY', 256),
    aggregationLambdaMemoryMb: intEnv('AGGREGATION_LAMBDA_MEMORY', 512),
    queryApiLambdaMemoryMb: intEnv('QUERY_API_LAMBDA_MEMORY', 256),
    dlqReprocessorLambdaMemoryMb: intEnv('DLQ_REPROCESSOR_LAMBDA_MEMORY', 256),
    ingestionLambdaTimeoutSeconds: intEnv('INGESTION_LAMBDA_TIMEOUT', 30),
    aggregationLambdaTimeoutSeconds: intEnv('AGGREGATION_LAMBDA_TIMEOUT', 600),
    ingestionProvisionedConcurrency: intEnv('INGESTION_PROVISIONED_CONCURRENCY', 0),

    // DynamoDB
    idempotencyTtlSeconds: intEnv('IDEMPOTENCY_TTL', 86400),       // 24 hours
    aggregationCacheTtlSeconds: intEnv('AGG_CACHE_TTL', 7200),     // 2 hours

    // Monitoring
    errorAlarmThreshold: intEnv('ERROR_ALARM_THRESHOLD', 5),
    dlqDepthAlarmThreshold: intEnv('DLQ_DEPTH_ALARM_THRESHOLD', 10),
    latencyAlarmThresholdMs: intEnv('LATENCY_ALARM_THRESHOLD_MS', 5000),
  };
}

function intEnv(name: string, defaultValue: number): number {
  const val = process.env[name];
  if (val === undefined) return defaultValue;
  const parsed = parseInt(val, 10);
  if (isNaN(parsed)) {
    throw new Error(`Environment variable ${name}="${val}" is not a valid integer`);
  }
  return parsed;
}
