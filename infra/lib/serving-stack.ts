import * as cdk from 'aws-cdk-lib';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as apigateway from 'aws-cdk-lib/aws-apigateway';
import * as athena from 'aws-cdk-lib/aws-athena';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import { Construct } from 'constructs';
import { PlatformConfig } from './config';
import * as path from 'path';

export interface ServingStackProps extends cdk.StackProps {
  readonly config: PlatformConfig;
  readonly eventsBucket: s3.IBucket;
  readonly glueDatabaseName: string;
  readonly glueTableName: string;
  readonly aggregationCacheTable: dynamodb.ITable;
}

/**
 * Serving Stack: Athena Workgroup + Query API Lambda + API Gateway
 *
 * Read path:
 *   GET /api/metrics?tenant_id=X&from=...&to=...&event_type=...
 *     → Lambda reads DynamoDB cache (fast path, <50ms)
 *     → If cache miss: falls back to Athena query (slow path, 2-10s)
 *
 * Why Athena (not Redshift Serverless):
 * - Pay-per-query: $5/TB scanned. With partition pruning on tenant_id + time,
 *   typical hourly aggregation scans <1MB → costs fractions of a cent.
 * - No idle cost: Redshift Serverless charges RPU-hours even when idle.
 * - Partition projection: no crawler needed, instant partition discovery.
 * - At our scale (100 tenants, hourly aggregation), Athena is 10-100x cheaper
 *   than Redshift Serverless which has a minimum of 8 RPU ($0.375/RPU-hour).
 *
 * Athena workgroup enforces:
 * - Per-query data scan limit (prevents runaway queries)
 * - Result encryption
 * - Query result location
 */
export class ServingStack extends cdk.Stack {
  public readonly queryApiFunction: lambda.IFunction;

  constructor(scope: Construct, id: string, props: ServingStackProps) {
    super(scope, id, props);
    const { config } = props;
    const prefix = config.resourcePrefix;

    // ─── Athena Workgroup ─────────────────────────────────────────
    //
    // Workgroup enforces:
    // - Result location: s3://bucket/athena-results/
    // - Per-query scan limit: 100MB (prevents accidental full-table scan)
    // - Encryption: SSE-S3
    // - Publish metrics to CloudWatch for cost monitoring

    const workgroup = new athena.CfnWorkGroup(this, 'AthenaWorkgroup', {
      name: `${prefix}-analytics`,
      description: 'Workgroup for event analytics queries with cost controls',
      state: 'ENABLED',
      workGroupConfiguration: {
        enforceWorkGroupConfiguration: true,
        publishCloudWatchMetricsEnabled: true,
        resultConfiguration: {
          outputLocation: `s3://${props.eventsBucket.bucketName}/${config.athenaResultPrefix}`,
          encryptionConfiguration: {
            encryptionOption: 'SSE_S3',
          },
        },
        bytesScannedCutoffPerQuery: 100 * 1024 * 1024,  // 100MB per-query limit
        engineVersion: {
          selectedEngineVersion: 'Athena engine version 3',
        },
      },
      recursiveDeleteOption: true,
    });

    // ─── Lambda: Query API Handler ────────────────────────────────
    //
    // Serves aggregated metrics via REST API.
    // Strategy:
    // 1. Extract tenant_id from JWT (authorizer context) — never trust query params
    // 2. Query DynamoDB cache table using GSI (tenant-time-index)
    // 3. If cache hit: return immediately (<50ms)
    // 4. If cache miss: fall back to Athena query (2-10s, expensive)
    // 5. Populate cache on miss for next request

    const queryApiFn = new lambda.Function(this, 'QueryApiFunction', {
      functionName: `${prefix}-query-api`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.lambda_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/query_api')),
      memorySize: config.queryApiLambdaMemoryMb,
      timeout: cdk.Duration.seconds(30),
      tracing: lambda.Tracing.ACTIVE,
      environment: {
        POWERTOOLS_SERVICE_NAME: 'query-api',
        POWERTOOLS_LOG_LEVEL: 'INFO',
        LOG_LEVEL: 'INFO',
        CACHE_TABLE_NAME: props.aggregationCacheTable.tableName,
        GLUE_DATABASE_NAME: props.glueDatabaseName,
        GLUE_TABLE_NAME: props.glueTableName,
        EVENTS_BUCKET_NAME: props.eventsBucket.bucketName,
        ATHENA_WORKGROUP: workgroup.name,
        ATHENA_RESULT_PREFIX: config.athenaResultPrefix,
        CACHE_TTL_SECONDS: config.aggregationCacheTtlSeconds.toString(),
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });

    this.queryApiFunction = queryApiFn;

    // DynamoDB read (cache) + write (cache population on miss)
    props.aggregationCacheTable.grantReadWriteData(queryApiFn);

    // Athena permissions for cache-miss fallback
    queryApiFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'AllowAthenaQuery',
      actions: [
        'athena:StartQueryExecution',
        'athena:GetQueryExecution',
        'athena:GetQueryResults',
      ],
      resources: [
        `arn:aws:athena:${this.region}:${this.account}:workgroup/${workgroup.name}`,
      ],
    }));

    queryApiFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'AllowGlueCatalogRead',
      actions: ['glue:GetDatabase', 'glue:GetTable', 'glue:GetPartitions'],
      resources: [
        `arn:aws:glue:${this.region}:${this.account}:catalog`,
        `arn:aws:glue:${this.region}:${this.account}:database/${props.glueDatabaseName}`,
        `arn:aws:glue:${this.region}:${this.account}:table/${props.glueDatabaseName}/${props.glueTableName}`,
      ],
    }));

    props.eventsBucket.grantRead(queryApiFn);
    props.eventsBucket.grantWrite(queryApiFn, `${config.athenaResultPrefix}*`);

    // ─── API Gateway: Query API ───────────────────────────────────

    const api = new apigateway.RestApi(this, 'QueryApi', {
      restApiName: `${prefix}-query-api`,
      description: 'Multi-tenant analytics query API',
      deployOptions: {
        stageName: config.environment,
        tracingEnabled: true,
        metricsEnabled: true,
        loggingLevel: apigateway.MethodLoggingLevel.INFO,
        dataTraceEnabled: false,
        throttlingBurstLimit: 200,
        throttlingRateLimit: 500,
      },
    });

    // JWT authorizer (reuse same pattern as ingestion)
    const authorizerFn = new lambda.Function(this, 'QueryAuthorizerFunction', {
      functionName: `${prefix}-query-authorizer`,
      runtime: lambda.Runtime.PYTHON_3_12,
      handler: 'handler.authorizer_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../lambdas/ingestion')),
      memorySize: 128,
      timeout: cdk.Duration.seconds(10),
      tracing: lambda.Tracing.ACTIVE,
      environment: {
        POWERTOOLS_SERVICE_NAME: 'query-authorizer',
        LOG_LEVEL: 'INFO',
        TENANT_TABLE_NAME: `${prefix}-tenants`,
      },
      logRetention: logs.RetentionDays.TWO_WEEKS,
    });

    // Grant read access to tenant table
    queryApiFn.addToRolePolicy(new iam.PolicyStatement({
      sid: 'AllowTenantTableRead',
      actions: ['dynamodb:GetItem'],
      resources: [
        `arn:aws:dynamodb:${this.region}:${this.account}:table/${prefix}-tenants`,
      ],
    }));

    const authorizer = new apigateway.TokenAuthorizer(this, 'QueryJwtAuthorizer', {
      handler: authorizerFn,
      identitySource: 'method.request.header.Authorization',
      resultsCacheTtl: cdk.Duration.minutes(5),
    });

    // GET /metrics
    const metricsResource = api.root.addResource('metrics');
    metricsResource.addMethod('GET', new apigateway.LambdaIntegration(queryApiFn, {
      proxy: true,
    }), {
      authorizer,
      authorizationType: apigateway.AuthorizationType.CUSTOM,
      requestParameters: {
        'method.request.querystring.from': false,
        'method.request.querystring.to': false,
        'method.request.querystring.event_type': false,
      },
    });

    // ─── Outputs ──────────────────────────────────────────────────

    new cdk.CfnOutput(this, 'QueryApiEndpoint', {
      value: api.url,
      description: 'Query API endpoint URL',
      exportName: `${prefix}-query-api-endpoint`,
    });

    new cdk.CfnOutput(this, 'AthenaWorkgroupName', {
      value: workgroup.name,
      description: 'Athena workgroup name',
      exportName: `${prefix}-athena-workgroup`,
    });
  }
}
