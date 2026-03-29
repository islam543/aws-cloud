import * as cdk from 'aws-cdk-lib';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as glue from 'aws-cdk-lib/aws-glue';
import { Construct } from 'constructs';
import { PlatformConfig } from './config';

export interface StorageStackProps extends cdk.StackProps {
  readonly config: PlatformConfig;
}

/**
 * Storage Stack: S3 data lake + Glue Data Catalog
 *
 * Design decisions:
 * - Versioning ON: protects against accidental overwrites and enables point-in-time recovery.
 * - Public access blocked at bucket level: defense-in-depth beyond IAM.
 * - Lifecycle: Standard → Glacier after 90 days (configurable). Raw event data is write-once,
 *   read-rarely after aggregation. Glacier saves ~80% on storage cost.
 * - Server-side encryption with S3-managed keys (SSE-S3). KMS adds cost per request
 *   and is only needed if you require cross-account key policies or BYOK.
 * - Glue catalog table uses partition projection: Athena resolves partitions at query time
 *   without a Glue crawler. This eliminates crawler cost and latency for new partitions.
 */
export class StorageStack extends cdk.Stack {
  public readonly eventsBucket: s3.IBucket;
  public readonly glueDatabaseName: string;
  public readonly glueTableName: string;

  constructor(scope: Construct, id: string, props: StorageStackProps) {
    super(scope, id, props);
    const { config } = props;
    const prefix = config.resourcePrefix;

    // ─── S3 Bucket: Raw Event Data Lake ───────────────────────────

    const bucket = new s3.Bucket(this, 'EventsBucket', {
      bucketName: `${prefix}-events-${this.account}-${this.region}`,
      versioned: true,
      encryption: s3.BucketEncryption.S3_MANAGED,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      enforceSSL: true,
      removalPolicy: cdk.RemovalPolicy.RETAIN,  // Never auto-delete a data lake
      autoDeleteObjects: false,

      lifecycleRules: [
        {
          id: 'glacier-transition',
          enabled: true,
          transitions: [
            {
              storageClass: s3.StorageClass.GLACIER,
              transitionAfter: cdk.Duration.days(config.s3GlacierTransitionDays),
            },
          ],
          // Optional expiration — only if explicitly configured (0 = never)
          ...(config.s3ExpirationDays > 0 && {
            expiration: cdk.Duration.days(config.s3ExpirationDays),
          }),
        },
        {
          id: 'abort-incomplete-multipart',
          enabled: true,
          abortIncompleteMultipartUploadAfter: cdk.Duration.days(7),
        },
      ],

      // Intelligent-Tiering as a secondary rule for athena-results prefix
      // (query results are accessed unpredictably)
      intelligentTieringConfigurations: [
        {
          name: 'athena-results-tiering',
          prefix: config.athenaResultPrefix,
          archiveAccessTierTime: cdk.Duration.days(90),
          deepArchiveAccessTierTime: cdk.Duration.days(180),
        },
      ],
    });

    this.eventsBucket = bucket;

    // ─── Glue Data Catalog: Database ──────────────────────────────

    const databaseName = `${prefix.replace(/-/g, '_')}_events_db`;
    this.glueDatabaseName = databaseName;

    new glue.CfnDatabase(this, 'GlueDatabase', {
      catalogId: this.account,
      databaseInput: {
        name: databaseName,
        description: 'Event analytics platform - raw event data catalog',
      },
    });

    // ─── Glue Table with Partition Projection ─────────────────────
    //
    // Partition projection eliminates the need for a Glue crawler.
    // Athena infers partition values from the projection config at query time.
    // Partition scheme: tenant_id / year / month / day / hour
    //
    // This is critical for multi-tenant isolation: Athena can prune partitions
    // to scan only one tenant's data when WHERE tenant_id = 'X' is specified.

    const tableName = 'raw_events';
    this.glueTableName = tableName;

    new glue.CfnTable(this, 'RawEventsTable', {
      catalogId: this.account,
      databaseName: databaseName,
      tableInput: {
        name: tableName,
        description: 'Raw ingested events partitioned by tenant, date, and hour',
        tableType: 'EXTERNAL_TABLE',
        parameters: {
          // Partition projection configuration
          'projection.enabled': 'true',
          'projection.tenant_id.type': 'injected',  // Passed at query time
          'projection.year.type': 'integer',
          'projection.year.range': '2024,2030',
          'projection.month.type': 'integer',
          'projection.month.range': '1,12',
          'projection.month.digits': '2',
          'projection.day.type': 'integer',
          'projection.day.range': '1,31',
          'projection.day.digits': '2',
          'projection.hour.type': 'integer',
          'projection.hour.range': '0,23',
          'projection.hour.digits': '2',
          'storage.location.template':
            `s3://${bucket.bucketName}/tenant_id=\${tenant_id}/year=\${year}/month=\${month}/day=\${day}/hour=\${hour}/`,
          'classification': 'json',
          'compressionType': 'gzip',
        },
        storageDescriptor: {
          location: `s3://${bucket.bucketName}/`,
          inputFormat: 'org.apache.hadoop.mapred.TextInputFormat',
          outputFormat: 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat',
          serdeInfo: {
            serializationLibrary: 'org.openx.data.jsonserde.JsonSerDe',
            parameters: {
              'ignore.malformed.json': 'true',
              'case.insensitive': 'true',
            },
          },
          columns: [
            { name: 'event_id', type: 'string', comment: 'Globally unique event identifier' },
            { name: 'event_type', type: 'string', comment: 'Event category (page_view, click, etc.)' },
            { name: 'timestamp', type: 'string', comment: 'ISO 8601 event timestamp' },
            { name: 'payload', type: 'string', comment: 'JSON-encoded event payload' },
            { name: 'ingested_at', type: 'string', comment: 'ISO 8601 ingestion timestamp' },
          ],
        },
        partitionKeys: [
          { name: 'tenant_id', type: 'string' },
          { name: 'year', type: 'int' },
          { name: 'month', type: 'int' },
          { name: 'day', type: 'int' },
          { name: 'hour', type: 'int' },
        ],
      },
    });

    // ─── Outputs ──────────────────────────────────────────────────

    new cdk.CfnOutput(this, 'EventsBucketName', {
      value: bucket.bucketName,
      description: 'S3 bucket for raw event storage',
      exportName: `${prefix}-events-bucket-name`,
    });

    new cdk.CfnOutput(this, 'GlueDatabaseOutput', {
      value: databaseName,
      description: 'Glue database name for Athena queries',
      exportName: `${prefix}-glue-database-name`,
    });
  }
}
