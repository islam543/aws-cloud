#!/usr/bin/env node
import * as cdk from 'aws-cdk-lib';
import { loadConfig } from '../lib/config';
import { StorageStack } from '../lib/storage-stack';
import { IngestionStack } from '../lib/ingestion-stack';
import { ProcessingStack } from '../lib/processing-stack';
import { ServingStack } from '../lib/serving-stack';
import { MonitoringStack } from '../lib/monitoring-stack';

const app = new cdk.App();
const config = loadConfig();

const env: cdk.Environment = {
  account: process.env.CDK_DEFAULT_ACCOUNT,
  region: config.region,
};

// Tags applied to every resource in every stack
const commonTags: Record<string, string> = {
  Project: 'EventAnalyticsPlatform',
  Environment: config.environment,
  ManagedBy: 'CDK',
};

// --- Stack instantiation (order matters for cross-stack references) ---

const storageStack = new StorageStack(app, `${config.resourcePrefix}-storage`, {
  env,
  config,
  description: 'S3 data lake, Glue catalog, and raw event storage',
});

const ingestionStack = new IngestionStack(app, `${config.resourcePrefix}-ingestion`, {
  env,
  config,
  eventsBucket: storageStack.eventsBucket,
  glueDatabaseName: storageStack.glueDatabaseName,
  glueTableName: storageStack.glueTableName,
  description: 'API Gateway, ingestion Lambda, SQS buffer, DynamoDB idempotency table',
});
ingestionStack.addDependency(storageStack);

const processingStack = new ProcessingStack(app, `${config.resourcePrefix}-processing`, {
  env,
  config,
  eventsBucket: storageStack.eventsBucket,
  glueDatabaseName: storageStack.glueDatabaseName,
  glueTableName: storageStack.glueTableName,
  description: 'Step Functions orchestration, aggregation Lambda, EventBridge schedule',
});
processingStack.addDependency(storageStack);

const servingStack = new ServingStack(app, `${config.resourcePrefix}-serving`, {
  env,
  config,
  eventsBucket: storageStack.eventsBucket,
  glueDatabaseName: storageStack.glueDatabaseName,
  glueTableName: storageStack.glueTableName,
  aggregationCacheTable: processingStack.aggregationCacheTable,
  description: 'Query API Lambda, API Gateway endpoint, Athena workgroup',
});
servingStack.addDependency(processingStack);

const monitoringStack = new MonitoringStack(app, `${config.resourcePrefix}-monitoring`, {
  env,
  config,
  ingestionFunction: ingestionStack.ingestionFunction,
  aggregationFunction: processingStack.aggregationFunction,
  queryApiFunction: servingStack.queryApiFunction,
  dlqReprocessorFunction: ingestionStack.dlqReprocessorFunction,
  ingestionDlq: ingestionStack.deadLetterQueue,
  stepFunctionsDlq: processingStack.stepFunctionsDlq,
  stateMachine: processingStack.stateMachine,
  description: 'CloudWatch alarms, dashboards, and operational metrics',
});
monitoringStack.addDependency(ingestionStack);
monitoringStack.addDependency(processingStack);
monitoringStack.addDependency(servingStack);

// Apply tags to all stacks
for (const stack of [storageStack, ingestionStack, processingStack, servingStack, monitoringStack]) {
  for (const [key, value] of Object.entries(commonTags)) {
    cdk.Tags.of(stack).add(key, value);
  }
}

app.synth();
