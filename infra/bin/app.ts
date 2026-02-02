#!/usr/bin/env node
import 'source-map-support/register';
import * as cdk from 'aws-cdk-lib';
import { MeteoraStreamStack } from '../lib/meteora-stream-stack';

const app = new cdk.App();

// Get environment from context or default
const environment = app.node.tryGetContext('environment') || 'dev';

new MeteoraStreamStack(app, `MeteoraStream-${environment}`, {
  env: {
    account: process.env.CDK_DEFAULT_ACCOUNT,
    region: process.env.CDK_DEFAULT_REGION || 'us-east-1',
  },
  environment,
  description: `Meteora Stream Microservices (${environment})`,
});
