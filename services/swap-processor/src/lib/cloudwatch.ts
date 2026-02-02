/**
 * CloudWatch Metrics for Swap Processor
 */

import {
  CloudWatchClient,
  PutMetricDataCommand,
  StandardUnit,
  MetricDatum,
} from '@aws-sdk/client-cloudwatch';

const NAMESPACE = 'MeteoraStream/Services';
const SERVICE_NAME = 'swap-processor';
const BATCH_SIZE = 20;
const FLUSH_INTERVAL_MS = 60000;

let cloudwatch: CloudWatchClient | null = null;
const buffer: MetricDatum[] = [];
let flushTimer: NodeJS.Timeout | null = null;

function getClient(): CloudWatchClient {
  if (!cloudwatch) {
    cloudwatch = new CloudWatchClient({
      region: process.env.AWS_REGION || 'us-east-1',
    });
  }
  return cloudwatch;
}

function startFlushTimer(): void {
  if (flushTimer) return;
  flushTimer = setInterval(() => {
    flushMetrics().catch((err) => {
      console.error('[CloudWatch] Flush error:', err);
    });
  }, FLUSH_INTERVAL_MS);
  flushTimer.unref();
}

export async function flushMetrics(): Promise<void> {
  if (buffer.length === 0) return;

  const metricsToSend = buffer.splice(0, buffer.length);
  const client = getClient();

  for (let i = 0; i < metricsToSend.length; i += BATCH_SIZE) {
    const batch = metricsToSend.slice(i, i + BATCH_SIZE);
    try {
      await client.send(
        new PutMetricDataCommand({
          Namespace: NAMESPACE,
          MetricData: batch,
        })
      );
    } catch (error) {
      console.error('[CloudWatch] Failed to send metrics batch:', error);
    }
  }
}

function addMetric(metric: MetricDatum): void {
  buffer.push(metric);
  startFlushTimer();
  if (buffer.length >= BATCH_SIZE * 5) {
    flushMetrics().catch(() => {});
  }
}

export function recordSwapsProcessed(count: number, source: 'DBC' | 'DAMM_V2'): void {
  addMetric({
    MetricName: 'SwapsProcessed',
    Value: count,
    Unit: StandardUnit.Count,
    Timestamp: new Date(),
    Dimensions: [
      { Name: 'Service', Value: SERVICE_NAME },
      { Name: 'Source', Value: source },
    ],
  });
}

export function recordFeesTracked(count: number, source: 'DBC' | 'DAMM_V2'): void {
  addMetric({
    MetricName: 'FeesTracked',
    Value: count,
    Unit: StandardUnit.Count,
    Timestamp: new Date(),
    Dimensions: [
      { Name: 'Service', Value: SERVICE_NAME },
      { Name: 'Source', Value: source },
    ],
  });
}

export function recordErrors(count: number): void {
  addMetric({
    MetricName: 'Errors',
    Value: count,
    Unit: StandardUnit.Count,
    Timestamp: new Date(),
    Dimensions: [{ Name: 'Service', Value: SERVICE_NAME }],
  });
}

export async function shutdownMetrics(): Promise<void> {
  if (flushTimer) {
    clearInterval(flushTimer);
    flushTimer = null;
  }
  await flushMetrics();
}
