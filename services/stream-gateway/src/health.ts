/**
 * Health check server for ECS/ALB health checks
 */

import { createServer, IncomingMessage, ServerResponse, Server } from 'http';

export interface HealthStatus {
  status: 'healthy' | 'unhealthy' | 'degraded';
  uptime: number;
  lastHeartbeat: number;
  connections: {
    laserstream: boolean;
    kinesis: boolean;
  };
  metrics: {
    transactionsProcessed: number;
    errorsLast5Min: number;
  };
}

export class HealthServer {
  private server: Server;
  private startTime: number;
  private lastHeartbeat: number = 0;
  private laserstreamConnected: boolean = false;
  private kinesisConnected: boolean = true; // Assume connected until proven otherwise
  private transactionsProcessed: number = 0;
  private errors: { timestamp: number }[] = [];
  private readonly STARTUP_GRACE_PERIOD_MS = 120000; // 2 minutes grace period

  constructor(private port: number = 3000) {
    this.startTime = Date.now();

    this.server = createServer((req: IncomingMessage, res: ServerResponse) => {
      if (req.url === '/health' && req.method === 'GET') {
        this.handleHealthCheck(res);
      } else if (req.url === '/metrics' && req.method === 'GET') {
        this.handleMetrics(res);
      } else {
        res.writeHead(404);
        res.end('Not Found');
      }
    });
  }

  private handleHealthCheck(res: ServerResponse): void {
    const status = this.getHealthStatus();
    const httpStatus = status.status === 'healthy' ? 200 : status.status === 'degraded' ? 200 : 503;

    res.writeHead(httpStatus, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(status));
  }

  private handleMetrics(res: ServerResponse): void {
    // Prometheus-style metrics
    const metrics = [
      `# HELP stream_gateway_uptime_seconds Time since service started`,
      `# TYPE stream_gateway_uptime_seconds gauge`,
      `stream_gateway_uptime_seconds ${(Date.now() - this.startTime) / 1000}`,
      ``,
      `# HELP stream_gateway_transactions_total Total transactions processed`,
      `# TYPE stream_gateway_transactions_total counter`,
      `stream_gateway_transactions_total ${this.transactionsProcessed}`,
      ``,
      `# HELP stream_gateway_laserstream_connected Laserstream connection status`,
      `# TYPE stream_gateway_laserstream_connected gauge`,
      `stream_gateway_laserstream_connected ${this.laserstreamConnected ? 1 : 0}`,
      ``,
      `# HELP stream_gateway_errors_5min Errors in last 5 minutes`,
      `# TYPE stream_gateway_errors_5min gauge`,
      `stream_gateway_errors_5min ${this.getErrorsLast5Min()}`,
    ].join('\n');

    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(metrics);
  }

  private getErrorsLast5Min(): number {
    const fiveMinAgo = Date.now() - 5 * 60 * 1000;
    this.errors = this.errors.filter(e => e.timestamp > fiveMinAgo);
    return this.errors.length;
  }

  getHealthStatus(): HealthStatus {
    const now = Date.now();
    const heartbeatStale = now - this.lastHeartbeat > 60000; // No heartbeat in 60s
    const inStartupGracePeriod = now - this.startTime < this.STARTUP_GRACE_PERIOD_MS;

    let status: HealthStatus['status'] = 'healthy';

    // During startup grace period, report healthy to pass ECS health checks
    // This gives time for Laserstream connection to establish
    if (!inStartupGracePeriod && (!this.laserstreamConnected || heartbeatStale)) {
      status = 'unhealthy';
    } else if (this.getErrorsLast5Min() > 10) {
      status = 'degraded';
    }

    return {
      status,
      uptime: now - this.startTime,
      lastHeartbeat: this.lastHeartbeat,
      connections: {
        laserstream: this.laserstreamConnected,
        kinesis: this.kinesisConnected,
      },
      metrics: {
        transactionsProcessed: this.transactionsProcessed,
        errorsLast5Min: this.getErrorsLast5Min(),
      },
    };
  }

  // Update methods called by main service
  updateHeartbeat(): void {
    this.lastHeartbeat = Date.now();
  }

  setLaserstreamConnected(connected: boolean): void {
    this.laserstreamConnected = connected;
  }

  setKinesisConnected(connected: boolean): void {
    this.kinesisConnected = connected;
  }

  incrementTransactions(count: number = 1): void {
    this.transactionsProcessed += count;
  }

  recordError(): void {
    this.errors.push({ timestamp: Date.now() });
  }

  start(): Promise<void> {
    return new Promise((resolve) => {
      this.server.listen(this.port, () => {
        console.log(`[HealthServer] Listening on port ${this.port}`);
        resolve();
      });
    });
  }

  stop(): Promise<void> {
    return new Promise((resolve) => {
      this.server.close(() => {
        console.log('[HealthServer] Stopped');
        resolve();
      });
    });
  }
}
