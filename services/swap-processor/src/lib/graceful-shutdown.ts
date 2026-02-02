/**
 * Graceful Shutdown Handler
 *
 * Coordinates clean shutdown for zero-downtime deployments:
 * 1. Receives SIGTERM from PM2
 * 2. Stops accepting new work
 * 3. Waits for in-flight work to complete
 * 4. Releases leadership
 * 5. Flushes all pending writes
 * 6. Exits cleanly
 */

export interface ShutdownTask {
  name: string;
  handler: () => Promise<void>;
  /** Priority: lower runs first (default: 100) */
  priority?: number;
  /** Timeout in ms (default: 30000) */
  timeoutMs?: number;
}

export interface GracefulShutdownConfig {
  /** Total shutdown timeout in ms (default: 60000) */
  totalTimeoutMs?: number;
  /** Enable verbose logging (default: true) */
  enableLogging?: boolean;
  /** Callback when shutdown starts */
  onShutdownStart?: () => void;
  /** Callback when shutdown completes */
  onShutdownComplete?: () => void;
}

/**
 * Graceful Shutdown Manager
 *
 * Ensures all resources are cleaned up properly during deployments.
 */
export class GracefulShutdown {
  private tasks: ShutdownTask[] = [];
  private isShuttingDown = false;
  private shutdownPromise: Promise<void> | null = null;
  private config: Required<GracefulShutdownConfig>;

  constructor(config: GracefulShutdownConfig = {}) {
    this.config = {
      totalTimeoutMs: config.totalTimeoutMs ?? 60000,
      enableLogging: config.enableLogging ?? true,
      onShutdownStart: config.onShutdownStart ?? (() => {}),
      onShutdownComplete: config.onShutdownComplete ?? (() => {}),
    };
  }

  /**
   * Register a shutdown task.
   * Tasks are executed in priority order (lower first).
   */
  register(task: ShutdownTask): void {
    this.tasks.push({
      ...task,
      priority: task.priority ?? 100,
      timeoutMs: task.timeoutMs ?? 30000,
    });
    this.tasks.sort((a, b) => (a.priority ?? 100) - (b.priority ?? 100));
  }

  /**
   * Check if shutdown is in progress.
   */
  isInProgress(): boolean {
    return this.isShuttingDown;
  }

  /**
   * Execute shutdown sequence.
   * Safe to call multiple times - subsequent calls return same promise.
   */
  async shutdown(): Promise<void> {
    if (this.shutdownPromise) {
      return this.shutdownPromise;
    }

    this.isShuttingDown = true;
    this.config.onShutdownStart();

    this.shutdownPromise = this.executeShutdown();
    return this.shutdownPromise;
  }

  private async executeShutdown(): Promise<void> {
    this.log('Starting graceful shutdown...');
    this.log(`${this.tasks.length} tasks to execute`);

    const startTime = Date.now();
    const errors: Error[] = [];

    for (const task of this.tasks) {
      const elapsed = Date.now() - startTime;
      const remaining = this.config.totalTimeoutMs - elapsed;

      if (remaining <= 0) {
        this.log(`Total timeout exceeded, skipping remaining tasks`);
        break;
      }

      const taskTimeout = Math.min(task.timeoutMs ?? 30000, remaining);
      this.log(`Executing: ${task.name} (timeout: ${taskTimeout}ms)`);

      try {
        await this.executeWithTimeout(task.handler, taskTimeout);
        this.log(`Completed: ${task.name}`);
      } catch (error) {
        this.log(`Failed: ${task.name} - ${error}`);
        errors.push(error as Error);
      }
    }

    const totalTime = Date.now() - startTime;
    this.log(`Shutdown completed in ${totalTime}ms with ${errors.length} errors`);

    this.config.onShutdownComplete();
  }

  private executeWithTimeout(
    handler: () => Promise<void>,
    timeoutMs: number
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        reject(new Error(`Task timed out after ${timeoutMs}ms`));
      }, timeoutMs);

      handler()
        .then(() => {
          clearTimeout(timeout);
          resolve();
        })
        .catch((error) => {
          clearTimeout(timeout);
          reject(error);
        });
    });
  }

  private log(message: string): void {
    if (this.config.enableLogging) {
      console.log(`[GracefulShutdown] ${message}`);
    }
  }
}

/**
 * Setup signal handlers for graceful shutdown.
 * Call this early in your service startup.
 */
export function setupSignalHandlers(
  shutdown: GracefulShutdown,
  exitAfterShutdown = true
): void {
  const handleSignal = async (signal: string) => {
    console.log(`\nReceived ${signal}, initiating graceful shutdown...`);

    try {
      await shutdown.shutdown();
    } catch (error) {
      console.error('Error during shutdown:', error);
    }

    if (exitAfterShutdown) {
      process.exit(0);
    }
  };

  // SIGTERM: Sent by PM2/systemd for graceful shutdown
  process.on('SIGTERM', () => handleSignal('SIGTERM'));

  // SIGINT: Ctrl+C in terminal
  process.on('SIGINT', () => handleSignal('SIGINT'));

  // Handle uncaught exceptions
  process.on('uncaughtException', async (error) => {
    console.error('Uncaught exception:', error);
    try {
      await shutdown.shutdown();
    } catch {
      // Ignore shutdown errors during crash
    }
    process.exit(1);
  });

  // Handle unhandled promise rejections
  process.on('unhandledRejection', async (reason) => {
    console.error('Unhandled rejection:', reason);
    try {
      await shutdown.shutdown();
    } catch {
      // Ignore shutdown errors during crash
    }
    process.exit(1);
  });
}

/**
 * Common shutdown task priorities.
 * Lower numbers execute first.
 */
export const SHUTDOWN_PRIORITIES = {
  /** Stop accepting new work (e.g., stop consuming from Kinesis) */
  STOP_ACCEPTING: 10,
  /** Release leadership lock */
  RELEASE_LEADERSHIP: 20,
  /** Wait for in-flight work to complete */
  DRAIN_WORK: 30,
  /** Flush pending writes (DB, Redis) */
  FLUSH_WRITES: 40,
  /** Close connections (Ably, DB, Redis) */
  CLOSE_CONNECTIONS: 50,
  /** Final cleanup */
  CLEANUP: 100,
} as const;
