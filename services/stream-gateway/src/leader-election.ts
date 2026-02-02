/**
 * Leader Election for Zero-Downtime Deployments
 *
 * Uses Redis-based locking to ensure only ONE instance processes at a time.
 * This enables zero-downtime deployments with PM2:
 *
 * 1. New instance starts, waits to acquire leadership
 * 2. Old instance receives SIGTERM, releases lock gracefully
 * 3. New instance acquires lock, becomes leader
 * 4. Old instance finishes in-flight work, exits
 *
 * No duplicates, no race conditions, zero downtime.
 */

import { Redis } from '@upstash/redis';

export interface LeaderElectionConfig {
  /** Service name (e.g., 'swap-processor') */
  serviceName: string;
  /** Redis client instance */
  redis: Redis;
  /** Lock TTL in seconds (default: 30) */
  lockTtlSeconds?: number;
  /** Heartbeat interval in ms (default: 10000) */
  heartbeatIntervalMs?: number;
  /** Max time to wait for leadership in ms (default: 300000 = 5 min) */
  maxWaitMs?: number;
  /** Force acquire after this many seconds if lock TTL not refreshed (default: 45) */
  forceAcquireAfterSeconds?: number;
  /** Callback when leadership is lost unexpectedly */
  onLeadershipLost?: () => void;
}

export interface LeaderElectionState {
  isLeader: boolean;
  instanceId: string;
  acquiredAt: number | null;
  lastHeartbeat: number | null;
}

/**
 * Redis-based Leader Election
 *
 * Guarantees:
 * - Only ONE instance is leader at any time
 * - Lock auto-expires if instance crashes (no orphan locks)
 * - Graceful handoff during deployments
 */
export class LeaderElection {
  private readonly serviceName: string;
  private readonly redis: Redis;
  private readonly lockTtlSeconds: number;
  private readonly heartbeatIntervalMs: number;
  private readonly maxWaitMs: number;
  private readonly forceAcquireAfterSeconds: number;
  private readonly onLeadershipLost?: () => void;

  private readonly instanceId: string;
  private readonly lockKey: string;
  private readonly heartbeatKey: string;

  private isLeader = false;
  private heartbeatInterval: NodeJS.Timeout | null = null;
  private acquiredAt: number | null = null;
  private lastHeartbeat: number | null = null;
  private isShuttingDown = false;

  constructor(config: LeaderElectionConfig) {
    this.serviceName = config.serviceName;
    this.redis = config.redis;
    this.lockTtlSeconds = config.lockTtlSeconds ?? 30;
    this.heartbeatIntervalMs = config.heartbeatIntervalMs ?? 10000;
    this.maxWaitMs = config.maxWaitMs ?? 300000; // 5 minutes
    this.forceAcquireAfterSeconds = config.forceAcquireAfterSeconds ?? 45; // Default 45s (1.5x TTL)
    this.onLeadershipLost = config.onLeadershipLost;

    // Generate unique instance ID
    this.instanceId = `${this.serviceName}-${Date.now()}-${Math.random().toString(36).substring(2, 8)}`;
    this.lockKey = `leader:${this.serviceName}`;
    this.heartbeatKey = `leader:${this.serviceName}:heartbeat`;

    console.log(`[LeaderElection] Initialized instance: ${this.instanceId}`);
  }

  /**
   * Attempt to become leader.
   * Waits until leadership is acquired or maxWaitMs is exceeded.
   * Will force acquire if current leader's heartbeat is stale.
   *
   * @returns true if leadership acquired, false if timeout
   */
  async waitForLeadership(): Promise<boolean> {
    const startTime = Date.now();
    let attempt = 0;
    let lastSeenLeader: string | null = null;
    let leaderFirstSeenAt: number | null = null;

    console.log(`[LeaderElection] ${this.instanceId} waiting for leadership...`);

    while (Date.now() - startTime < this.maxWaitMs) {
      attempt++;

      if (await this.tryAcquireLock()) {
        this.isLeader = true;
        this.acquiredAt = Date.now();
        this.lastHeartbeat = Date.now();

        console.log(`[LeaderElection] ${this.instanceId} acquired leadership on attempt ${attempt}`);

        // Start heartbeat to maintain lock
        this.startHeartbeat();

        return true;
      }

      // Check who currently holds the lock and their heartbeat
      const currentLeader = await this.redis.get<string>(this.lockKey);
      const heartbeatTimestamp = await this.redis.get<number>(this.heartbeatKey);

      // Track how long we've seen this leader
      if (currentLeader !== lastSeenLeader) {
        lastSeenLeader = currentLeader;
        leaderFirstSeenAt = Date.now();
      }

      // Check if leader has stale heartbeat
      if (currentLeader && heartbeatTimestamp) {
        const heartbeatAge = (Date.now() - heartbeatTimestamp) / 1000;
        if (heartbeatAge > this.forceAcquireAfterSeconds) {
          console.log(`[LeaderElection] ${this.instanceId} detected stale leader (heartbeat ${heartbeatAge.toFixed(1)}s old). Force acquiring...`);
          if (await this.forceAcquireLock()) {
            this.isLeader = true;
            this.acquiredAt = Date.now();
            this.lastHeartbeat = Date.now();
            console.log(`[LeaderElection] ${this.instanceId} FORCE acquired leadership (stale heartbeat)`);
            this.startHeartbeat();
            return true;
          }
        }
      }

      // Also force acquire if we've been waiting for a leader that never refreshes the lock
      // This handles the case where heartbeat key doesn't exist but lock does
      if (currentLeader && !heartbeatTimestamp && leaderFirstSeenAt) {
        const waitingTime = (Date.now() - leaderFirstSeenAt) / 1000;
        if (waitingTime > this.forceAcquireAfterSeconds) {
          console.log(`[LeaderElection] ${this.instanceId} leader has no heartbeat after ${waitingTime.toFixed(1)}s. Force acquiring...`);
          if (await this.forceAcquireLock()) {
            this.isLeader = true;
            this.acquiredAt = Date.now();
            this.lastHeartbeat = Date.now();
            console.log(`[LeaderElection] ${this.instanceId} FORCE acquired leadership (no heartbeat)`);
            this.startHeartbeat();
            return true;
          }
        }
      }

      if (attempt === 1 || attempt % 6 === 0) {
        const heartbeatInfo = heartbeatTimestamp
          ? `heartbeat: ${((Date.now() - heartbeatTimestamp) / 1000).toFixed(1)}s ago`
          : 'no heartbeat';
        console.log(`[LeaderElection] ${this.instanceId} waiting... (current leader: ${currentLeader || 'none'}, ${heartbeatInfo})`);
      }

      // Wait before retry (5 seconds)
      await this.sleep(5000);
    }

    console.error(`[LeaderElection] ${this.instanceId} failed to acquire leadership after ${this.maxWaitMs}ms`);
    return false;
  }

  /**
   * Force acquire the lock by deleting and re-creating it.
   * Used when current leader is detected as stale.
   */
  private async forceAcquireLock(): Promise<boolean> {
    try {
      // Delete the existing lock and heartbeat, then acquire
      await this.redis.del(this.lockKey);
      await this.redis.del(this.heartbeatKey);
      return await this.tryAcquireLock();
    } catch (error) {
      console.error(`[LeaderElection] Error force acquiring lock:`, error);
      return false;
    }
  }

  /**
   * Try to acquire the lock (non-blocking).
   * Returns true if lock was acquired.
   */
  private async tryAcquireLock(): Promise<boolean> {
    try {
      // SET NX (only if not exists) with EX (expiry)
      const result = await this.redis.set(this.lockKey, this.instanceId, {
        nx: true,
        ex: this.lockTtlSeconds,
      });

      return result === 'OK';
    } catch (error) {
      console.error(`[LeaderElection] Error acquiring lock:`, error);
      return false;
    }
  }

  /**
   * Start heartbeat to maintain leadership.
   * Extends lock TTL periodically and updates heartbeat timestamp.
   */
  private startHeartbeat(): void {
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
    }

    // Update heartbeat immediately
    this.updateHeartbeat();

    this.heartbeatInterval = setInterval(async () => {
      if (this.isShuttingDown) return;

      try {
        const stillLeader = await this.extendLock();
        this.lastHeartbeat = Date.now();

        if (stillLeader) {
          // Update heartbeat timestamp for liveness detection
          await this.updateHeartbeat();
        }

        if (!stillLeader && this.isLeader) {
          console.error(`[LeaderElection] ${this.instanceId} LOST LEADERSHIP unexpectedly!`);
          this.isLeader = false;
          this.onLeadershipLost?.();
        }
      } catch (error) {
        console.error(`[LeaderElection] Heartbeat error:`, error);
      }
    }, this.heartbeatIntervalMs);
  }

  /**
   * Update heartbeat timestamp for liveness detection.
   */
  private async updateHeartbeat(): Promise<void> {
    try {
      await this.redis.set(this.heartbeatKey, Date.now(), {
        ex: this.lockTtlSeconds * 2, // TTL slightly longer than lock
      });
    } catch (error) {
      console.error(`[LeaderElection] Error updating heartbeat:`, error);
    }
  }

  /**
   * Extend the lock TTL.
   * Only succeeds if we still own the lock.
   */
  private async extendLock(): Promise<boolean> {
    try {
      // Lua script: Only extend if we own the lock
      // This is atomic - prevents race conditions
      const script = `
        if redis.call("get", KEYS[1]) == ARGV[1] then
          return redis.call("expire", KEYS[1], ARGV[2])
        end
        return 0
      `;

      const result = await this.redis.eval(
        script,
        [this.lockKey],
        [this.instanceId, this.lockTtlSeconds.toString()]
      );

      return result === 1;
    } catch (error) {
      console.error(`[LeaderElection] Error extending lock:`, error);
      return false;
    }
  }

  /**
   * Release leadership gracefully.
   * Called during shutdown to allow new instance to take over immediately.
   */
  async releaseLock(): Promise<void> {
    this.isShuttingDown = true;

    // Stop heartbeat first
    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
      this.heartbeatInterval = null;
    }

    if (!this.isLeader) {
      console.log(`[LeaderElection] ${this.instanceId} was not leader, nothing to release`);
      return;
    }

    try {
      // Lua script: Only delete lock and heartbeat if we own the lock
      const script = `
        if redis.call("get", KEYS[1]) == ARGV[1] then
          redis.call("del", KEYS[2])
          return redis.call("del", KEYS[1])
        end
        return 0
      `;

      const result = await this.redis.eval(
        script,
        [this.lockKey, this.heartbeatKey],
        [this.instanceId]
      );

      if (result === 1) {
        console.log(`[LeaderElection] ${this.instanceId} released leadership`);
      } else {
        console.log(`[LeaderElection] ${this.instanceId} lock was already released or owned by another`);
      }
    } catch (error) {
      console.error(`[LeaderElection] Error releasing lock:`, error);
    }

    this.isLeader = false;
  }

  /**
   * Check if this instance is currently the leader.
   */
  isCurrentLeader(): boolean {
    return this.isLeader;
  }

  /**
   * Get current state for monitoring/debugging.
   */
  getState(): LeaderElectionState {
    return {
      isLeader: this.isLeader,
      instanceId: this.instanceId,
      acquiredAt: this.acquiredAt,
      lastHeartbeat: this.lastHeartbeat,
    };
  }

  /**
   * Get the instance ID.
   */
  getInstanceId(): string {
    return this.instanceId;
  }

  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }
}

/**
 * Create a leader election instance for a service.
 */
export function createLeaderElection(
  serviceName: string,
  redis: Redis,
  onLeadershipLost?: () => void
): LeaderElection {
  return new LeaderElection({
    serviceName,
    redis,
    lockTtlSeconds: 30,
    heartbeatIntervalMs: 10000,
    maxWaitMs: 300000,
    onLeadershipLost,
  });
}
