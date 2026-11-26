/**
 * QUEUEFORGE — Queue service.
 *
 * Owns the BullMQ Queue (producer side), the Dead Letter Queue, QueueEvents
 * observers, and the Server-Sent Events broadcaster.
 *
 * The API is the producer + observer. The worker (separate process) consumes.
 */

import { Queue, QueueEvents, type Job } from "bullmq";
import { Redis } from "ioredis";
import { config } from "./config.js";
import { logger } from "./logger.js";
import { db } from "./db.js";
import {
  JOB_STATUS_COMPLETED,
  JOB_STATUS_FAILED,
  JOB_STATUS_DEAD_LETTERED,
  JOB_STATUS_ACTIVE,
  JOB_STATUS_DELAYED,
  JOB_STATUS_WAITING,
} from "@queueforge/shared";

export const QUEUE_NAME = config.QUEUE_NAME;
export const DLQ_NAME = config.DLQ_NAME;

// ---------------------------------------------------------------------------
// Redis connections
// ---------------------------------------------------------------------------

function buildRedisOpts() {
  const opts: any = {
    host: config.REDIS_HOST,
    port: config.REDIS_PORT,
    maxRetriesPerRequest: null,
    enableReadyCheck: true,
    lazyConnect: true,
  };
  if (config.REDIS_PASSWORD) {
    opts.password = config.REDIS_PASSWORD;
  }
  return opts;
}

const redisConnection = buildRedisOpts();

export const pubClient = new Redis(redisConnection);
export const subClient = new Redis(redisConnection);

// ---------------------------------------------------------------------------
// BullMQ Queues
// ---------------------------------------------------------------------------

export const jobsQueue = new Queue(QUEUE_NAME, {
  connection: redisConnection,
  defaultJobOptions: {
    removeOnComplete: 1000,
    removeOnFail: 500,
  },
});

export const dlqQueue = new Queue(DLQ_NAME, {
  connection: redisConnection,
  defaultJobOptions: {
    removeOnComplete: 1000,
    removeOnFail: 500,
  },
});

// ---------------------------------------------------------------------------
// SSE broadcaster
// ---------------------------------------------------------------------------

type SSEClient = {
  id: string;
  write: (data: string) => void;
  closed: boolean;
};

const sseClients = new Map<string, SSEClient>();

export function addSSEClient(id: string, write: (data: string) => void): () => void {
  const client: SSEClient = { id, write, closed: false };
  sseClients.set(id, client);
  const hb = setInterval(() => {
    if (client.closed || sseClients.get(id) !== client) {
      clearInterval(hb);
      return;
    }
    client.write(":heartbeat\n\n");
  }, 30000);
  return () => {
    client.closed = true;
    clearInterval(hb);
    sseClients.delete(id);
  };
}

export function broadcast(event: string, payload: unknown): void {
  const data = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const client of sseClients.values()) {
    if (!client.closed) {
      try {
        client.write(data);
      } catch {
        // client likely disconnected
      }
    }
  }
}

// ---------------------------------------------------------------------------
// Helpers to persist / record queue events in PostgreSQL
// ---------------------------------------------------------------------------

export async function recordQueueEvent(eventType: string, metadata?: unknown) {
  try {
    await db.queueEvent.create({
      data: { eventType, metadata: metadata as any },
    });
  } catch (err) {
    logger.warn({ err, eventType }, "failed to persist queue event");
  }
}

async function findJobRecordByQueueJobId(queueJobId: string | number) {
  return db.jobRecord.findFirst({
    where: { queueJobId: String(queueJobId) },
  });
}

async function updateJobRecordStatus(
  queueJobId: string | number,
  updates: { status?: string; attemptsMade?: number; errorMessage?: string; result?: unknown; startedAt?: Date; completedAt?: Date }
) {
  const record = await findJobRecordByQueueJobId(queueJobId);
  if (!record) return;
  await db.jobRecord.update({
    where: { id: record.id },
    data: updates as any,
  });
  try {
    await db.jobEvent.create({
      data: {
        jobId: record.id,
        eventType: updates.status || "job.updated",
        message: `Job ${record.type} status updated`,
        metadata: updates as any,
      },
    });
  } catch {
    // best effort
  }
}

// ---------------------------------------------------------------------------
// Dead Letter Queue transfer (idempotent)
// ---------------------------------------------------------------------------

let dlqTransferInFlight = new Set<string>();

/**
 * Transfers a permanently failed job into the Dead Letter Queue.
 * Idempotent: guarded by in-flight set and existing DEAD_LETTERED status.
 */
export async function transferToDeadLetterQueue(job: Job, failedReason: string): Promise<void> {
  const queueJobId = String(job.id);
  if (dlqTransferInFlight.has(queueJobId)) return;
  dlqTransferInFlight.add(queueJobId);
  try {
    const record = await findJobRecordByQueueJobId(queueJobId);
    if (!record) {
      logger.warn({ queueJobId }, "no job record found for DLQ transfer");
      return;
    }
    if (record.status === JOB_STATUS_DEAD_LETTERED) {
      logger.info({ queueJobId }, "already dead-lettered, skipping duplicate transfer");
      return;
    }

    const payload = job.data as any;

    await dlqQueue.add(
      "dead-lettered",
      {
        originalQueueJobId: queueJobId,
        originalJobId: record.id,
        type: record.type,
        payload,
        attemptsMade: record.attemptsMade,
        maxAttempts: record.maxAttempts,
        errorMessage: failedReason,
        failedAt: new Date().toISOString(),
        queue: QUEUE_NAME,
      },
      {
        jobId: `dlq:${queueJobId}`,
        removeOnFail: 1000,
        removeOnComplete: 1000,
      }
    );

    await db.jobRecord.update({
      where: { id: record.id },
      data: {
        status: JOB_STATUS_DEAD_LETTERED,
        errorMessage: failedReason,
        attemptsMade: record.attemptsMade,
        completedAt: new Date(),
      },
    });

    await db.jobEvent.create({
      data: {
        jobId: record.id,
        eventType: "job.dead_lettered",
        message: "Job exhausted all attempts and was moved to the dead-letter queue",
        metadata: { queueJobId, failedReason, attempts: record.attemptsMade },
      },
    });

    await recordQueueEvent("job.dead_lettered", {
      queueJobId,
      originalJobId: record.id,
      type: record.type,
      failedReason,
    });

    broadcast("job.dead_lettered", {
      queueJobId,
      originalJobId: record.id,
      type: record.type,
      failedReason,
      attempts: record.attemptsMade,
    });

    logger.info({ queueJobId, type: record.type, attempts: record.attemptsMade }, "job dead-lettered");
  } catch (err) {
    logger.error({ err, queueJobId }, "DLQ transfer failed");
  } finally {
    dlqTransferInFlight.delete(queueJobId);
  }
}

// ---------------------------------------------------------------------------
// QueueEvents observers (main queue + DLQ)
// ---------------------------------------------------------------------------

export const queueEvents = new QueueEvents(QUEUE_NAME, {
  connection: redisConnection,
});

export const dlqEvents = new QueueEvents(DLQ_NAME, {
  connection: redisConnection,
});

export function attachQueueEventListeners(): void {
  // --- Main queue lifecycle ---

  queueEvents.on("waiting", async ({ jobId }) => {
    await updateJobRecordStatus(jobId, { status: JOB_STATUS_WAITING });
    await recordQueueEvent("job.waiting", { jobId });
    broadcast("job.waiting", { jobId });
  });

  queueEvents.on("active", async ({ jobId }) => {
    const job = await jobsQueue.getJob(String(jobId));
    const attemptsMade = job?.attemptsMade ?? 0;
    await updateJobRecordStatus(jobId, {
      status: JOB_STATUS_ACTIVE,
      attemptsMade,
      startedAt: new Date(),
    });
    await recordQueueEvent("job.active", { jobId, attemptsMade });
    broadcast("job.active", { jobId, attemptsMade });
  });

  queueEvents.on("progress", async ({ jobId, data }) => {
    await recordQueueEvent("job.progress", { jobId, progress: data });
    broadcast("job.progress", { jobId, progress: data });
  });

  queueEvents.on("completed", async ({ jobId, returnvalue }) => {
    const record = await findJobRecordByQueueJobId(jobId);
    await updateJobRecordStatus(jobId, {
      status: JOB_STATUS_COMPLETED,
      completedAt: new Date(),
      result: returnvalue,
    });
    if (record) {
      await db.jobEvent.create({
        data: {
          jobId: record.id,
          eventType: "job.completed",
          message: "Job completed successfully",
          metadata: { returnvalue },
        },
      });
    }
    await recordQueueEvent("job.completed", { jobId, returnvalue });
    broadcast("job.completed", { jobId, returnvalue });
  });

  queueEvents.on("failed", async ({ jobId, failedReason }) => {
    const job = await jobsQueue.getJob(String(jobId));
    const attemptsMade = job?.attemptsMade ?? 0;
    const maxAttempts = job?.opts.attempts ?? 1;
    await updateJobRecordStatus(jobId, {
      status: JOB_STATUS_FAILED,
      attemptsMade,
      errorMessage: failedReason,
    });
    const record = await findJobRecordByQueueJobId(jobId);
    if (record) {
      await db.jobEvent.create({
        data: {
          jobId: record.id,
          eventType: "job.failed",
          message: `Job failed: ${failedReason}`,
          metadata: { failedReason, attemptsMade, maxAttempts },
        },
      });
    }
    await recordQueueEvent("job.failed", { jobId, failedReason, attemptsMade, maxAttempts });
    broadcast("job.failed", { jobId, failedReason, attemptsMade, maxAttempts });

    // If attempts exhausted, transfer to DLQ
    if (attemptsMade >= maxAttempts && maxAttempts > 0) {
      if (job) await transferToDeadLetterQueue(job, failedReason);
    }
  });

  queueEvents.on("delayed", async ({ jobId }) => {
    await updateJobRecordStatus(jobId, { status: JOB_STATUS_DELAYED });
    await recordQueueEvent("job.delayed", { jobId });
    broadcast("job.delayed", { jobId });
  });

  queueEvents.on("removed", async ({ jobId }) => {
    await recordQueueEvent("job.removed", { jobId });
    broadcast("job.removed", { jobId });
  });

  // --- DLQ events ---

  dlqEvents.on("added", async ({ jobId }) => {
    await recordQueueEvent("deadletter.added", { jobId });
    broadcast("deadletter.added", { jobId });
  });

  logger.info("QueueEvents listeners attached");
}

// ---------------------------------------------------------------------------
// Graceful shutdown
// ---------------------------------------------------------------------------

export async function shutdownQueue(): Promise<void> {
  try {
    await jobsQueue.close();
  } catch {
    // ignore
  }
  try {
    await dlqQueue.close();
  } catch {
    // ignore
  }
  try {
    await queueEvents.close();
  } catch {
    // ignore
  }
  try {
    await dlqEvents.close();
  } catch {
    // ignore
  }
  try {
    await pubClient.quit();
  } catch {
    // ignore
  }
  try {
    await subClient.quit();
  } catch {
    // ignore
  }
}
