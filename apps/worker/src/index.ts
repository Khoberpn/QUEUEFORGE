/**
 * QUEUEFORGE — Background worker.
 *
 * Independent Node.js process that consumes jobs from the BullMQ queue,
 * executes the registered handler for each job type, and reports health
 * to PostgreSQL.
 *
 * Runs independently of the API and frontend.
 */

import { Worker, type Job } from "bullmq";
import { Redis } from "ioredis";
import { config } from "./config.js";
import { logger } from "./logger.js";
import { db } from "./db.js";
import {
  getJobHandler,
  isRegisteredJobType,
  validateJobPayload,
} from "@queueforge/shared";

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

// ---------------------------------------------------------------------------
// Worker record management (observed health in PostgreSQL)
// ---------------------------------------------------------------------------

async function upsertWorkerRecord(status: string, overrides: any = {}) {
  try {
    await db.workerRecord.upsert({
      where: { workerName: config.WORKER_NAME },
      update: {
        status,
        concurrency: config.CONCURRENCY,
        lastHeartbeatAt: new Date(),
        ...overrides,
      },
      create: {
        workerName: config.WORKER_NAME,
        status,
        concurrency: config.CONCURRENCY,
        lastHeartbeatAt: new Date(),
        ...overrides,
      },
    });
  } catch (err) {
    logger.warn({ err }, "failed to upsert worker record");
  }
}

// ---------------------------------------------------------------------------
// Job processor
// ---------------------------------------------------------------------------

async function processJob(job: Job) {
  const jobType = job.name;

  if (!isRegisteredJobType(jobType)) {
    throw new Error(`No registered handler for job type: ${jobType}`);
  }

  const handler = getJobHandler(jobType)!;
  const validation = validateJobPayload(jobType, job.data);
  if (!validation.success) {
    throw new Error(`Invalid payload: ${validation.error.message}`);
  }

  const context = {
    jobId: job.id ?? \"\"\,
    jobName: jobType,
    attempt: (job.attemptsMade ?? 0) + 1,
    maxAttempts: job.opts.attempts ?? 1,
    reportProgress: (progress: number) => job.updateProgress(progress),
  };

  const result = await handler.handler(validation.data as any, context);

  // Record activity
  await db.workerRecord.update({
    where: { workerName: config.WORKER_NAME },
    data: {
      lastActivityAt: new Date(),
      completedJobs: { increment: 1 },
    },
  }).catch(() => {});

  return result;
}

// ---------------------------------------------------------------------------
// Worker bootstrap
// ---------------------------------------------------------------------------

let isShuttingDown = false;

async function main() {
  // Ensure DB schema is available (migrations are run by the API/compose entrypoint)
  await db.$connect();

  await upsertWorkerRecord("ONLINE", { activeJobs: 0, completedJobs: 0, failedJobs: 0 });

  const worker = new Worker(
    config.QUEUE_NAME,
    processJob,
    {
      connection: redisConnection,
      concurrency: config.CONCURRENCY,
      // BullMQ handles retries/backoff via job opts; the worker just throws on failure
      settings: {
        lockDuration: 30_000,
        lockRenewTime: 10_000,
      },
    }
  );

  let activeJobs = 0;
  let completedJobs = 0;
  let failedJobs = 0;

  worker.on("active", (job) => {
    activeJobs++;
    logger.info({ jobId: job.id ?? \"\"\, jobName: job.name, attempt: job.attemptsMade + 1 }, "job active");
    upsertWorkerRecord("BUSY", { activeJobs }).catch(() => {});
  });

  worker.on("completed", (job, result) => {
    activeJobs = Math.max(0, activeJobs - 1);
    completedJobs++;
    logger.info({ jobId: job.id ?? \"\"\, jobName: job.name, result }, "job completed");
    upsertWorkerRecord(activeJobs > 0 ? "BUSY" : "IDLE", {
      activeJobs,
      completedJobs,
      lastActivityAt: new Date(),
    }).catch(() => {});
  });

  worker.on("failed", (job, err) => {
    activeJobs = Math.max(0, activeJobs - 1);
    failedJobs++;
    logger.warn({ jobId: job?.id, jobName: job?.name, error: err.message, attempt: job?.attemptsMade }, "job failed");
    upsertWorkerRecord(activeJobs > 0 ? "BUSY" : "IDLE", {
      activeJobs,
      failedJobs,
      lastActivityAt: new Date(),
    }).catch(() => {});
  });

  worker.on("error", (err) => {
    logger.error({ err }, "worker internal error");
  });

  // Periodic heartbeat
  const heartbeat = setInterval(() => {
    if (isShuttingDown) return;
    upsertWorkerRecord(activeJobs > 0 ? "BUSY" : "IDLE", {
      activeJobs,
      lastHeartbeatAt: new Date(),
    }).catch(() => {});
  }, 10_000);

  logger.info({
    worker: config.WORKER_NAME,
    concurrency: config.CONCURRENCY,
    queue: config.QUEUE_NAME,
  }, "QUEUEFORGE worker started");

  // Graceful shutdown
  async function shutdown(signal: string) {
    if (isShuttingDown) return;
    isShuttingDown = true;
    logger.info({ signal }, "shutting down worker");
    clearInterval(heartbeat);
    try {
      await worker.close();
    } catch {
      // ignore
    }
    try {
      await upsertWorkerRecord("OFFLINE", { activeJobs: 0, lastHeartbeatAt: new Date() });
    } catch {
      // ignore
    }
    try {
      await db.$disconnect();
    } catch {
      // ignore
    }
    process.exit(0);
  }

  for (const signal of ["SIGINT", "SIGTERM"]) {
    process.on(signal as any, () => shutdown(signal));
  }
}

main().catch((err) => {
  logger.error({ err }, "worker failed to start");
  process.exit(1);
});

