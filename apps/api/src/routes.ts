/**
 * QUEUEFORGE — REST API routes.
 *
 * Fastify route registration with Zod validation, consistent response
 * envelopes, and OpenAPI (Swagger) documentation.
 */

import fastify, { FastifyInstance } from "fastify";
import { z } from "zod";
import fp from "fastify-plugin";
import {
  jobsQueue,
  dlqQueue,
  pubClient,
  broadcast,
  addSSEClient,
  recordQueueEvent,
  QUEUE_NAME,
  DLQ_NAME,
} from "./queue.js";
import { db } from "./db.js";
import { logger } from "./logger.js";
import { config } from "./config.js";
import {
  isRegisteredJobType,
  validateJobPayload,
  JOB_STATUS_WAITING,
  JOB_STATUS_COMPLETED,
  JOB_STATUS_FAILED,
  JOB_STATUS_DEAD_LETTERED,
  JOB_STATUS_ACTIVE,
  JOB_STATUS_DELAYED,
} from "@queueforge/shared";

// ---------------------------------------------------------------------------
// Response helpers
// ---------------------------------------------------------------------------

function ok<T>(data: T, message?: string) {
  return { success: true, message: message ?? null, data };
}

function paginate<T>(items: T[], page: number, limit: number) {
  const total = items.length;
  const totalPages = Math.ceil(total / limit) || 1;
  const start = (page - 1) * limit;
  const slice = items.slice(start, start + limit);
  return { items: slice, page, limit, total, totalPages };
}

const JobSubmissionSchema = z.object({
  type: z.string(),
  payload: z.record(z.string(), z.unknown()),
  priority: z.coerce.number().int().min(1).max(10).default(5),
  maxAttempts: z.coerce.number().int().min(1).max(10).default(3),
  retryDelay: z.coerce.number().int().min(0).max(60000).default(1000),
  scheduledAt: z.string().datetime().optional(),
});

type JobSubmission = z.infer<typeof JobSubmissionSchema>;

export default fp(async function (app: FastifyInstance) {
  // =========================================================================
  // Health
  // =========================================================================
  app.get(
    "/api/health",
    {
      schema: {
        tags: ["Health"],
        summary: "Health check",
        description: "Returns API, Redis, and PostgreSQL health.",
      },
    },
    async (req, reply) => {
      let redis = "unknown";
      let postgres = "unknown";
      try {
        await pubClient.ping();
        redis = "ok";
      } catch {
        redis = "unreachable";
      }
      try {
        await db.$queryRaw`SELECT 1`;
        postgres = "ok";
      } catch {
        postgres = "unreachable";
      }
      const healthy = redis === "ok" && postgres === "ok";
      return reply
        .status(healthy ? 200 : 503)
        .send(ok({ redis, postgres, service: "api" }, healthy ? "healthy" : "degraded"));
    }
  );

  // =========================================================================
  // Job submission
  // =========================================================================
  app.post(
    "/api/jobs",
    {
      schema: {
        tags: ["Jobs"],
        summary: "Submit a job",
        body: JobSubmissionSchema,
      },
    },
    async (req, reply) => {
      const { type, payload, priority, maxAttempts, retryDelay, scheduledAt } =
        req.body as JobSubmission;

      if (!isRegisteredJobType(type)) {
        return reply.status(400).send(ok(null, `Unknown job type: ${type}`));
      }

      const validation = validateJobPayload(type, payload);
      if (!validation.success) {
        return reply.status(400).send(ok(null, validation.error.message));
      }

      const payloadBytes = Buffer.byteLength(JSON.stringify(payload), "utf8");
      if (payloadBytes > config.MAX_PAYLOAD_BYTES) {
        return reply.status(413).send(ok(null, "Payload exceeds maximum allowed size"));
      }

      const scheduledDate = scheduledAt ? new Date(scheduledAt) : null;
      if (scheduledDate && isNaN(scheduledDate.getTime())) {
        return reply.status(400).send(ok(null, "Invalid scheduledAt"));
      }

      const jobRecord = await db.jobRecord.create({
        data: {
          type,
          payload: payload as any,
          status: JOB_STATUS_WAITING,
          priority,
          attemptsMade: 0,
          maxAttempts,
          submittedAt: new Date(),
        },
      });

      const delayMs = scheduledDate ? Math.max(0, scheduledDate.getTime() - Date.now()) : 0;

      try {
        const bullJob = await jobsQueue.add(
          type,
          payload,
          {
            jobId: `job:${jobRecord.id}`,
            attempts: maxAttempts,
            backoff: { type: "exponential", delay: retryDelay },
            priority,
            delay: delayMs,
          }
        );

        await db.jobRecord.update({
          where: { id: jobRecord.id },
          data: { queueJobId: bullJob.id },
        });

        await db.jobEvent.create({
          data: {
            jobId: jobRecord.id,
            eventType: "job.created",
            message: "Job submitted and enqueued",
            metadata: { queueJobId: bullJob.id, priority, maxAttempts, retryDelay, scheduledAt },
          },
        });

        return reply.status(201).send(
          ok(
            {
              id: jobRecord.id,
              queueJobId: bullJob.id,
              type,
              status: JOB_STATUS_WAITING,
              priority,
              maxAttempts,
              retryDelay,
              scheduledAt: scheduledAt ?? null,
              submittedAt: jobRecord.submittedAt,
            },
            "Job submitted"
          )
        );
      } catch (err) {
        await db.jobRecord.delete({ where: { id: jobRecord.id } }).catch(() => {});
        logger.error({ err, type }, "failed to enqueue job");
        return reply.status(500).send(ok(null, "Failed to enqueue job"));
      }
    }
  );

  // =========================================================================
  // List jobs
  // =========================================================================
  const JobListQuerySchema = z.object({
    page: z.coerce.number().int().min(1).default(1),
    limit: z.coerce.number().int().min(1).max(100).default(20),
    status: z.enum([
      JOB_STATUS_WAITING,
      JOB_STATUS_DELAYED,
      JOB_STATUS_ACTIVE,
      JOB_STATUS_COMPLETED,
      JOB_STATUS_FAILED,
      JOB_STATUS_DEAD_LETTERED,
    ]),
    type: z.string(),
    search: z.string(),
    sortBy: z.string().default("createdAt"),
    sortOrder: z.enum(["asc", "desc"]).default("desc"),
  });

  app.get(
    "/api/jobs",
    {
      schema: { tags: ["Jobs"], summary: "List jobs", querystring: JobListQuerySchema },
    },
    async (req, reply) => {
      const { page, limit, status, type, search, sortBy, sortOrder } =
        req.query as unknown as {
          page: number;
          limit: number;
          status?: string;
          type?: string;
          search?: string;
          sortBy: string;
          sortOrder: "asc" | "desc";
        };

      const where: any = {};
      if (status) where.status = status;
      if (type) where.type = type;
      if (search) {
        where.OR = [
          { id: { contains: search } },
          { type: { contains: search } },
          { queueJobId: { contains: search } },
        ];
      }

      const [items, total] = await Promise.all([
        db.jobRecord.findMany({
          where,
          orderBy: { [sortBy]: sortOrder } as any,
          skip: (page - 1) * limit,
          take: limit,
          include: { events: { orderBy: { createdAt: "desc" }, take: 5 } },
        }),
        db.jobRecord.count({ where }),
      ]);

      return reply.send(
        ok(paginate(items, page, limit), `Found ${total} job(s)`)
      );
    }
  );

  // =========================================================================
  // Get job details
  // =========================================================================
  app.get(
    "/api/jobs/:jobId",
    {
      schema: { tags: ["Jobs"], summary: "Get job details", params: z.object({ jobId: z.string() }) },
    },
    async (req, reply) => {
      const { jobId } = req.params as { jobId: string };

      const record = await db.jobRecord.findFirst({
        where: { id: jobId },
        include: { events: { orderBy: { createdAt: "asc" } } },
      });

      if (!record) return reply.status(404).send(ok(null, "Job not found"));

      const durationMs =
        record.startedAt && record.completedAt
          ? record.completedAt.getTime() - record.startedAt.getTime()
          : null;

      return reply.send(
        ok(
          {
            ...record,
            processingDurationMs: durationMs,
          },
          "Job details"
        )
      );
    }
  );
  // =========================================================================
  // Queue stats
  // =========================================================================
  app.get(
    "/api/queue/stats",
    {
      schema: {
        tags: ["Queue"],
        summary: "Queue statistics",
        description: "Real-time counts from BullMQ/Redis.",
      },
    },
    async (req, reply) => {
      const [waiting, active, completed, failed, delayed] = await Promise.all([
        jobsQueue.getWaiting(),
        jobsQueue.getActive(),
        jobsQueue.getCompleted(),
        jobsQueue.getFailed(),
        jobsQueue.getDelayed(),
      ]);

      const dlqJobs = await dlqQueue.getJobs();

      return reply.send(
        ok(
          {
            queue: QUEUE_NAME,
            waiting: waiting.length,
            active: active.length,
            completed: completed.length,
            failed: failed.length,
            delayed: delayed.length,
            deadLetter: dlqJobs.length,
          },
          "Queue stats"
        )
      );
    }
  );

  // =========================================================================
  // Queue pause / resume
  // =========================================================================
  app.post(
    "/api/queue/pause",
    {
      schema: { tags: ["Queue"], summary: "Pause queue" },
    },
    async (req, reply) => {
      await jobsQueue.pause();
      await recordQueueEvent("queue.paused", { queue: QUEUE_NAME });
      broadcast("queue.paused", { queue: QUEUE_NAME, pausedAt: new Date().toISOString() });
      return reply.send(ok({ paused: true, queue: QUEUE_NAME }, "Queue paused"));
    }
  );

  app.post(
    "/api/queue/resume",
    {
      schema: { tags: ["Queue"], summary: "Resume queue" },
    },
    async (req, reply) => {
      await jobsQueue.resume();
      await recordQueueEvent("queue.resumed", { queue: QUEUE_NAME });
      broadcast("queue.resumed", { queue: QUEUE_NAME, resumedAt: new Date().toISOString() });
      return reply.send(ok({ paused: false, queue: QUEUE_NAME }, "Queue resumed"));
    }
  );

  // =========================================================================
  // Retry a failed job
  // =========================================================================
  const JobRetrySchema = z.object({
    maxAttempts: z.coerce.number().int().min(1).max(10).optional(),
    retryDelay: z.coerce.number().int().min(0).max(60000).optional(),
  });

  app.post(
    "/api/jobs/:jobId/retry",
    {
      schema: {
        tags: ["Jobs"],
        summary: "Retry a failed job",
        params: z.object({ jobId: z.string() }),
        body: JobRetrySchema,
      },
    },
    async (req, reply) => {
      const { jobId } = req.params as { jobId: string };
      const { maxAttempts, retryDelay } = req.body as z.infer<typeof JobRetrySchema>;

      const record = await db.jobRecord.findFirst({ where: { id: jobId } });
      if (!record) return reply.status(404).send(ok(null, "Job not found"));
      if (record.status !== JOB_STATUS_FAILED) {
        return reply.status(400).send(ok(null, "Only failed jobs can be retried"));
      }

      const newMaxAttempts = maxAttempts ?? record.maxAttempts;
      const newRetryDelay = retryDelay ?? 1000;

      try {
        const bullJob = await jobsQueue.add(
          record.type,
          record.payload as any,
          {
            jobId: `job:retry:${jobId}:${Date.now()}`,
            attempts: newMaxAttempts,
            backoff: { type: "exponential", delay: newRetryDelay },
            priority: record.priority,
          }
        );

        await db.jobRecord.update({
          where: { id: jobId },
          data: {
            status: JOB_STATUS_WAITING,
            attemptsMade: 0,
            maxAttempts: newMaxAttempts,
            queueJobId: bullJob.id,
            errorMessage: null,
            completedAt: null,
          },
        });

        await db.jobEvent.create({
          data: {
            jobId: record.id,
            eventType: "job.retried",
            message: "Job retried",
            metadata: { queueJobId: bullJob.id, maxAttempts: newMaxAttempts, retryDelay: newRetryDelay },
          },
        });

        await recordQueueEvent("job.retried", { jobId, queueJobId: bullJob.id });
        broadcast("job.retried", { jobId, queueJobId: bullJob.id, type: record.type });

        return reply.send(ok({ id: jobId, queueJobId: bullJob.id, status: JOB_STATUS_WAITING }, "Job retried"));
      } catch (err) {
        logger.error({ err, jobId }, "failed to retry job");
        return reply.status(500).send(ok(null, "Failed to retry job"));
      }
    }
  );

  // =========================================================================
  // Delete a job (only waiting/delayed eligible)
  // =========================================================================
  app.delete(
    "/api/jobs/:jobId",
    {
      schema: {
        tags: ["Jobs"],
        summary: "Delete a waiting or delayed job",
        params: z.object({ jobId: z.string() }),
      },
    },
    async (req, reply) => {
      const { jobId } = req.params as { jobId: string };

      const record = await db.jobRecord.findFirst({ where: { id: jobId } });
      if (!record) return reply.status(404).send(ok(null, "Job not found"));
      if (record.status !== JOB_STATUS_WAITING && record.status !== JOB_STATUS_DELAYED) {
        return reply.status(400).send(ok(null, "Only waiting or delayed jobs can be removed"));
      }

      if (record.queueJobId) {
        const job = await jobsQueue.getJob(record.queueJobId);
        if (job) await job.remove().catch(() => {});
      }

      await db.jobEvent.create({
        data: {
          jobId: record.id,
          eventType: "job.removed",
          message: "Job removed",
          metadata: { queueJobId: record.queueJobId },
        },
      });
      await db.jobRecord.delete({ where: { id: jobId } });

      await recordQueueEvent("job.removed", { jobId });
      broadcast("job.removed", { jobId });

      return reply.send(ok({ id: jobId }, "Job removed"));
    }
  );

  // =========================================================================
  // Job events
  // =========================================================================
  const JobEventsQuery = z.object({
    page: z.coerce.number().int().min(1).default(1),
    limit: z.coerce.number().int().min(1).max(100).default(50),
  });

  app.get(
    "/api/jobs/:jobId/events",
    {
      schema: {
        tags: ["Jobs"],
        summary: "Get job event history",
        params: z.object({ jobId: z.string() }),
        querystring: JobEventsQuery,
      },
    },
    async (req, reply) => {
      const { jobId } = req.params as { jobId: string };
      const { page, limit } = req.query as z.infer<typeof JobEventsQuery>;

      const record = await db.jobRecord.findFirst({ where: { id: jobId } });
      if (!record) return reply.status(404).send(ok(null, "Job not found"));

      const [items, total] = await Promise.all([
        db.jobEvent.findMany({
          where: { jobId: record.id },
          orderBy: { createdAt: "desc" },
          skip: (page - 1) * limit,
          take: limit,
        }),
        db.jobEvent.count({ where: { jobId: record.id } }),
      ]);

      return reply.send(ok(paginate(items, page, limit), `Found ${total} event(s)`));
    }
  );

  // =========================================================================
  // Dead Letter Queue
  // =========================================================================
  const DLQQuery = z.object({
    page: z.coerce.number().int().min(1).default(1),
    limit: z.coerce.number().int().min(1).max(100).default(20),
  });

  app.get(
    "/api/dead-letter",
    {
      schema: {
        tags: ["Dead Letter Queue"],
        summary: "List dead-lettered jobs",
        querystring: DLQQuery,
      },
    },
    async (req, reply) => {
      const { page, limit } = req.query as z.infer<typeof DLQQuery>;

      const [items, total] = await Promise.all([
        db.jobRecord.findMany({
          where: { status: JOB_STATUS_DEAD_LETTERED },
          orderBy: { updatedAt: "desc" },
          skip: (page - 1) * limit,
          take: limit,
          include: { events: { orderBy: { createdAt: "desc" }, take: 5 } },
        }),
        db.jobRecord.count({ where: { status: JOB_STATUS_DEAD_LETTERED } }),
      ]);

      return reply.send(ok(paginate(items, page, limit), `Found ${total} dead-lettered job(s)`));
    }
  );

  app.get(
    "/api/dead-letter/:jobId",
    {
      schema: {
        tags: ["Dead Letter Queue"],
        summary: "Get dead-lettered job details",
        params: z.object({ jobId: z.string() }),
      },
    },
    async (req, reply) => {
      const { jobId } = req.params as { jobId: string };

      const record = await db.jobRecord.findFirst({
        where: { id: jobId, status: JOB_STATUS_DEAD_LETTERED },
        include: { events: { orderBy: { createdAt: "asc" } } },
      });
      if (!record) return reply.status(404).send(ok(null, "Dead-lettered job not found"));

      const dlqJob = await dlqQueue.getJob(`dlq:${jobId}`);

      return reply.send(
        ok(
          {
            ...record,
            processingDurationMs:
              record.startedAt && record.completedAt
                ? record.completedAt.getTime() - record.startedAt.getTime()
                : null,
            dlqJobId: dlqJob?.id,
            dlqPayload: dlqJob?.data,
          },
          "Dead-lettered job details"
        )
      );
    }
  );
  app.post(
    "/api/dead-letter/:jobId/requeue",
    {
      schema: {
        tags: ["Dead Letter Queue"],
        summary: "Requeue a dead-lettered job as a new job instance",
        params: z.object({ jobId: z.string() }),
        body: z.object({
          maxAttempts: z.coerce.number().int().min(1).max(10).optional(),
          retryDelay: z.coerce.number().int().min(0).max(60000).optional(),
        }),
      },
    },
    async (req, reply) => {
      const { jobId } = req.params as { jobId: string };
      const { maxAttempts, retryDelay } = req.body as {
        maxAttempts?: number;
        retryDelay?: number;
      };

      const record = await db.jobRecord.findFirst({
        where: { id: jobId, status: JOB_STATUS_DEAD_LETTERED },
      });
      if (!record) return reply.status(404).send(ok(null, "Dead-lettered job not found"));

      const newMaxAttempts = maxAttempts ?? record.maxAttempts;
      const newRetryDelay = retryDelay ?? 1000;

      try {
        const newRecord = await db.jobRecord.create({
          data: {
            type: record.type,
            payload: record.payload as any,
            status: JOB_STATUS_WAITING,
            priority: record.priority,
            attemptsMade: 0,
            maxAttempts: newMaxAttempts,
            originalJobId: record.id,
            submittedAt: new Date(),
          },
        });

        const bullJob = await jobsQueue.add(
          record.type,
          record.payload as any,
          {
            jobId: `job:requeue:${newRecord.id}`,
            attempts: newMaxAttempts,
            backoff: { type: "exponential", delay: newRetryDelay },
            priority: record.priority,
          }
        );

        await db.jobRecord.update({
          where: { id: newRecord.id },
          data: { queueJobId: bullJob.id },
        });

        await db.jobEvent.create({
          data: {
            jobId: newRecord.id,
            eventType: "job.requeued",
            message: "Dead-lettered job requeued as a new instance",
            metadata: { originalJobId: record.id, queueJobId: bullJob.id, maxAttempts: newMaxAttempts },
          },
        });

        await recordQueueEvent("deadletter.requeued", {
          originalJobId: record.id,
          newJobId: newRecord.id,
          queueJobId: bullJob.id,
        });
        broadcast("deadletter.requeued", {
          originalJobId: record.id,
          newJobId: newRecord.id,
          queueJobId: bullJob.id,
          type: record.type,
        });

        return reply.status(201).send(
          ok(
            {
              id: newRecord.id,
              queueJobId: bullJob.id,
              originalJobId: record.id,
              type: record.type,
              status: JOB_STATUS_WAITING,
            },
            "Job requeued"
          )
        );
      } catch (err) {
        logger.error({ err, jobId }, "failed to requeue dead-lettered job");
        return reply.status(500).send(ok(null, "Failed to requeue dead-lettered job"));
      }
    }
  );

  app.delete(
    "/api/dead-letter/:jobId",
    {
      schema: {
        tags: ["Dead Letter Queue"],
        summary: "Remove a dead-lettered entry",
        params: z.object({ jobId: z.string() }),
      },
    },
    async (req, reply) => {
      const { jobId } = req.params as { jobId: string };

      const record = await db.jobRecord.findFirst({
        where: { id: jobId, status: JOB_STATUS_DEAD_LETTERED },
      });
      if (!record) return reply.status(404).send(ok(null, "Dead-lettered job not found"));

      await dlqQueue.remove(`dlq:${jobId}`).catch(() => {});
      await db.jobRecord.delete({ where: { id: jobId } });

      await recordQueueEvent("deadletter.removed", { jobId });
      broadcast("deadletter.removed", { jobId });

      return reply.send(ok({ id: jobId }, "Dead-lettered entry removed"));
    }
  );
  // =========================================================================
  // Workers
  // =========================================================================
  app.get(
    "/api/workers",
    {
      schema: {
        tags: ["Workers"],
        summary: "List worker records",
        description: "Observed worker health persisted in PostgreSQL.",
      },
    },
    async (req, reply) => {
      const workers = await db.workerRecord.findMany({
        orderBy: [{ status: "asc" }, { workerName: "asc" }],
      });
      return reply.send(ok(workers, `Found ${workers.length} worker(s)`));
    }
  );

  // =========================================================================
  // Analytics
  // =========================================================================
  app.get(
    "/api/analytics",
    {
      schema: {
        tags: ["Analytics"],
        summary: "Operational analytics",
        description: "Aggregated metrics from persisted job history.",
      },
    },
    async (req, reply) => {
      const now = new Date();
      const twentyFourHoursAgo = new Date(now.getTime() - 24 * 60 * 60 * 1000);
      const sevenDaysAgo = new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000);

      const [total, completed24h, failed24h, retryCount, deadLetterCount] =
        await Promise.all([
          db.jobRecord.count(),
          db.jobRecord.count({
            where: { status: JOB_STATUS_COMPLETED, completedAt: { gte: twentyFourHoursAgo } },
          }),
          db.jobRecord.count({
            where: { status: JOB_STATUS_FAILED, updatedAt: { gte: twentyFourHoursAgo } },
          }),
          db.jobEvent.count({
            where: { eventType: "job.failed", createdAt: { gte: sevenDaysAgo } },
          }),
          db.jobRecord.count({ where: { status: JOB_STATUS_DEAD_LETTERED } }),
        ]);

      const durationRows = await db.jobRecord.findMany({
        where: {
          status: JOB_STATUS_COMPLETED,
          startedAt: { not: null },
          completedAt: { not: null },
        },
        select: { startedAt: true, completedAt: true },
        take: 1000,
        orderBy: { completedAt: "desc" },
      });

      let avgDurationMs = 0;
      if (durationRows.length > 0) {
        const sum = durationRows.reduce(
          (acc, r) => acc + (r.completedAt!.getTime() - r.startedAt!.getTime()),
          0
        );
        avgDurationMs = sum / durationRows.length;
      }

      const successRate = total > 0 ? ((completed24h / Math.max(total, 1)) * 100) : 0;

      const throughput = await db.jobRecord.groupBy({
        by: ["completedAt"],
        where: {
          status: JOB_STATUS_COMPLETED,
          completedAt: { gte: sevenDaysAgo },
        },
        _count: { id: true },
        orderBy: { completedAt: "asc" },
      });

      return reply.send(
        ok(
          {
            totalJobs: total,
            completed24h,
            failed24h,
            failureRate24h: total > 0 ? (failed24h / total) * 100 : 0,
            retryFrequency7d: retryCount,
            deadLetterCount,
            averageProcessingDurationMs: Math.round(avgDurationMs),
            successRate: Math.round(successRate * 100) / 100,
            definitions: {
              completed24h: "Jobs completed in the last 24 hours",
              failed24h: "Jobs that failed in the last 24 hours",
              failureRate24h: "Share of all jobs that failed in the last 24 hours",
              retryFrequency7d: "Job-failed events recorded in the last 7 days",
              deadLetterCount: "Total jobs currently in the dead-letter state",
              averageProcessingDurationMs: "Average completed-job duration in milliseconds",
              successRate: "Share of completed jobs (sample-based)",
            },
            throughputOverTime: throughput.map((t) => ({
              completedAt: t.completedAt,
              count: t._count.id,
            })),
          },
          "Analytics"
        )
      );
    }
  );

  // =========================================================================
  // SSE event stream
  // =========================================================================
  app.get("/api/events", async (req, reply) => {
    const clientId = crypto.randomUUID();
    const stream = new ReadableStream({
      start(controller) {
        const write = (data: string) => {
          controller.enqueue(new TextEncoder().encode(data));
        };
        const remove = addSSEClient(clientId, write);
        req.raw.socket.on("close", remove);
        req.raw.socket.on("error", remove);
      },
    });

    reply.header("Content-Type", "text/event-stream");
    reply.header("Cache-Control", "no-cache, no-transform");
    reply.header("Connection", "keep-alive");
    reply.header("X-Accel-Buffering", "no");
    return reply.send(stream);
  });

});



