/**
 * QUEUEFORGE — API server entry point.
 *
 * Fastify application with CORS, rate limiting, Swagger/OpenAPI docs,
 * route registration, QueueEvents listeners, and graceful shutdown.
 */

import fastify from "fastify";
import fastifyCors from "@fastify/cors";
import fastifyRateLimit from "@fastify/rate-limit";
import fastifySwagger from "@fastify/swagger";
import fastifySwaggerUi from "@fastify/swagger-ui";
import fp from "fastify-plugin";

import { config } from "./config.js";
import { logger } from "./logger.js";
import { db } from "./db.js";
import {
  attachQueueEventListeners,
  shutdownQueue,
} from "./queue.js";
import routes from "./routes.js";

async function buildApp() {
  const app = fastify({
    logger,
    requestTimeout: 30_000,
    keepAliveTimeout: 5_000,
  });

  // CORS — restrict to configured frontend origin in production
  await app.register(fastifyCors, {
    origin: config.NODE_ENV === "production" ? config.FRONTEND_URL : true,
    methods: ["GET", "POST", "DELETE", "OPTIONS"],
    allowedHeaders: ["Content-Type", "Authorization"],
  });

  // Rate limiting for write endpoints
  await app.register(fastifyRateLimit, {
    max: 100,
    timeWindow: 60 * 1000,
    ban: 2,
    keyGenerator: (req) => req.ip ?? "anonymous",
  });

  // OpenAPI / Swagger documentation
  await app.register(fastifySwagger, {
    openapi: {
      info: {
        title: "QUEUEFORGE API",
        description: "Asynchronous Job Processing & Queue Management Platform",
        version: "1.0.0",
      },
      servers: [{ url: config.API_URL, description: "API server" }],
      tags: [
        { name: "Health", description: "Service health" },
        { name: "Jobs", description: "Job submission and lifecycle" },
        { name: "Queue", description: "Queue controls and stats" },
        { name: "Dead Letter Queue", description: "Dead-letter job management" },
        { name: "Workers", description: "Worker records" },
        { name: "Analytics", description: "Operational analytics" },
      ],
    },
  });

  await app.register(fastifySwaggerUi, {
    routePrefix: "/docs",
    uiConfig: { docExpansion: "list" },
  });

  // REST routes
  await app.register(fp(routes));

  // Health ready endpoint
  app.get("/api/ready", async () => ({ status: "ready", service: "api" }));

  return app;
}

async function main() {
  const app = await buildApp();

  // Attach BullMQ QueueEvents observers (listens to Redis for lifecycle events)
  try {
    attachQueueEventListeners();
  } catch (err) {
    logger.warn({ err }, "QueueEvents listener attach failed; SSE may be limited");
  }

  const address = await app.listen({ port: config.PORT, host: config.HOST });
  logger.info({ address, port: config.PORT }, "QUEUEFORGE API listening");

  // Graceful shutdown
  const signals = ["SIGINT", "SIGTERM"];
  for (const signal of signals) {
    process.on(signal as any, async () => {
      logger.info({ signal }, "Received shutdown signal");
      try {
        await shutdownQueue();
      } catch {
        // ignore
      }
      try {
        await app.close();
      } catch {
        // ignore
      }
      try {
        await db.$disconnect();
      } catch {
        // ignore
      }
      process.exit(0);
    });
  }
}

main().catch((err) => {
  logger.error({ err }, "API server failed to start");
  process.exit(1);
});
