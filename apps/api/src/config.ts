/**
 * QUEUEFORGE — API configuration.
 * Environment-based configuration with sensible defaults.
 * Credentials are never exported to the frontend.
 */

import { z } from "zod";

const configSchema = z.object({
  NODE_ENV: z.string().default("development"),
  PORT: z.string().transform((val) => parseInt(val, 10) || 3001).default("3001"),
  HOST: z.string().default("0.0.0.0"),
  DATABASE_URL: z.string().min(1, "DATABASE_URL is required"),
  REDIS_URL: z.string().min(1, "REDIS_URL is required"),
  REDIS_HOST: z.string().default("redis"),
  REDIS_PORT: z.string().transform((val) => parseInt(val, 10) || 6379).default("6379"),
  REDIS_PASSWORD: z.string().optional(),
  API_URL: z.string().default("http://localhost:3001"),
  FRONTEND_URL: z.string().default("http://localhost:3000"),
  QUEUE_NAME: z.string().default("queueforge:jobs"),
  DLQ_NAME: z.string().default("queueforge:dlq"),
  MAX_PAYLOAD_BYTES: z.string().transform((val) => parseInt(val, 10) || 256 * 1024).default("262144"),
  LOG_LEVEL: z.string().default("info"),
});

export type Config = z.infer<typeof configSchema>;

function loadConfig(): Config {
  return configSchema.parse(process.env);
}

export const config = loadConfig();
