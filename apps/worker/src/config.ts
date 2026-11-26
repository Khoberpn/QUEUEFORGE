import { z } from "zod";

const configSchema = z.object({
  NODE_ENV: z.string().default("development"),
  PORT: z.string().transform((val) => parseInt(val, 10) || 3002).default("3002"),
  DATABASE_URL: z.string().min(1, "DATABASE_URL is required"),
  REDIS_HOST: z.string().default("redis"),
  REDIS_PORT: z.string().transform((val) => parseInt(val, 10) || 6379).default("6379"),
  REDIS_PASSWORD: z.string().optional(),
  QUEUE_NAME: z.string().default("queueforge:jobs"),
  CONCURRENCY: z.string().transform((val) => parseInt(val, 10) || 5).default("5"),
  WORKER_NAME: z.string().default("worker-1"),
  LOG_LEVEL: z.string().default("info"),
});

export type Config = z.infer<typeof configSchema>;

export const config = configSchema.parse(process.env);
