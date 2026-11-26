/**
 * QUEUEFORGE — Shared job type registry and validation schemas.
 *
 * Single source of truth for registered job handlers. New job types are
 * added here and become available to the API (submission validation) and
 * the worker (execution).
 */

import { z } from "zod";

// ---------------------------------------------------------------------------
// Job type constants
// ---------------------------------------------------------------------------

export const JOB_TYPE_TEXT_TRANSFORM = "text.transform";
export const JOB_TYPE_MATH_AGGREGATE = "math.aggregate";
export const JOB_TYPE_REPORT_GENERATE = "report.generate";

export const REGISTERED_JOB_TYPES = [
  JOB_TYPE_TEXT_TRANSFORM,
  JOB_TYPE_MATH_AGGREGATE,
  JOB_TYPE_REPORT_GENERATE,
] as const;

export type RegisteredJobType = (typeof REGISTERED_JOB_TYPES)[number];

// ---------------------------------------------------------------------------
// Zod input schemas (validated before enqueue and before execution)
// ---------------------------------------------------------------------------

export const TextTransformInputSchema = z.object({
  text: z.string().min(1, "text is required").max(10000, "text too long"),
  operation: z.enum(["uppercase", "lowercase", "word_count"]),
});

export const MathAggregateInputSchema = z.object({
  numbers: z.array(z.number()).min(1, "numbers must not be empty").max(10000),
  operation: z.enum(["sum", "mean", "min", "max"]),
});

export const ReportGenerateInputSchema = z.object({
  title: z.string().min(1, "title is required").max(200),
  records: z.array(z.record(z.string(), z.unknown())).min(1).max(5000),
});

// ---------------------------------------------------------------------------
// Handler input / result types
// ---------------------------------------------------------------------------

export type TextTransformInput = z.infer<typeof TextTransformInputSchema>;
export type MathAggregateInput = z.infer<typeof MathAggregateInputSchema>;
export type ReportGenerateInput = z.infer<typeof ReportGenerateInputSchema>;

export type JobPayload = TextTransformInput | MathAggregateInput | ReportGenerateInput;

// ---------------------------------------------------------------------------
// Handler signature
// ---------------------------------------------------------------------------

export type JobHandler<Input = any, Output = any> = (
  input: Input,
  context: JobHandlerContext
) => Promise<Output>;

export interface JobHandlerContext {
  jobId: string;
  jobName: string;
  attempt: number;
  maxAttempts: number;
}

// ---------------------------------------------------------------------------
// Job type registry
// ---------------------------------------------------------------------------

export interface RegisteredJobHandler {
  type: RegisteredJobType;
  inputSchema: z.ZodType<any>;
  handler: JobHandler;
  description: string;
  maxPayloadBytes: number;
}

const DEFAULT_MAX_PAYLOAD_BYTES = 256 * 1024; // 256 KB

export const jobTypeRegistry: RegisteredJobHandler[] = [
  {
    type: JOB_TYPE_TEXT_TRANSFORM,
    inputSchema: TextTransformInputSchema,
    description: "Transform text (uppercase / lowercase / word count).",
    maxPayloadBytes: DEFAULT_MAX_PAYLOAD_BYTES,
    handler: async (input: TextTransformInput, context: JobHandlerContext) => {
      switch (input.operation) {
        case "uppercase":
          return { result: input.text.toUpperCase(), operation: "uppercase" };
        case "lowercase":
          return { result: input.text.toLowerCase(), operation: "lowercase" };
        case "word_count": {
          const words = input.text.trim().split(/\s+/).filter(Boolean);
          return { result: words.length, operation: "word_count" };
        }
      }
    },
  },
  {
    type: JOB_TYPE_MATH_AGGREGATE,
    inputSchema: MathAggregateInputSchema,
    description: "Aggregate an array of numbers (sum / mean / min / max).",
    maxPayloadBytes: DEFAULT_MAX_PAYLOAD_BYTES,
    handler: async (input: MathAggregateInput, context: JobHandlerContext) => {
      const { numbers, operation } = input;
      let result: number;
      switch (operation) {
        case "sum":
          result = numbers.reduce((a, b) => a + b, 0);
          break;
        case "mean":
          result = numbers.reduce((a, b) => a + b, 0) / numbers.length;
          break;
        case "min":
          result = Math.min(...numbers);
          break;
        case "max":
          result = Math.max(...numbers);
          break;
      }
      return { result, operation, count: numbers.length };
    },
  },
  {
    type: JOB_TYPE_REPORT_GENERATE,
    inputSchema: ReportGenerateInputSchema,
    description: "Generate a summary report from structured records.",
    maxPayloadBytes: DEFAULT_MAX_PAYLOAD_BYTES,
    handler: async (input: ReportGenerateInput, context: JobHandlerContext) => {
      const recordCount = input.records.length;
      const keyCounts: Record<string, number> = {};
      const numericKeys: string[] = [];
      for (const record of input.records) {
        for (const [key, value] of Object.entries(record)) {
          keyCounts[key] = (keyCounts[key] || 0) + 1;
          if (typeof value === "number" && !numericKeys.includes(key)) {
            numericKeys.push(key);
          }
        }
      }
      return {
        recordCount,
        title: input.title,
        summary: { totalRecords: recordCount, fieldCounts: keyCounts, numericFields: numericKeys },
        generatedAt: new Date().toISOString(),
      };
    },
  },
];


// ---------------------------------------------------------------------------
// Lookup helpers
// ---------------------------------------------------------------------------

export function getJobHandler(type: string): RegisteredJobHandler | undefined {
  return jobTypeRegistry.find((j) => j.type === type);
}

export function isRegisteredJobType(type: string): type is RegisteredJobType {
  return REGISTERED_JOB_TYPES.includes(type as RegisteredJobType);
}

export function validateJobPayload(
  type: string,
  payload: unknown
): { success: true; data: JobPayload } | { success: false; error: z.ZodError } {
  const handler = getJobHandler(type);
  if (!handler) {
    return {
      success: false,
      error: new z.ZodError([{ code: z.ZodIssueCode.custom, message: `Unknown job type: ${type}`, path: [] }]),
    };
  }
  const result = handler.inputSchema.safeParse(payload);
  if (result.success) {
    return { success: true, data: result.data as JobPayload };
  }
  return { success: false, error: result.error };
}

// ---------------------------------------------------------------------------
// Shared status constants
// ---------------------------------------------------------------------------

export const JOB_STATUS_WAITING = "WAITING";
export const JOB_STATUS_DELAYED = "DELAYED";
export const JOB_STATUS_ACTIVE = "ACTIVE";
export const JOB_STATUS_COMPLETED = "COMPLETED";
export const JOB_STATUS_FAILED = "FAILED";
export const JOB_STATUS_DEAD_LETTERED = "DEAD_LETTERED";

export type JobStatus =
  | typeof JOB_STATUS_WAITING
  | typeof JOB_STATUS_DELAYED
  | typeof JOB_STATUS_ACTIVE
  | typeof JOB_STATUS_COMPLETED
  | typeof JOB_STATUS_FAILED
  | typeof JOB_STATUS_DEAD_LETTERED;

export const WORKER_STATUS_ONLINE = "ONLINE";
export const WORKER_STATUS_BUSY = "BUSY";
export const WORKER_STATUS_IDLE = "IDLE";
export const WORKER_STATUS_OFFLINE = "OFFLINE";

export type WorkerStatus =
  | typeof WORKER_STATUS_ONLINE
  | typeof WORKER_STATUS_BUSY
  | typeof WORKER_STATUS_IDLE
  | typeof WORKER_STATUS_OFFLINE;
