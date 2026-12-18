import { existsSync, readFileSync } from "node:fs";
import type { IncomingMessage, ServerResponse } from "node:http";
import { extname, join, resolve } from "node:path";
import type { RedisQueueBroker } from "./broker.js";
import type { PulseEventBus } from "./events.js";
import { PulseMetrics } from "./metrics.js";
import type { PostgresJobLedger } from "./pg-ledger.js";
import type { EnqueueOptions } from "./types.js";

export interface ControlPlaneOptions {
  broker: RedisQueueBroker;
  eventBus?: PulseEventBus;
  staticDir?: string;
  metrics?: PulseMetrics;
  ledger?: PostgresJobLedger;
}

const MIME_TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".svg": "image/svg+xml",
  ".json": "application/json",
};

async function readJsonBody(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  for await (const chunk of req) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  const raw = Buffer.concat(chunks).toString("utf8").trim();
  if (!raw) return {};
  const parsed = JSON.parse(raw) as unknown;
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error("Request body must be a JSON object");
  }
  return parsed as Record<string, unknown>;
}

function sendJson(res: ServerResponse, statusCode: number, body: unknown): void {
  res.writeHead(statusCode, {
    "Content-Type": "application/json",
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
  });
  res.end(JSON.stringify(body));
}

function tryServeStatic(res: ServerResponse, staticDir: string | undefined, pathname: string): boolean {
  if (!staticDir || !existsSync(staticDir)) return false;
  const rel = pathname === "/" ? "index.html" : pathname.replace(/^\/+/, "");
  const root = resolve(staticDir);
  const target = resolve(join(root, rel));
  if (!target.startsWith(root) || !existsSync(target)) return false;
  const ext = extname(target);
  res.writeHead(200, { "Content-Type": MIME_TYPES[ext] ?? "application/octet-stream" });
  res.end(readFileSync(target));
  return true;
}

function validateEnqueuePayload(body: Record<string, unknown>): EnqueueOptions {
  const queue = typeof body.queue === "string" ? body.queue.trim() : "";
  const name = typeof body.name === "string" ? body.name.trim() : "";
  const payload = body.payload;

  if (!queue || !/^[a-zA-Z0-9._-]+$/.test(queue)) {
    throw new Error("`queue` must be a non-empty alphanumeric/hyphen/underscore string");
  }
  if (!name) {
    throw new Error("`name` is required");
  }
  if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
    throw new Error("`payload` must be a JSON object");
  }

  return {
    queue,
    name,
    payload: payload as Record<string, unknown>,
    delayMs: typeof body.delayMs === "number" ? body.delayMs : undefined,
    idempotencyKey: typeof body.idempotencyKey === "string" ? body.idempotencyKey : undefined,
    retryPolicy:
      body.retryPolicy && typeof body.retryPolicy === "object"
        ? (body.retryPolicy as EnqueueOptions["retryPolicy"])
        : undefined,
  };
}

/**
 * HTTP Control Plane exposing job enqueueing, queue stats, DLQ inspection/replay,
 * worker heartbeats, and an SSE stream for real-time job lifecycle events.
 */
export function createControlPlaneHandler(options: ControlPlaneOptions) {
  const bus = options.eventBus ?? options.broker.eventBus;
  const metrics = options.metrics ?? new PulseMetrics();
  if (bus && !options.metrics) {
    metrics.attach(bus);
  }

  return async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    const method = req.method ?? "GET";
    const url = new URL(req.url ?? "/", "http://localhost");
    const pathname = url.pathname;

    if (method === "OPTIONS") {
      res.writeHead(204, {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type",
      });
      res.end();
      return;
    }

    try {
      if (method === "GET" && pathname === "/health") {
        const redisOk = await options.broker.ping();
        sendJson(res, redisOk ? 200 : 503, {
          status: redisOk ? "ok" : "degraded",
          redis: redisOk ? "ok" : "unreachable",
        });
        return;
      }

      if (method === "GET" && pathname === "/metrics") {
        res.writeHead(200, { "Content-Type": "text/plain; version=0.0.4; charset=utf-8" });
        res.end(metrics.toPrometheus());
        return;
      }

      if (method === "POST" && pathname === "/api/v1/jobs") {
        const body = await readJsonBody(req);
        const enqueueOpts = validateEnqueuePayload(body);
        const job = await options.broker.enqueue(enqueueOpts);
        if (options.ledger && !job.deduplicated) {
          await options.ledger.recordEnqueued(job);
        }
        sendJson(res, 201, { job });
        return;
      }

      const attemptsMatch = /^\/api\/v1\/jobs\/([^/]+)\/attempts$/.exec(pathname);
      if (method === "GET" && attemptsMatch) {
        if (!options.ledger) {
          sendJson(res, 501, { error: "ledger_disabled", message: "PostgreSQL ledger not configured" });
          return;
        }
        const attempts = await options.ledger.getJobAttempts(decodeURIComponent(attemptsMatch[1]));
        sendJson(res, 200, { count: attempts.length, attempts });
        return;
      }

      const statsMatch = /^\/api\/v1\/queues\/([^/]+)\/stats$/.exec(pathname);
      if (method === "GET" && statsMatch) {
        const stats = await options.broker.getQueueStats(decodeURIComponent(statsMatch[1]));
        sendJson(res, 200, stats);
        return;
      }

      const dlqMatch = /^\/api\/v1\/queues\/([^/]+)\/dlq$/.exec(pathname);
      if (method === "GET" && dlqMatch) {
        const jobs = await options.broker.getDeadLetterJobs(decodeURIComponent(dlqMatch[1]));
        sendJson(res, 200, { count: jobs.length, jobs });
        return;
      }

      const replayMatch = /^\/api\/v1\/queues\/([^/]+)\/dlq\/([^/]+)\/replay$/.exec(pathname);
      if (method === "POST" && replayMatch) {
        const queue = decodeURIComponent(replayMatch[1]);
        const jobId = decodeURIComponent(replayMatch[2]);
        const replayed = await options.broker.replayDeadLetterJob(queue, jobId);
        if (!replayed) {
          sendJson(res, 404, { error: "not_found", message: `DLQ job "${jobId}" not found` });
          return;
        }
        sendJson(res, 200, { replayed });
        return;
      }

      if (method === "GET" && pathname === "/api/v1/workers") {
        const workers = await options.broker.listActiveWorkers();
        sendJson(res, 200, { count: workers.length, workers });
        return;
      }

      if (method === "GET" && pathname === "/api/v1/events/stream") {
        res.writeHead(200, {
          "Content-Type": "text/event-stream",
          "Cache-Control": "no-cache",
          Connection: "keep-alive",
          "Access-Control-Allow-Origin": "*",
        });
        res.write(`event: connected\ndata: ${JSON.stringify({ ok: true })}\n\n`);

        if (!bus) {
          res.end();
          return;
        }

        const unsubscribe = bus.subscribe((event) => {
          res.write(`event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
        });

        req.on("close", () => {
          unsubscribe();
          res.end();
        });
        return;
      }

      if (method === "GET" && tryServeStatic(res, options.staticDir, pathname)) {
        return;
      }

      sendJson(res, 404, { error: "not_found", path: pathname });
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Bad request";
      sendJson(res, 400, { error: "bad_request", message: msg });
    }
  };
}
