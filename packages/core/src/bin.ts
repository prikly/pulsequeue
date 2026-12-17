import { createServer } from "node:http";
import { resolve } from "node:path";
import { RedisQueueBroker } from "./broker.js";
import { CronScheduler } from "./cron.js";
import { PulseEventBus } from "./events.js";
import { createControlPlaneHandler } from "./server.js";
import { PulseWorker } from "./worker.js";

const port = Number(process.env.PORT ?? 4100);
const staticDir = resolve(process.cwd(), "apps/web/dist");

const eventBus = new PulseEventBus();
const broker = new RedisQueueBroker({ eventBus });

const worker = new PulseWorker({
  queue: "emails",
  broker,
  concurrency: 4,
});
worker.register("welcome_email", async () => {
  await new Promise((r) => setTimeout(r, 25));
});

const cron = new CronScheduler(broker);
cron.register({
  id: "hourly-digest",
  cron: "0 * * * *",
  queue: "emails",
  jobName: "welcome_email",
  payload: { source: "cron" },
});

const server = createServer(createControlPlaneHandler({ broker, eventBus, staticDir }));

worker.start();
cron.start();
server.listen(port, () => {
  console.log(`PulseQueue control plane + UI listening on http://127.0.0.1:${port}`);
});

async function shutdown() {
  cron.stop();
  await worker.stop();
  server.close();
  await broker.close();
}

process.on("SIGINT", () => void shutdown());
process.on("SIGTERM", () => void shutdown());
