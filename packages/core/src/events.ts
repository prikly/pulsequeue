import { EventEmitter } from "node:events";

export type PulseEventType =
  | "job.enqueued"
  | "job.completed"
  | "job.retried"
  | "job.dead_letter"
  | "dlq.replayed";

export interface PulseLifecycleEvent {
  type: PulseEventType;
  queue: string;
  jobId: string;
  jobName: string;
  attempt: number;
  timestamp: string;
  detail?: string;
}

/**
 * In-process pub/sub event bus powering the SSE live telemetry stream.
 */
export class PulseEventBus extends EventEmitter {
  publish(event: PulseLifecycleEvent): void {
    this.emit("lifecycle", event);
  }

  subscribe(listener: (event: PulseLifecycleEvent) => void): () => void {
    this.on("lifecycle", listener);
    return () => {
      this.off("lifecycle", listener);
    };
  }
}
