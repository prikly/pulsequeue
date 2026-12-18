import type { PulseEventBus, PulseLifecycleEvent } from "./events.js";

/**
 * Tracks queue lifecycle counters and formats Prometheus text exposition metrics.
 */
export class PulseMetrics {
  private enqueuedTotal = 0;
  private completedTotal = 0;
  private retriedTotal = 0;
  private deadLetterTotal = 0;
  private replayedTotal = 0;

  observe(event: PulseLifecycleEvent): void {
    switch (event.type) {
      case "job.enqueued":
        this.enqueuedTotal += 1;
        break;
      case "job.completed":
        this.completedTotal += 1;
        break;
      case "job.retried":
        this.retriedTotal += 1;
        break;
      case "job.dead_letter":
        this.deadLetterTotal += 1;
        break;
      case "dlq.replayed":
        this.replayedTotal += 1;
        break;
    }
  }

  attach(bus: PulseEventBus): () => void {
    return bus.subscribe((ev) => this.observe(ev));
  }

  toPrometheus(): string {
    return [
      "# HELP pulsequeue_jobs_enqueued_total Total jobs enqueued",
      "# TYPE pulsequeue_jobs_enqueued_total counter",
      `pulsequeue_jobs_enqueued_total ${this.enqueuedTotal}`,
      "# HELP pulsequeue_jobs_completed_total Total jobs completed successfully",
      "# TYPE pulsequeue_jobs_completed_total counter",
      `pulsequeue_jobs_completed_total ${this.completedTotal}`,
      "# HELP pulsequeue_jobs_retried_total Total retry attempts scheduled",
      "# TYPE pulsequeue_jobs_retried_total counter",
      `pulsequeue_jobs_retried_total ${this.retriedTotal}`,
      "# HELP pulsequeue_jobs_dead_letter_total Total jobs moved to DLQ",
      "# TYPE pulsequeue_jobs_dead_letter_total counter",
      `pulsequeue_jobs_dead_letter_total ${this.deadLetterTotal}`,
      "# HELP pulsequeue_dlq_replayed_total Total DLQ jobs replayed",
      "# TYPE pulsequeue_dlq_replayed_total counter",
      `pulsequeue_dlq_replayed_total ${this.replayedTotal}`,
      "",
    ].join("\n");
  }
}
