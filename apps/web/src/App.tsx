import { FormEvent, useCallback, useEffect, useState } from "react";

interface QueueStats {
  queue: string;
  streamLength: number;
  delayedCount: number;
  dlqCount: number;
}

interface DeadLetterJob {
  id: string;
  queue: string;
  name: string;
  attempt: number;
  lastError: string;
  failedAt: string;
  payload: Record<string, unknown>;
}

interface WorkerHeartbeat {
  workerId: string;
  queues: string[];
  concurrency: number;
  activeJobs: number;
  lastSeenAt: string;
}

interface LifecycleEvent {
  type: string;
  queue: string;
  jobId: string;
  jobName: string;
  attempt: number;
  timestamp: string;
  detail?: string;
}

const API_BASE = import.meta.env.VITE_API_URL ?? "";

export default function App() {
  const [queue, setQueue] = useState("emails");
  const [stats, setStats] = useState<QueueStats | null>(null);
  const [dlq, setDlq] = useState<DeadLetterJob[]>([]);
  const [workers, setWorkers] = useState<WorkerHeartbeat[]>([]);
  const [events, setEvents] = useState<LifecycleEvent[]>([]);
  const [sseConnected, setSseConnected] = useState(false);

  const [jobName, setJobName] = useState("welcome_email");
  const [payloadText, setPayloadText] = useState('{"to": "user@example.com"}');
  const [delayMs, setDelayMs] = useState("0");
  const [statusMsg, setStatusMsg] = useState("");

  const refresh = useCallback(async () => {
    try {
      const [sRes, dRes, wRes] = await Promise.all([
        fetch(`${API_BASE}/api/v1/queues/${encodeURIComponent(queue)}/stats`),
        fetch(`${API_BASE}/api/v1/queues/${encodeURIComponent(queue)}/dlq`),
        fetch(`${API_BASE}/api/v1/workers`),
      ]);
      if (sRes.ok) setStats((await sRes.json()) as QueueStats);
      if (dRes.ok) {
        const body = (await dRes.json()) as { jobs: DeadLetterJob[] };
        setDlq(body.jobs);
      }
      if (wRes.ok) {
        const body = (await wRes.json()) as { workers: WorkerHeartbeat[] };
        setWorkers(body.workers);
      }
    } catch {
      // Control plane offline
    }
  }, [queue]);

  useEffect(() => {
    void refresh();
    const id = setInterval(() => void refresh(), 3000);
    return () => clearInterval(id);
  }, [refresh]);

  useEffect(() => {
    const es = new EventSource(`${API_BASE}/api/v1/events/stream`);
    es.addEventListener("connected", () => setSseConnected(true));
    const types = ["job.enqueued", "job.completed", "job.retried", "job.dead_letter", "dlq.replayed"];
    types.forEach((evtType) => {
      es.addEventListener(evtType, (ev) => {
        const parsed = JSON.parse((ev as MessageEvent<string>).data) as LifecycleEvent;
        setEvents((prev) => [parsed, ...prev].slice(0, 40));
        void refresh();
      });
    });
    es.onerror = () => setSseConnected(false);
    return () => es.close();
  }, [refresh]);

  async function handleEnqueue(e: FormEvent) {
    e.preventDefault();
    setStatusMsg("");
    try {
      const payload = JSON.parse(payloadText) as Record<string, unknown>;
      const res = await fetch(`${API_BASE}/api/v1/jobs`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          queue,
          name: jobName,
          payload,
          delayMs: Number(delayMs) || 0,
        }),
      });
      const body = (await res.json()) as { job?: { id: string }; message?: string };
      if (!res.ok) {
        setStatusMsg(body.message ?? "Failed to enqueue job");
        return;
      }
      setStatusMsg(`Enqueued ${body.job?.id.slice(0, 8)} on "${queue}"`);
      void refresh();
    } catch (err) {
      setStatusMsg(err instanceof Error ? err.message : "Invalid JSON payload");
    }
  }

  async function handleReplay(jobId: string) {
    const res = await fetch(
      `${API_BASE}/api/v1/queues/${encodeURIComponent(queue)}/dlq/${encodeURIComponent(jobId)}/replay`,
      { method: "POST" }
    );
    if (res.ok) {
      setStatusMsg(`Replayed ${jobId.slice(0, 8)}`);
      void refresh();
    }
  }

  return (
    <div className="shell">
      <header className="topbar">
        <div>
          <h1>PulseQueue Observability Console</h1>
          <p>Real-time Redis Streams telemetry, worker heartbeats &amp; DLQ replay</p>
        </div>
        <div style={{ display: "flex", gap: "10px", alignItems: "center" }}>
          <select value={queue} onChange={(e) => setQueue(e.target.value)} style={{ width: 150 }}>
            <option value="emails">emails</option>
            <option value="invoices">invoices</option>
            <option value="webhooks">webhooks</option>
          </select>
          <span className={`pill ${sseConnected ? "live" : ""}`}>
            {sseConnected ? "● SSE LIVE" : "○ SSE OFFLINE"}
          </span>
        </div>
      </header>

      <section className="grid-3">
        <div className="card">
          <div className="muted">Stream Backlog ({queue})</div>
          <div className="kpi">{stats?.streamLength ?? 0}</div>
        </div>
        <div className="card">
          <div className="muted">Delayed / Scheduled Retries</div>
          <div className="kpi" style={{ color: "var(--amber)" }}>{stats?.delayedCount ?? 0}</div>
        </div>
        <div className="card">
          <div className="muted">Dead-Letter Queue</div>
          <div className="kpi" style={{ color: "var(--red)" }}>{stats?.dlqCount ?? 0}</div>
        </div>
      </section>

      <section className="grid-2">
        <div className="card">
          <h2>Enqueue Job</h2>
          <form onSubmit={handleEnqueue}>
            <div className="form-row">
              <input value={jobName} onChange={(e) => setJobName(e.target.value)} placeholder="Job name" />
              <input value={delayMs} onChange={(e) => setDelayMs(e.target.value)} placeholder="Delay (ms)" />
            </div>
            <textarea rows={3} value={payloadText} onChange={(e) => setPayloadText(e.target.value)} />
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginTop: 10 }}>
              <span className="mono muted">{statusMsg}</span>
              <button type="submit">Dispatch Job</button>
            </div>
          </form>
        </div>

        <div className="card">
          <h2>Active Workers ({workers.length})</h2>
          <div className="list">
            {workers.length === 0 && <div className="muted">No active worker heartbeats.</div>}
            {workers.map((w) => (
              <div key={w.workerId} className="item">
                <div>
                  <div className="mono">{w.workerId}</div>
                  <div className="muted">queues: {w.queues.join(", ")}</div>
                </div>
                <span className="badge ok">
                  {w.activeJobs}/{w.concurrency} slots
                </span>
              </div>
            ))}
          </div>
        </div>
      </section>

      <section className="grid-2">
        <div className="card">
          <h2>Dead-Letter Queue Inspector ({dlq.length})</h2>
          <div className="list">
            {dlq.length === 0 && <div className="muted">Dead-letter queue is empty.</div>}
            {dlq.map((job) => (
              <div key={job.id} className="item">
                <div>
                  <div>
                    <strong>{job.name}</strong> <span className="mono muted">#{job.id.slice(0, 8)}</span>
                  </div>
                  <div className="muted">{job.lastError}</div>
                </div>
                <button type="button" className="secondary" onClick={() => handleReplay(job.id)}>
                  Replay
                </button>
              </div>
            ))}
          </div>
        </div>

        <div className="card">
          <h2>Live SSE Event Stream</h2>
          <div className="list">
            {events.length === 0 && <div className="muted">Waiting for job lifecycle events…</div>}
            {events.map((ev, i) => (
              <div key={`${ev.jobId}-${ev.type}-${i}`} className="item">
                <div>
                  <span className={`badge ${ev.type.includes("dead") ? "err" : ev.type.includes("retried") ? "warn" : "ok"}`}>
                    {ev.type}
                  </span>{" "}
                  <strong>{ev.jobName}</strong>
                  <div className="mono muted">{ev.queue} · attempt {ev.attempt}</div>
                </div>
                <span className="mono muted">{new Date(ev.timestamp).toLocaleTimeString()}</span>
              </div>
            ))}
          </div>
        </div>
      </section>
    </div>
  );
}
