import { useEffect, useState } from "react";
import { Arrow } from "./SiteChrome";
import { IntakeError, intake, type Job } from "./lab-intake";

const scenarios = {
  partial: {
    name: "Restore an older tax snapshot",
    description: "Restore the latest headers and lines alongside the previous tax snapshot. AEGIS will look for a verifiable cut and replay any retained revisions it needs.",
  },
  "missing-evidence": {
    name: "Restore without source evidence",
    description: "Make the audit export unavailable in the restored copy. Observe whether AEGIS can establish a recovery point.",
  },
} as const;

type Scenario = keyof typeof scenarios;
type Phase = "starting" | "capture" | "history" | "fault" | "assess" | "replay";
const phases: Record<Phase, string> = {
  starting: "Preparing the isolated experiment",
  capture: "Capturing PostgreSQL transactions through Debezium, Kafka and Flink",
  history: "Writing pinned Iceberg history",
  fault: "Preparing the controlled restore and shutting down the primary",
  assess: "Checking restored snapshots against independent evidence",
  replay: "Replaying retained inputs and independently checking the repair",
};
const milestones: readonly [Phase, string][] = [
  ["starting", "Prepare"],
  ["capture", "Capture changes"],
  ["history", "Write history"],
  ["fault", "Apply failure"],
  ["assess", "Verify restore"],
  ["replay", "Replay and verify"],
];

type Invoice = { grossFils: string; taxFils: string | null; lineNetsFils: string[] };
type RecoveryRun =
  | { runId: string; sourceRunId: string; scenario: Scenario; state: "working"; phase: Phase }
  | { runId: string; sourceRunId: string; scenario: Scenario; state: "failed"; message: string }
  | {
    runId: string; sourceRunId: string; scenario: Scenario; state: "verified" | "refused";
    sourceCut: number; selectedCut: number | null; verifiedCut: number | null;
    checks: { aggregate: string; internal: string; independent: string };
    candidates: { cut: number; verdict: string; findings: string[] }[];
    replayedRevisions: number[]; tableCommits: number | null;
    records: { invoiceId: string; original: Invoice | null; restored: Invoice | null; repaired: Invoice | null }[];
    elapsedSeconds: number; releaseStatus: string; approvalEligible: boolean;
    assessmentPath: string; proofPath: string | null; message?: string;
  };

type Report = Extract<RecoveryRun, { state: "verified" | "refused" }>;

const money = new Intl.NumberFormat("en-AE");
function formatted(value: string) {
  return money.format(BigInt(value));
}

function readRecoveryId() {
  const value = new URLSearchParams(location.hash.slice(1)).get("recovery");
  return value && /^[0-9a-f-]{36}$/.test(value) ? value : null;
}

function message(error: unknown) {
  return error instanceof IntakeError ? error.message : "Connect to the local intake service and try again.";
}

function RecoveryProgress({ phase, scenario }: { phase: Phase; scenario: Scenario }) {
  const steps = scenario === "missing-evidence" ? milestones.slice(0, -1) : milestones;
  const current = steps.findIndex(([key]) => key === phase);
  return (
    <div className="recovery-progress">
      <p role="status">{phases[phase]}</p>
      <ol aria-label="Recovery stages">
        {steps.map(([key, label], index) => (
          <li key={key} aria-current={phase === key ? "step" : undefined} data-complete={index < current}>
            {index < current && <span className="visually-hidden">Completed: </span>}{label}
          </li>
        ))}
      </ol>
      <p className="lab-muted">The run continues if you reload this page. Keep the local intake service running.</p>
    </div>
  );
}

function InvoiceVersion({ invoice }: { invoice: Invoice | null }) {
  if (!invoice) return <span className="lab-muted">Unavailable</span>;
  return (
    <>
      <dl className="recovery-invoice">
        <div><dt>Gross</dt><dd>{formatted(invoice.grossFils)}</dd></div>
        <div><dt>Net</dt><dd>{money.format(invoice.lineNetsFils.reduce((total, value) => total + BigInt(value), 0n))}</dd></div>
        <div><dt>Tax</dt><dd className={invoice.taxFils === null ? "lab-warn" : undefined}>{invoice.taxFils === null ? "Missing" : formatted(invoice.taxFils)}</dd></div>
      </dl>
      <details className="recovery-detail">
        <summary>Line amounts</summary>
        <ol>{invoice.lineNetsFils.map((value, index) => <li key={index}>{formatted(value)}</li>)}</ol>
      </details>
    </>
  );
}

function ReportView({ report }: { report: Report }) {
  const download = `/api/intake/recovery/${report.runId}/report`;
  return (
    <div className="recovery-results">
      <div className="lab-panel-heading">
        <h3>Recovery report</h3>
        <span role="status" className={report.state === "verified" ? "lab-ok" : "lab-warn"}>
          {report.state === "verified" ? "Repair verified" : "Recovery refused"}
        </span>
      </div>
      <div className="recovery-body">
        <p>{scenarios[report.scenario].name}</p>
        {report.message && <p className="lab-warn" role="status">{report.message}</p>}
        <dl className="recovery-facts">
          <div><dt>Source cut</dt><dd>{report.sourceCut}</dd></div>
          <div><dt>Selected cut</dt><dd>{report.selectedCut ?? "None"}</dd></div>
          <div><dt>Verified repair</dt><dd>{report.verifiedCut ?? "None"}</dd></div>
          <div><dt>Business release</dt><dd>{report.releaseStatus}</dd></div>
        </dl>
        <p className="lab-muted">
          {report.elapsedSeconds.toFixed(1)} seconds elapsed
          {report.tableCommits !== null && ` · ${report.tableCommits} table commits`}
          {report.replayedRevisions.length > 0 && ` · Replayed ${report.replayedRevisions.join(", ")}`}
        </p>
        <div className="recovery-check-grid">
          <div>
            <h4>Checks on the newest restore</h4>
            <dl className="lab-receipt">
              <div><dt>Aggregate totals and counts</dt><dd>{report.checks.aggregate}</dd></div>
              <div><dt>Invoice consistency</dt><dd>{report.checks.internal}</dd></div>
              <div><dt>Independent evidence</dt><dd>{report.checks.independent}</dd></div>
            </dl>
          </div>
          <div>
            <h4>Candidate decisions</h4>
            <ol className="recovery-candidates">
              {report.candidates.map(({ cut, verdict, findings }) => (
                <li key={cut}>
                  <strong>Cut {cut}</strong><span className={verdict === "VERIFIED" ? "lab-ok" : "lab-warn"}>{verdict}</span>
                  {findings.length > 0 && <p>{findings.map((finding) => finding.replaceAll("_", " ")).join(" · ")}</p>}
                </li>
              ))}
            </ol>
          </div>
        </div>
        {report.records.length > 0 && (
          <div>
            <h4>Affected invoices · AED fils</h4>
            <p className="lab-table-hint">Scroll across to compare all three versions.</p>
            <div className="lab-table-wrap" role="region" aria-label="Original, restored, and repaired invoices" tabIndex={0}>
              <table className="lab-table recovery-comparison">
                <thead><tr><th scope="col">Invoice</th><th scope="col">Original</th><th scope="col">Restored</th><th scope="col">Repaired</th></tr></thead>
                <tbody>{report.records.map((row) => (
                  <tr key={row.invoiceId}>
                    <th scope="row">{row.invoiceId}</th>
                    <td><InvoiceVersion invoice={row.original} /></td>
                    <td><InvoiceVersion invoice={row.restored} /></td>
                    <td><InvoiceVersion invoice={row.repaired} /></td>
                  </tr>
                ))}</tbody>
              </table>
            </div>
          </div>
        )}
        <div className="recovery-downloads">
          <a className="lab-secondary" href={`${download}.txt`}>Download summary <Arrow direction="down" /></a>
          <a className="lab-secondary" href={`${download}.json`}>Download JSON <Arrow direction="down" /></a>
        </div>
        <details className="recovery-detail">
          <summary>Evidence and publication</summary>
          <dl className="lab-receipt">
            <div><dt>Intake receipt</dt><dd><code>{report.sourceRunId}</code></dd></div>
            <div><dt>Assessment</dt><dd><code>{report.assessmentPath}</code></dd></div>
            {report.proofPath && <div><dt>Repaired proof</dt><dd><code>{report.proofPath}</code></dd></div>}
            <div><dt>Read target</dt><dd>{report.approvalEligible ? "Eligible for separate read-only approval" : "No verified repaired target"}</dd></div>
          </dl>
        </details>
      </div>
    </div>
  );
}

export function LabRecovery({ receipt, available, onWorking }: {
  receipt: Extract<Job, { state: "ready" }>;
  available: boolean;
  onWorking: (working: boolean) => void;
}) {
  const [scenario, setScenario] = useState<Scenario>("partial");
  const [id, setId] = useState(readRecoveryId);
  const [run, setRun] = useState<RecoveryRun | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  const working = submitting || (!error && Boolean(id) && (!run || run.state === "working"));

  useEffect(() => {
    onWorking(working);
    return () => onWorking(false);
  }, [working, onWorking]);

  useEffect(() => {
    if (!id) return;
    const controller = new AbortController();
    let timer: number | undefined;
    async function poll() {
      try {
        const current = await intake<RecoveryRun>(`recovery/${id}`, undefined, controller.signal);
        if (controller.signal.aborted) return;
        if (current.sourceRunId !== receipt.runId) throw new IntakeError("That recovery report belongs to another dataset.");
        setRun(current);
        setError("");
        if (current.state === "working") timer = window.setTimeout(poll, 1_300);
      } catch (defect) {
        if (!controller.signal.aborted) setError(message(defect));
      }
    }
    void poll();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [id, receipt.runId, retry]);

  async function start() {
    setSubmitting(true);
    setError("");
    try {
      const job = await intake<RecoveryRun>("recovery", { runId: receipt.runId, scenario });
      const url = new URL(location.href);
      url.hash = new URLSearchParams({ run: receipt.runId, recovery: job.runId }).toString();
      history.replaceState(history.state, "", url);
      setRun(job);
      setId(job.runId);
    } catch (defect) {
      setError(message(defect));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <section className="lab-panel lab-recovery" id="lab-recovery" aria-labelledby="lab-recovery-title">
      <div className="lab-panel-heading">
        <h2 id="lab-recovery-title" tabIndex={-1}>Run a recovery experiment</h2>
        <span className="lab-muted">Native pipeline · source cut {receipt.checkpoint}</span>
      </div>
      <div className="recovery-body">
        <div className="recovery-controls">
          <label htmlFor="recovery-scenario">Failure scenario</label>
          <select id="recovery-scenario" value={scenario} onChange={(event) => setScenario(event.target.value as Scenario)} disabled={working}>
            {(Object.keys(scenarios) as Scenario[]).map((key) => <option key={key} value={key}>{scenarios[key].name}</option>)}
          </select>
          <p className="lab-muted">{scenarios[scenario].description}</p>
          <button type="button" className="explore-link guide-primary" disabled={working || !available || receipt.invoices < 2}
            onClick={start}>Run failure and recovery <Arrow /></button>
        </div>
        {receipt.invoices < 2 && <p className="lab-warn">Seal a dataset with at least two invoices to run a recovery experiment.</p>}
        {!available && <p className="lab-muted">Install and build the repository’s pinned Windows native runtime to run an experiment.</p>}
        {working && (run?.state === "working"
          ? <RecoveryProgress phase={run.phase} scenario={run.scenario} />
          : <p role="status">Checking the native experiment…</p>)}
        {error && <p role="alert" className="lab-warn">{error}</p>}
        {error && id && <button className="lab-secondary" type="button" onClick={() => {
          setError("");
          setRetry((attempt) => attempt + 1);
        }}>Check experiment status</button>}
        {run?.state === "failed" && <p className="lab-warn" role="status">{run.message}</p>}
      </div>
      {run && (run.state === "verified" || run.state === "refused") && <ReportView report={run} />}
    </section>
  );
}
