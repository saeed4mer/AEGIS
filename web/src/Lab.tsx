import { useEffect, useState, type ChangeEvent, type FormEvent } from "react";
import { Arrow } from "./SiteChrome";
import { LabRecovery } from "./LabRecovery";
import { IntakeError, fields, intake, type Config, type Field, type Job, type Mapping, type Report } from "./lab-intake";
import "./lab.css";

type Draft = {
  name: string;
  csv: string;
  headers: string[];
  mapping: Mapping;
  report: Report | null;
};

const phases = {
  starting: "Starting isolated PostgreSQL",
  writing: "Writing invoice transactions",
  exporting: "Exporting the audit outbox",
  checking: "Checking the sealed evidence",
};

const number = new Intl.NumberFormat("en-AE");

function errorMessage(error: unknown) {
  return error instanceof IntakeError ? error.message : "Connect to the local intake service and try again.";
}

function runFromUrl() {
  const run = new URLSearchParams(location.hash.slice(1)).get("run");
  return run && /^[0-9a-f-]{36}$/.test(run) ? run : null;
}

function DraftReport({ report }: { report: Report }) {
  const { stats } = report;
  const metrics = [
    ["Line rows", stats.rows],
    ["Invoice IDs", stats.invoices],
    ["Duplicate lines", stats.duplicates],
    ["Missing values", stats.missing],
    ["Invalid values", stats.invalid],
    ["Financial issues", stats.financial],
  ] as const;
  return (
    <section className="lab-panel" aria-labelledby="assessment-title">
      <div className="lab-panel-heading">
        <h2 id="assessment-title">Dataset assessment</h2>
        <span className={report.ready ? "lab-ok" : "lab-warn"}>
          {report.ready ? "Compatible" : `${number.format(stats.issueCount)} ${stats.issueCount === 1 ? "finding" : "findings"}`}
        </span>
      </div>
      <dl className="lab-metrics">
        {metrics.map(([label, value], index) => (
          <div key={label}>
            <dt>{label}</dt>
            <dd className={index > 1 && value ? "lab-warn" : undefined}>{value === null ? "—" : number.format(value)}</dd>
          </div>
        ))}
      </dl>
      {report.issues.length > 0 && (
        <div className="lab-findings">
          <h3>What to fix</h3>
          <ul>
            {report.issues.map(({ row, field, message }, index) => (
              <li key={index}>
                {(row !== null || field) && <strong>{[row !== null ? `CSV line ${row}` : null, field].filter(Boolean).join(" · ")}</strong>}
                <span>{message}</span>
              </li>
            ))}
          </ul>
          {stats.issueCount > report.issues.length && (
            <p>Showing the first {report.issues.length} of {number.format(stats.issueCount)} findings.</p>
          )}
        </div>
      )}
      {report.preview.length > 0 && (
        <>
          <div className="lab-preview-heading"><h3>Dataset preview</h3><span>First {report.preview.length} mapped rows</span></div>
          <p className="lab-table-hint">Scroll across to see every CSV column.</p>
          <div className="lab-table-wrap" tabIndex={0} role="region" aria-label="Dataset preview table">
            <table className="lab-table">
              <thead><tr><th scope="col">CSV line</th>{fields.map(([field, , heading]) => <th key={field} scope="col">{heading}</th>)}</tr></thead>
              <tbody>
                {report.preview.map((row) => (
                  <tr key={row.row}>
                    <th scope="row">{row.row}</th>
                    {fields.map(([field]) => <td key={field}>{row[field] || "—"}</td>)}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </>
      )}
    </section>
  );
}

function Contract({ config, showTemplate, expanded }: { config: Config | null; showTemplate: boolean; expanded: boolean }) {
  return (
    <details className="lab-panel lab-contract" open={expanded}>
      <summary>Supported CSV format</summary>
      <p>Use one row per invoice line, with one initial revision per invoice. Number the lines from 1 and repeat each invoice’s total tax and gross on its rows.</p>
      <ul>
        <li>Currency is AED. Enter amounts as whole fils.</li>
        <li>Gross equals line net total plus tax. Tax is exactly 5% of net.</li>
        {config && <li>Up to {number.format(config.maxRows)} lines, {config.maxInvoices} invoices, or {config.maxBytes / 1024} KiB per CSV.</li>}
      </ul>
      {config && showTemplate && <a className="guide-text-link" href="/api/intake/template">Download CSV template <Arrow direction="down" /></a>}
    </details>
  );
}

function EvidencePanel({ job, runId, report, canSeal, statusError, sealError, checking, start, retry }: {
  job: Job | null;
  runId: string | null;
  report: Report | null;
  canSeal: boolean;
  statusError: string;
  sealError: string;
  checking: boolean;
  start: () => void;
  retry: () => void;
}) {
  return (
    <section className="lab-panel lab-evidence" aria-labelledby="evidence-title">
      <div className="lab-panel-heading">
        <h2 id="evidence-title">Source evidence</h2>
        {job?.state === "ready" && <span className="lab-ok">Sealed</span>}
      </div>
      <div className="lab-evidence-body">
        {job?.state === "ready" ? (
          <>
            <p>AEGIS checked the sealed audit export against the source records. This is the baseline for a later recovery experiment.</p>
            <dl className="lab-receipt">
              <div><dt>Committed through</dt><dd>Revision {job.checkpoint}</dd></div>
              <div><dt>Source records</dt><dd>{job.invoices} invoices · {job.lines} lines</dd></div>
              <div><dt>Run ID</dt><dd><code>{job.runId}</code></dd></div>
              <div><dt>Local workspace</dt><dd><code>{job.workspace}</code></dd></div>
            </dl>
            <button className="lab-secondary" type="button" onClick={() => document.getElementById("lab-recovery-title")?.focus()}>
              Go to recovery experiment <Arrow direction="down" />
            </button>
          </>
        ) : job?.state === "failed" ? (
          <p className="lab-warn" role="status">{job.message}</p>
        ) : statusError ? (
          <>
            <p className="lab-warn" role="status">{statusError}</p>
            <button type="button" className="lab-secondary" onClick={retry}>Check run status</button>
          </>
        ) : job?.state === "working" ? (
          <div role="status">
            <strong>{phases[job.phase]}</strong>
            {job.phase === "writing" && <p>{job.committed} of {job.invoices} invoices committed</p>}
          </div>
        ) : runId || checking ? (
          <p role="status">{runId ? "Checking evidence run…" : "Starting evidence job…"}</p>
        ) : (
          <p>{report?.ready
            ? "Write the validated invoices to isolated PostgreSQL and seal the audit export."
            : "Validate a dataset to prepare the independently kept records for a recovery experiment."}</p>
        )}
        {sealError && <p className="lab-warn" role="alert">{sealError}</p>}
        {(!runId || job?.state === "failed") && (
          <button type="button" className="explore-link guide-primary lab-evidence-button"
            onClick={start} disabled={!canSeal || checking}>
            Establish source evidence <Arrow />
          </button>
        )}
      </div>
    </section>
  );
}

export function Lab() {
  const fromResult = new URLSearchParams(location.search).get("from") === "result";
  const [mode, setMode] = useState<"sample" | "csv">("sample");
  const [config, setConfig] = useState<Config | null>(null);
  const [apiError, setApiError] = useState("");
  const [connectionAttempt, setConnectionAttempt] = useState(0);
  const [count, setCount] = useState("8");
  const [seed, setSeed] = useState("42");
  const [draft, setDraft] = useState<Draft | null>(null);
  const [activity, setActivity] = useState<"dataset" | "seal" | null>(null);
  const [formError, setFormError] = useState("");
  const [runId, setRunId] = useState(runFromUrl);
  const [job, setJob] = useState<Job | null>(null);
  const [statusError, setStatusError] = useState("");
  const [sealError, setSealError] = useState("");
  const [statusAttempt, setStatusAttempt] = useState(0);
  const [recovering, setRecovering] = useState(false);
  const locked = recovering || activity !== null || (runId !== null && !statusError && (!job || job.state === "working"));
  const report = draft?.report ?? null;

  useEffect(() => {
    const controller = new AbortController();
    intake<Config>("config", undefined, controller.signal).then(setConfig, (error) => {
      if (!controller.signal.aborted) setApiError(errorMessage(error));
    });
    return () => controller.abort();
  }, [connectionAttempt]);

  useEffect(() => {
    const openRun = () => {
      setRunId(runFromUrl());
      setStatusAttempt((attempt) => attempt + 1);
      setJob(null);
      setStatusError("");
      setSealError("");
      setFormError("");
      setDraft(null);
    };
    window.addEventListener("hashchange", openRun);
    return () => window.removeEventListener("hashchange", openRun);
  }, []);

  useEffect(() => {
    if (!runId) return;
    const controller = new AbortController();
    let timer: number | undefined;
    const poll = async () => {
      try {
        const current = await intake<Job>(`evidence/${runId}`, undefined, controller.signal);
        if (controller.signal.aborted) return;
        setJob(current);
        setStatusError("");
        if (current.state === "working") timer = window.setTimeout(poll, 800);
      } catch (error) {
        if (!controller.signal.aborted) setStatusError(errorMessage(error));
      }
    };
    void poll();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [runId, statusAttempt]);

  function selectRun(id: string | null) {
    const url = new URL(location.href);
    url.hash = id ? `run=${id}` : "";
    history.replaceState(history.state, "", url);
    setRunId(id);
    setJob(null);
    setStatusError("");
    setSealError("");
  }

  function pickMode(next: typeof mode) {
    if (next === mode) return;
    selectRun(null);
    setFormError("");
    setDraft(null);
    setMode(next);
  }

  function fillDraft(name: string, csv: string, next: Report) {
    setDraft({ name, csv, headers: next.headers, mapping: next.mapping, report: next });
  }

  async function generate(event: FormEvent) {
    event.preventDefault();
    selectRun(null);
    setFormError("");
    setDraft(null);
    setActivity("dataset");
    try {
      const sample = await intake<{ csv: string; report: Report }>("sample", { count: Number(count), seed: Number(seed) });
      fillDraft(`Sample · ${count} invoices · seed ${seed}`, sample.csv, sample.report);
    } catch (error) {
      setFormError(errorMessage(error));
    } finally {
      setActivity(null);
    }
  }

  async function upload(event: ChangeEvent<HTMLInputElement>) {
    const file = event.currentTarget.files?.[0];
    event.currentTarget.value = "";
    if (!file || !config) return;
    selectRun(null);
    setDraft(null);
    setFormError("");
    if (file.size > config.maxBytes) {
      setFormError(`Choose a CSV no larger than ${config.maxBytes / 1024} KiB.`);
      return;
    }
    setActivity("dataset");
    try {
      let csv: string;
      try {
        csv = new TextDecoder("utf-8", { fatal: true }).decode(await file.arrayBuffer());
      } catch {
        throw new IntakeError("Save the file as a UTF-8 CSV and upload it again.");
      }
      const next = await intake<Report>("inspect", { csv });
      fillDraft(file.name, csv, next);
    } catch (error) {
      setFormError(errorMessage(error));
    } finally {
      setActivity(null);
    }
  }

  function mapField(field: Field, value: string) {
    if (!draft) return;
    selectRun(null);
    setFormError("");
    setDraft({ ...draft, report: null, mapping: { ...draft.mapping, [field]: value ? Number(value) : null } });
  }

  async function validate() {
    if (!draft) return;
    setFormError("");
    setActivity("dataset");
    try {
      const next = await intake<Report>("inspect", { csv: draft.csv, mapping: draft.mapping });
      fillDraft(draft.name, draft.csv, next);
    } catch (error) {
      setFormError(errorMessage(error));
    } finally {
      setActivity(null);
    }
  }

  async function seal() {
    if (!draft?.report?.ready) return;
    setSealError("");
    setActivity("seal");
    try {
      const started = await intake<Job>("evidence", { csv: draft.csv, mapping: draft.mapping });
      selectRun(started.runId);
      setJob(started);
    } catch (error) {
      if (error instanceof IntakeError && error.report) fillDraft(draft.name, draft.csv, error.report);
      setSealError(errorMessage(error));
    } finally {
      setActivity(null);
    }
  }

  return (
    <main className="intake-lab" id="guide-content">
      <a className="guide-text-link" href={fromResult ? "/explore#result" : "/explore"}>
        <Arrow direction="left" /> Back to guided exploration
      </a>
      <div className="lab-title">
        <h1>Recovery lab</h1>
        <p>Prepare invoice data and seal the starting records AEGIS will use to check a later restore.</p>
      </div>

      {!config && (
        <section className="lab-connection" aria-label="Intake connection">
          <p role="status">{apiError || "Checking the local intake service…"}</p>
          {apiError && (
            <>
              <button className="lab-secondary" type="button" onClick={() => {
                setApiError("");
                setConnectionAttempt((attempt) => attempt + 1);
              }}>Retry connection</button>
              <details><summary>Start the intake service</summary><p>From the repository root run <code>.venv/Scripts/python.exe -m lab.ui3_intake</code>.</p></details>
            </>
          )}
        </section>
      )}

      <div className="lab-grid">
        <div className="lab-main">
          <section className="lab-panel" aria-labelledby="dataset-title">
            <div className="lab-panel-heading"><h2 id="dataset-title">Choose a dataset</h2></div>
            <div className="lab-dataset">
              <fieldset className="lab-mode" disabled={locked} aria-label="Dataset source">
                <button type="button" aria-pressed={mode === "sample"} onClick={() => pickMode("sample")}>Generate sample data</button>
                <button type="button" aria-pressed={mode === "csv"} onClick={() => pickMode("csv")}>Upload CSV</button>
              </fieldset>
              {mode === "sample" ? (
                <form className="lab-sample" onSubmit={generate}>
                  <fieldset disabled={!config || locked}>
                    <label>Invoices <input required type="number" min="1" max="100" step="1" value={count} onChange={(event) => setCount(event.target.value)} /></label>
                    <label>Seed <input required type="number" min="0" max="999999" step="1" value={seed} onChange={(event) => setSeed(event.target.value)} /></label>
                    <button type="submit" className="explore-link guide-primary">Generate data <Arrow /></button>
                  </fieldset>
                </form>
              ) : (
                <div className="lab-upload">
                  <label>
                    <span className="lab-secondary">Choose a CSV</span>
                    <input type="file" accept=".csv,text/csv" aria-label="Choose a CSV" disabled={!config || locked} onChange={upload} />
                  </label>
                  <span>UTF-8 · one row per invoice line</span>
                  {config && <a className="guide-text-link" href="/api/intake/template">Download CSV template <Arrow direction="down" /></a>}
                </div>
              )}
              {draft && <p className="lab-filename">{draft.name}</p>}
              {activity === "dataset" && <p className="lab-muted" role="status">Checking dataset…</p>}
              {formError && <p className="lab-warn" role="alert">{formError}</p>}
            </div>
            {mode === "csv" && draft && draft.headers.length > 0 && (
              <div className="lab-mapping">
                <h3>Map CSV columns</h3>
                <fieldset disabled={locked}>
                  {fields.map(([field, label]) => (
                    <div className="lab-map-field" key={field}>
                      <label htmlFor={"intake-" + field}>{label}</label>
                      <select id={"intake-" + field} value={draft.mapping[field] ?? ""} onChange={(event) => mapField(field, event.target.value)}>
                        <option value="">Choose a column</option>
                        {draft.headers.map((column, index) => <option key={index} value={index}>{column}</option>)}
                      </select>
                    </div>
                  ))}
                </fieldset>
                <button className="lab-secondary" type="button" disabled={locked} onClick={validate}>Validate dataset</button>
                {!report && <p role="status">Validate the current column mapping to review the dataset.</p>}
              </div>
            )}
          </section>
          {report && <DraftReport report={report} />}
        </div>
        <aside className="lab-sidebar" aria-label="Evidence and CSV format">
          <EvidencePanel job={job} runId={runId} report={report} canSeal={Boolean(report?.ready && config?.postgresAvailable && !locked)}
            checking={activity === "seal"} statusError={statusError} sealError={sealError} start={seal} retry={() => {
              setStatusError("");
              setStatusAttempt((attempt) => attempt + 1);
            }} />
          {config && !config.postgresAvailable && <p className="lab-connection">Set <code>AEGIS_PG_BIN</code> and restart intake to establish evidence.</p>}
          <Contract config={config} showTemplate={mode === "sample"} expanded={job?.state !== "ready"} />
        </aside>
      </div>
      {job?.state === "ready" && (
        <LabRecovery key={job.runId} receipt={job} available={Boolean(config?.recoveryAvailable)} onWorking={setRecovering} />
      )}
    </main>
  );
}
