import { useLayoutEffect, useRef, useState, useSyncExternalStore } from "react";
import { Arrow } from "./SiteChrome";
import { amount, invoices, restoredTotal, sourceTotal } from "./story-data";
import { missingEvidenceVerdict, partialRestore, tourSources } from "./tour-evidence";
import "./explore.css";

const tourSteps = [
  { id: "invoices", label: "Invoices", title: "Meet the invoices.", description: "Start with two invoices recorded at the source. Each has a receipt that AEGIS can check later." },
  { id: "check-restore", label: "Compare", title: "The totals match. Is that enough?", description: "The warehouse was restored. First compare the totals. Then check each invoice against its receipt." },
  { id: "recorded-incident", label: "Investigate", title: "Find a recovery point.", description: "In a recorded AEGIS run, one of the restored tables was missing tax history. A recovery point marks the latest transaction in a stretch of verified history." },
  { id: "replay", label: "Replay", title: "Rebuild the missing history.", description: "AEGIS used two retained transactions to rebuild the missing revisions in a separate warehouse. Then it checked the rebuilt history against the source evidence." },
  { id: "result", label: "Result", title: "See what AEGIS proved.", description: "The repaired history passed a fresh check. An approved read target and the history AEGIS has verified can move separately." },
] as const;

function subscribeToHash(listener: () => void) {
  window.addEventListener("hashchange", listener);
  return () => window.removeEventListener("hashchange", listener);
}

function getStepIndex() {
  return tourSteps.findIndex(({ id }) => id === location.hash.slice(1));
}

function Beanie() {
  return (
    <div className="beanie-stage" aria-hidden="true">
      <div className="beanie-plate">
        <div className="beanie">
          <div className="beanie-stem" />
          <div className="beanie-rotor" />
          <div className="beanie-crown">
            <div className="beanie-panel" />
          </div>
          <div className="beanie-cuff" />
          <div className="beanie-tag" />
        </div>
      </div>
    </div>
  );
}

function Welcome({ headingRef, start }: { headingRef: React.Ref<HTMLHeadingElement>; start: () => void }) {
  return (
    <main className="guide-welcome" id="guide-content">
      <div className="guide-welcome-copy">
        <h1 ref={headingRef} tabIndex={-1}>New to <span>AEGIS?</span></h1>
        <p>Follow two invoices through a restore, spot what went wrong, and see how AEGIS proves what it recovered.</p>
        <div className="guide-welcome-actions">
          <a className="explore-link guide-primary" href={`#${tourSteps[0].id}`} onClick={start}>
            Take the guided tour <Arrow />
          </a>
          <a className="guide-text-link" href="/lab">
            Try AEGIS for yourself <Arrow />
          </a>
        </div>
      </div>
      <Beanie />
    </main>
  );
}

function InvoiceRows({ comparison = false }: { comparison?: boolean }) {
  return (
    <table className="guide-table">
      <caption className="visually-hidden">
        {comparison ? "Source and restored amounts in AED" : "Original invoice amounts in AED"}
      </caption>
      <thead>
        <tr>
          <th scope="col">Invoice</th>
          <th scope="col">Source receipt</th>
          {comparison && <th scope="col">Restored</th>}
        </tr>
      </thead>
      <tbody>
        {invoices.map((invoice) => (
          <tr key={invoice.id}>
            <th scope="row">{invoice.id}</th>
            <td>{amount(invoice.source)}</td>
            {comparison && <td className="guide-mismatch">{amount(invoice.restored)}</td>}
          </tr>
        ))}
      </tbody>
      <tfoot>
        <tr>
          <th scope="row">Total · AED</th>
          <td>{amount(sourceTotal)}</td>
          {comparison && <td>{amount(restoredTotal)}</td>}
        </tr>
      </tfoot>
    </table>
  );
}

function InvoicesExample() {
  return (
    <>
      <div className="guide-panel-top">
        <h2>Source invoices</h2>
        <span>AED</span>
      </div>
      <InvoiceRows />
      <div className="guide-flow">
        <div className="guide-flow-route">
          <span>Source ledger</span>
          <Arrow />
          <span>Warehouse</span>
        </div>
        <div className="guide-flow-evidence"><span>Source receipts · kept separately</span></div>
      </div>
      <details className="guide-details">
        <summary>How the data moves</summary>
        <p>PostgreSQL records the invoices and their audit entries. Debezium captures the changes, Kafka retains them, and Flink assembles the revisions for Iceberg. The separately exported audit entries provide the source receipts for verification.</p>
      </details>
    </>
  );
}

function RestoreExample({ compared, compare }: { compared: boolean; compare: () => void }) {
  return (
    <>
      <div className="guide-panel-top">
        <h2>Compare the restore</h2>
        <span>AED</span>
      </div>
      <dl className="guide-totals">
        <div><dt>Source total</dt><dd>{amount(sourceTotal)}</dd></div>
        <div><dt>Restored total</dt><dd>{amount(restoredTotal)}</dd></div>
      </dl>
      <div className="guide-compare-controls">
        <button className="guide-action" type="button" aria-expanded={compared} aria-controls="invoice-comparison" onClick={compare}>
          {compared ? "Hide invoice comparison" : "Compare individual invoices"}
        </button>
      </div>
      <div id="invoice-comparison" hidden={!compared}>
        <InvoiceRows comparison />
        <p className="guide-note guide-mismatch">The amounts were swapped. Both totals still equal AED {amount(sourceTotal)}.</p>
      </div>
      <span role="status" className="visually-hidden">
        {compared ? "Two invoice mismatches found. The source and restored totals are equal." : ""}
      </span>
    </>
  );
}

function CandidateComparison() {
  const { latestCandidate, selectedCandidate, missingTaxHistory } = partialRestore;

  return (
    <>
      <div className="guide-panel-top"><h2>Restored candidates</h2></div>
      <ul className="guide-findings">
        <li>
          <div><strong>Through revision {latestCandidate.cut}</strong><p>Tax history for revisions {missingTaxHistory.map(({ revision }) => revision).join(" and ")} is missing.</p></div>
          <span className="guide-verdict guide-mismatch">{latestCandidate.verdict}</span>
        </li>
        <li>
          <div><strong>Through revision {selectedCandidate.cut}</strong><p>All revisions through {selectedCandidate.cut} match the retained receipts.</p></div>
          <span className="guide-verdict guide-verified">{selectedCandidate.verdict}</span>
        </li>
      </ul>
      <details className="guide-details">
        <summary>What was missing?</summary>
        <p>Cut {latestCandidate.cut} had headers and lines through revision {latestCandidate.cut}, but tax history only through revision {selectedCandidate.cut}. AEGIS compared the recovered history with the independently kept source evidence before selecting cut {selectedCandidate.cut}.</p>
      </details>
    </>
  );
}

function ReplayResult() {
  return (
    <>
      <div className="guide-panel-top"><h2>Revisions rebuilt from retained inputs</h2></div>
      <table className="guide-table">
        <caption className="visually-hidden">Replayed tax history</caption>
        <thead><tr><th scope="col">Revision</th><th scope="col">Invoice</th><th scope="col">History restored</th></tr></thead>
        <tbody>
          {partialRestore.missingTaxHistory.map(({ revision, invoiceId }) => (
            <tr key={revision}><th scope="row">{revision}</th><td>{invoiceId}</td><td>Tax</td></tr>
          ))}
        </tbody>
      </table>
      <div className="guide-result-line">
        <strong>Verified through revision {partialRestore.verifiedAfterReplay}</strong>
        <span className="guide-verdict guide-verified">VERIFIED</span>
      </div>
      <details className="guide-details">
        <summary>What makes the check independent?</summary>
        <p>Kafka retained the transactions used for replay. The separately exported PostgreSQL audit records supplied the expected history for the verification that followed.</p>
      </details>
    </>
  );
}

function TourResult() {
  const { latestCandidate, selectedCandidate, verifiedAfterReplay, readApprovalHistory, businessWrites } = partialRestore;
  const activeRead = readApprovalHistory[readApprovalHistory.length - 1];

  return (
    <>
      <div className="guide-panel-top"><h2>Recovery summary</h2></div>
      <dl className="guide-summary">
        <div><dt>Rejected restore</dt><dd>Through revision {latestCandidate.cut} <span className="guide-mismatch">{latestCandidate.verdict}</span></dd></div>
        <div><dt>Safe starting point</dt><dd>Through revision {selectedCandidate.cut} <span className="guide-verified">{selectedCandidate.verdict}</span></dd></div>
        <div><dt>Repaired history</dt><dd>Through revision {verifiedAfterReplay} <span className="guide-verified">VERIFIED</span></dd></div>
        <div><dt>Approved read after rollback</dt><dd>Through revision {activeRead}</dd></div>
        <div><dt>Business writes</dt><dd>{businessWrites}</dd></div>
      </dl>
      <details className="guide-details">
        <summary>Read approvals and source records</summary>
        <p>The operator approved revisions through {readApprovalHistory[0]}, then {readApprovalHistory[1]}, and rolled the approved read back to {activeRead}. The verified history still extended through {verifiedAfterReplay}.</p>
        <ul className="guide-source-links">
          <li><a href={tourSources.assessment} target="_blank" rel="noreferrer">Restore assessment</a></li>
          <li><a href={tourSources.candidates} target="_blank" rel="noreferrer">Recorded candidate verdicts</a></li>
          <li><a href={tourSources.recovery} target="_blank" rel="noreferrer">Recorded replay and read targets</a></li>
        </ul>
      </details>
      <details className="guide-details">
        <summary>Separate recorded case · Missing evidence</summary>
        <p><strong>{missingEvidenceVerdict}.</strong> AEGIS had no usable source evidence in this case, so it could establish no recovery point.</p>
      </details>
    </>
  );
}

export function Explore() {
  const stepIndex = useSyncExternalStore(subscribeToHash, getStepIndex);
  const [compared, setCompared] = useState(false);
  const heading = useRef<HTMLHeadingElement>(null);
  const previousStep = useRef(stepIndex);

  useLayoutEffect(() => {
    if (stepIndex >= 0 || stepIndex !== previousStep.current) {
      window.scrollTo(0, 0);
      heading.current?.focus({ preventScroll: true });
    }
    previousStep.current = stepIndex;
  }, [stepIndex]);

  if (stepIndex < 0) {
    return <Welcome headingRef={heading} start={() => setCompared(false)} />;
  }

  const step = tourSteps[stepIndex];
  const previous = tourSteps[stepIndex - 1];
  const next = tourSteps[stepIndex + 1];
  const restart = () => {
    setCompared(false);
    if (stepIndex === 0) {
      window.scrollTo(0, 0);
      heading.current?.focus({ preventScroll: true });
    } else {
      location.hash = tourSteps[0].id;
    }
  };

  const panels = [
    <InvoicesExample />,
    <RestoreExample compared={compared} compare={() => setCompared(!compared)} />,
    <CandidateComparison />,
    <ReplayResult />,
    <TourResult />,
  ];

  return (
    <main className="guide-tour" id="guide-content">
      <nav className="guide-progress" aria-label="Tour steps">
        <p>Step {stepIndex + 1} of {tourSteps.length}</p>
        <ol>
          {tourSteps.map(({ id, label }, index) => (
            <li key={id}>
              <a href={`#${id}`} aria-current={index === stepIndex ? "step" : undefined}>
                {label}
              </a>
            </li>
          ))}
        </ol>
      </nav>
      <div className="guide-step">
        <div className="guide-step-copy">
          <p className="guide-origin">{stepIndex < 2 ? "Illustrative example" : "Recorded AEGIS run"}</p>
          <h1 ref={heading} tabIndex={-1}>{step.title}</h1>
          <p>{step.description}</p>
        </div>
        <section className="guide-panel" key={step.id} aria-label={`${step.label} details`}>
          {panels[stepIndex]}
        </section>
      </div>
      <div className="guide-controls">
        <a className="guide-text-link" href={previous ? `#${previous.id}` : "#welcome"}>
          <Arrow direction="left" /> Back
        </a>
        <button className="guide-text-link" type="button" onClick={restart}>Restart tour</button>
        <a className="explore-link guide-primary" href={next ? `#${next.id}` : "/lab?from=result"}>
          {next ? "Continue" : "Try AEGIS for yourself"} <Arrow />
        </a>
      </div>
    </main>
  );
}

export function LabEntry() {
  const fromResult = new URLSearchParams(location.search).get("from") === "result";

  return (
    <main className="guide-lab-entry" id="guide-content">
      <h1>Recovery lab</h1>
      <p>Dataset setup and live recovery are coming in the next milestones. You can walk through a recorded recovery in the guided tour.</p>
      <a className="explore-link guide-primary" href={fromResult ? "/explore#result" : "/explore"}>
        <Arrow direction="left" /> Back to guided exploration
      </a>
    </main>
  );
}
