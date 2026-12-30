export const fields = [
  ["invoice_id", "Invoice ID", "Invoice ID"],
  ["line_number", "Line number", "Line"],
  ["net_fils", "Line net (fils)", "Net (fils)"],
  ["tax_fils", "Invoice tax (fils)", "Tax (fils)"],
  ["gross_fils", "Invoice gross (fils)", "Gross (fils)"],
  ["currency", "Currency", "Currency"],
] as const;

export type Field = typeof fields[number][0];
export type Mapping = Record<Field, number | null>;
export type Issue = { row: number | null; field: Field | null; message: string; kind: string };

export interface Report {
  headers: string[];
  mapping: Mapping;
  preview: (Record<Field, string> & { row: number })[];
  stats: {
    rows: number;
    invoices: number | null;
    duplicates: number | null;
    missing: number;
    invalid: number | null;
    financial: number | null;
    issueCount: number;
  };
  issues: Issue[];
  ready: boolean;
}

export type Config = {
  maxBytes: number; maxRows: number; maxInvoices: number; postgresAvailable: boolean; recoveryAvailable: boolean;
};

export type Job =
  | { runId: string; state: "working"; phase: "starting" | "writing" | "exporting" | "checking"; invoices: number; committed: number }
  | { runId: string; state: "ready"; sourceId: string; checkpoint: number; invoices: number; lines: number; workspace: string }
  | { runId: string; state: "failed"; message: string };

export class IntakeError extends Error {
  constructor(message: string, readonly report?: Report) {
    super(message);
  }
}

export async function intake<T>(path: string, data?: object, signal?: AbortSignal): Promise<T> {
  const response = await fetch(`/api/intake/${path}`, data
    ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data), signal }
    : { signal });
  if (!response.headers.get("Content-Type")?.includes("application/json")) {
    throw new IntakeError("Connect to the local intake service and try again.");
  }
  const result = await response.json();
  if (!response.ok) throw new IntakeError(result.error ?? "The intake request failed.", result.report);
  return result as T;
}
