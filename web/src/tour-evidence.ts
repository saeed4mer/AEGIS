const sourceRoot = "https://github.com/saeed4mer/AEGIS/blob/e9f8a31229cd75394f6623c60e04cd7e154bb2db";

export const tourSources = {
  assessment: `${sourceRoot}/docs/M5_COMPLETION.md#native-integration-results`,
  candidates: `${sourceRoot}/benchmarks/results/native-cases.json`,
  recovery: `${sourceRoot}/benchmarks/results/native-recovery-monitored.json`,
};

// The scenario "partial" under independent-evidence policy C in native-cases.json.
// M5_COMPLETION.md identifies invoices 303 and 202 and their missing tax history.
// native-recovery-monitored.json records the verified frontier and active reads.
export const partialRestore = {
  latestCandidate: { cut: 4, verdict: "INVALID" },
  selectedCandidate: { cut: 2, verdict: "VERIFIED" },
  missingTaxHistory: [
    { revision: 3, invoiceId: 303 },
    { revision: 4, invoiceId: 202 },
  ],
  verifiedAfterReplay: 4,
  readApprovalHistory: [2, 4, 2],
  businessWrites: "Held",
} as const;

// The separate "missing-evidence" scenario under policy C in native-cases.json.
export const missingEvidenceVerdict = "UNVERIFIABLE";
