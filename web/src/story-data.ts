export const invoices = [
  { id: "A", source: 630, restored: 420 },
  { id: "B", source: 420, restored: 630 },
] as const;

export const sourceTotal = invoices.reduce((total, row) => total + row.source, 0);
export const restoredTotal = invoices.reduce((total, row) => total + row.restored, 0);

const amountFormat = new Intl.NumberFormat("en-AE");

export function amount(value: number) {
  return amountFormat.format(value);
}

export const chapters = [
  { id: "opening", label: "Opening" },
  {
    id: "what-is-aegis",
    label: "What is AEGIS?",
    heading: "Can you trust a restore?",
    copy: "A restore can balance to the last dirham while individual invoices are wrong. AEGIS checks the recovered records against independently kept source evidence.",
  },
  {
    id: "data-in-motion",
    label: "Data in motion",
    heading: "Follow an invoice.",
    copy: "Transactions move from the source into the warehouse. A separate set of receipts preserves what the source actually recorded.",
  },
  {
    id: "incident",
    label: "Incident",
    heading: "The pipeline breaks.",
    copy: "After a failure, the warehouse is restored. Both invoices are present, and the total still matches the source.",
  },
  {
    id: "hidden-corruption",
    label: "Hidden corruption",
    heading: "The total is right. The invoices are wrong.",
    copy: "The invoice amounts traded places. Comparing each invoice with its source receipt reveals the swap.",
  },
  {
    id: "recovery",
    label: "Recovery",
    heading: "Restore what you can prove.",
    copy: "AEGIS finds a recovery point it can verify. Retained transaction history lets it rebuild the affected records in this example. A fresh check confirms that each invoice matches its receipt.",
  },
  {
    id: "explore-aegis",
    label: "Explore",
    heading: "Explore AEGIS.",
    copy: "Follow a recorded recovery from the first failed check to the verified result.",
  },
];
