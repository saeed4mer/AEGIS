import { useId } from "react";
import { ShieldPaths } from "./Shield";
import { amount, invoices, restoredTotal, sourceTotal } from "./story-data";

const receivePath = "M101 127H162Q178 127 178 111V93Q178 77 194 77H270Q286 77 286 93V111Q286 127 302 127H338";
const restorePath = "M343 127H519";
const evidencePath = "M101 155H120Q138 155 138 173V353Q138 371 156 371H606";
const returnPath = "M607 371V162Q607 127 572 127H415";

function blend(progress: number, start: number, end: number) {
  const fraction = Math.max(0, Math.min(1, (progress - start) / (end - start)));
  return fraction * fraction * (3 - 2 * fraction);
}

function Receipt({ x, y }: { x: number; y: number }) {
  return (
    <g transform={`translate(${x} ${y})`}>
      <path className="node" d="M-26-27h44l8 8v46h-52z" />
      <path className="node-mark" d="M-9-13H5l7 7v20h-21zM5-13v7h7M-3 1h9m-9 6h9" />
    </g>
  );
}

function Warehouse({ x, y }: { x: number; y: number }) {
  return (
    <g transform={`translate(${x} ${y})`}>
      <path className="node" d="M-27-26h46l8 8v44h-54z" />
      <path className="node-mark" d="m-15-8 15-8 15 8-15 8zm0 8 15 8 15-8m-30 8 15 8 15-8" />
    </g>
  );
}

export function Diagram({ progress }: { progress: number }) {
  const revealId = useId();
  const lensId = useId();
  const flow = blend(progress, 0.85, 2);
  const incident = blend(progress, 2.55, 3);
  const comparison = blend(progress, 3.05, 3.58);
  const inspect = blend(progress, 3.35, 4);
  const verified = blend(progress, 4.45, 5);
  const repaired = verified > 0.65;
  const failed = incident * (1 - verified);
  const lens = comparison * (1 - verified);
  const lensX = 360 + 156 * inspect;
  const lensY = 224 + 52 * inspect;
  const lensRadius = 56;
  const packets = 1 - failed;
  const status = repaired ? "Matches source"
    : inspect > 0.65 ? "Amounts differ"
    : incident > 0.5 ? "Restore interrupted"
    : "Transaction path";
  const frameClass = repaired ? "diagram-frame--verified" : failed > 0.5 ? "diagram-frame--incident" : "";

  return (
    <div className={`diagram-frame ${frameClass}`} aria-hidden="true">
      <div className="diagram-bar">
        <span><i className="status-light" /> Invoice flow</span>
        <span>{status}</span>
      </div>
      <svg className="diagram" viewBox="0 0 640 410" fill="none">
        <defs>
          <clipPath id={revealId}>
            <rect x="334" y="207" width={208 * inspect + 16} height="102" />
            <circle cx={lensX} cy={lensY} r={lensRadius} />
          </clipPath>
          <radialGradient id={lensId}>
            <stop stopColor="#8ebce9" stopOpacity="0.16" />
            <stop offset="1" stopColor="#8ebce9" stopOpacity="0.04" />
          </radialGradient>
        </defs>

        <g className="network-detail" opacity={0.28 + flow * 0.72}>
          <path d="M36 65H124V43H220M99 110H121V98H150M193 61V33H349V58H389V83H539V96H601M204 97H256M302 153H363V174H515V155H591M354 85H409V107H479V95H539M601 155H626V224M35 185H87V227H49V313H81V377H29M594 234H615V284H637M29 395H112M222 395H378M450 395H566" />
          <path className="network-dashes" d="M211 53H310M407 61H515M429 192H589M96 222V304M99 336H124M565 176H609" />
          <circle cx="124" cy="43" r="3" />
          <circle cx="389" cy="58" r="3" />
          <circle cx="515" cy="174" r="3" />
          <circle cx="220" cy="33" r="3" />
          <circle cx="601" cy="96" r="3" />
          <circle cx="49" cy="313" r="3" />
        </g>

        <path className="route route--evidence" d={evidencePath} opacity={0.4 + 0.6 * flow} />
        <text className="svg-label svg-label--evidence svg-caption" x="159" y="395">Source evidence · kept separately</text>

        <g className="routes">
          <path className="route route--solid" d={receivePath} />
          <path className="route route--solid" d={restorePath} opacity={1 - failed} />
          <path className="route route--damage" d="M343 127h24l8-8 7 16 10-8h11m31 0h85" opacity={failed} />
          <path className="route route--damage-glow" d="M344 127h22l9-8 7 16 10-8h11m31 0h85" opacity={failed * (1 - blend(progress, 3, 3.14))} />
          <path className="route route--repair" d={returnPath} opacity={verified} />
          <path className="route route--repair" d="M396 127H536" opacity={verified} />
        </g>

        <g className="packets" opacity={flow * packets * (1 - verified)}>
          <circle cx={108 + 57 * blend(progress, 1.5, 2.55)} cy="127" r="5" />
          <circle cx={345 + 143 * blend(progress, 1.7, 2.7)} cy="127" r="5" />
          <circle cx={210 + 75 * blend(progress, 1.6, 2.4)} cy="77" r="4" />
        </g>
        <circle className="evidence-packet" cx={192 + 374 * blend(progress, 1.8, 4.7)} cy="371" r="4" opacity={flow} />

        <Receipt x={75} y={128} />
        <Warehouse x={546} y={128} />
        <text className="svg-label svg-caption" x="75" y="179" textAnchor="middle">Source</text>
        <text className="svg-label svg-caption" x="546" y="179" textAnchor="middle">Warehouse</text>
        <g transform="translate(379 126)" opacity={verified}>
          <circle className="recovery-halo" r="37" />
          <circle className="recovery-node" r="30" />
          <g className="recovery-shield" transform="translate(-18 -19) scale(.55)">
            <ShieldPaths />
          </g>
        </g>

        <g opacity={comparison} transform={`translate(0 ${14 * (1 - comparison)})`}>
          <rect className="comparison-panel" x="156" y="196" width="426" height="154" rx="9" />
          <path className="comparison-rule" d="M156 230H582M156 273H582M156 313H582" />
          <text className="svg-label svg-table-heading" x="175" y="219">Invoice</text>
          <text className="svg-label svg-table-heading" x="388" y="219" textAnchor="end">Source</text>
          <text className="svg-label svg-table-heading" x="562" y="219" textAnchor="end">{repaired ? "Repaired" : "Restored"} · AED</text>

          <circle className="lens-glass" fill={`url(#${lensId})`} cx={lensX} cy={lensY} r={lensRadius} opacity={lens} />
          <g opacity={repaired ? 0 : lens}>
            <circle className="lens-rim" cx={lensX} cy={lensY} r={lensRadius} />
            <path className="lens-handle" d={`M${lensX + 39} ${lensY + 39}l16 16`} />
          </g>

          {invoices.map((invoice, index) => {
            const y = 258 + 41 * index;
            return (
              <g key={invoice.id}>
                <text className="svg-value" x="175" y={y}>{invoice.id}</text>
                <text className="svg-value" x="388" y={y} textAnchor="end">{amount(invoice.source)}</text>
                <g
                  className={repaired ? "value-verified" : "value-mismatch"}
                  clipPath={!repaired && inspect < 0.77 ? `url(#${revealId})` : undefined}
                  opacity={repaired ? 1 : Math.min(1, inspect * 2.5)}
                >
                  <text x="470" y={y}>{repaired ? "✓" : "≠"}</text>
                  <text className="svg-value" x="562" y={y} textAnchor="end">
                    {amount(repaired ? invoice.source : invoice.restored)}
                  </text>
                </g>
              </g>
            );
          })}

          <text className="svg-label svg-table-footer" x="175" y="338">Total · AED</text>
          <text className="svg-value" x="388" y="338" textAnchor="end">{amount(sourceTotal)}</text>
          <text className="svg-value" x="562" y="338" textAnchor="end">{amount(repaired ? sourceTotal : restoredTotal)}</text>
        </g>
      </svg>
      <div className="diagram-key">
        <span><i /> Transaction records</span>
        <span><i /> Independent source evidence</span>
      </div>
    </div>
  );
}
