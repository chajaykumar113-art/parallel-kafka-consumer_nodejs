/**
 * Turns benchmark results (JSON from preview.ts) into an HTML page of charts (inline SVG,
 * no external libraries), ready to view or screenshot.
 *
 *   npm run bench:charts -- <results.json> <charts.html>
 */
import { readFileSync, writeFileSync } from 'node:fs';

interface Sample {
  ms: number;
  processed: number;
}
interface SetupResult {
  name: string;
  totalMs: number;
  messagesPerSecond: number;
  orderViolations: number;
  duplicates: number;
  missing: number;
  samples: Sample[];
}
interface Results {
  setup: {
    partitions: number;
    keys: number;
    eventsPerKey: number;
    totalMessages: number;
    handlerMs: string | number;
    libraryConcurrency: number;
    node: string;
    platform: string;
  };
  results: SetupResult[];
}

const COLORS = ['#94a3b8', '#ea580c', '#2563eb']; // plain, Promise.all, ours
const fmt = (n: number): string => n.toLocaleString('en-US');

function lineChart(data: Results, width: number, height: number): string {
  const pad = { left: 64, right: 24, top: 16, bottom: 44 };
  const maxMs = Math.max(...data.results.map((r) => r.totalMs));
  const total = data.setup.totalMessages;
  const x = (ms: number): number => pad.left + (ms / maxMs) * (width - pad.left - pad.right);
  const y = (n: number): number =>
    height - pad.bottom - (n / total) * (height - pad.top - pad.bottom);

  const gridY = [0, 0.25, 0.5, 0.75, 1].map((f) => {
    const value = Math.round(total * f);
    return `<line x1="${String(pad.left)}" x2="${String(width - pad.right)}" y1="${String(y(value))}" y2="${String(y(value))}" class="grid"/>
      <text x="${String(pad.left - 8)}" y="${String(y(value) + 4)}" class="axis" text-anchor="end">${fmt(value)}</text>`;
  });
  const stepS = maxMs > 30_000 ? 10 : 2;
  const gridX: string[] = [];
  for (let s = 0; s * 1000 <= maxMs; s += stepS) {
    gridX.push(
      `<text x="${String(x(s * 1000))}" y="${String(height - pad.bottom + 18)}" class="axis" text-anchor="middle">${String(s)}s</text>`,
    );
  }
  const lines = data.results.map((r, i) => {
    const points = [{ ms: 0, processed: 0 }, ...r.samples]
      .map((s) => `${x(s.ms).toFixed(1)},${y(s.processed).toFixed(1)}`)
      .join(' ');
    return `<polyline points="${points}" fill="none" stroke="${COLORS[i] ?? '#000'}" stroke-width="3" stroke-linejoin="round"/>`;
  });

  return `<svg viewBox="0 0 ${String(width)} ${String(height)}" width="${String(width)}" height="${String(height)}">
    ${gridY.join('')}${gridX.join('')}${lines.join('')}
    <text x="${String((width + pad.left) / 2)}" y="${String(height - 6)}" class="axis" text-anchor="middle">time since start</text>
  </svg>`;
}

function barChart(
  data: Results,
  value: (r: SetupResult) => number,
  label: (n: number) => string,
  width: number,
): string {
  const rowH = 46;
  const labelW = 210;
  const max = Math.max(1, ...data.results.map(value));
  const rows = data.results.map((r, i) => {
    const v = value(r);
    const w = Math.max(3, (v / max) * (width - labelW - 140));
    const yTop = i * rowH;
    return `<text x="0" y="${String(yTop + 27)}" class="rowlabel">${r.name}</text>
      <rect x="${String(labelW)}" y="${String(yTop + 8)}" width="${w.toFixed(1)}" height="28" rx="6" fill="${COLORS[i] ?? '#000'}"/>
      <text x="${(labelW + w + 10).toFixed(1)}" y="${String(yTop + 27)}" class="value">${label(v)}</text>`;
  });
  const h = data.results.length * rowH;
  return `<svg viewBox="0 0 ${String(width)} ${String(h)}" width="${String(width)}" height="${String(h)}">${rows.join('')}</svg>`;
}

function legend(data: Results): string {
  return `<div class="legend">${data.results
    .map((r, i) => `<span><i style="background:${COLORS[i] ?? '#000'}"></i>${r.name}</span>`)
    .join('')}</div>`;
}

export function renderCharts(data: Results): string {
  const [plain, promiseAll, ours] = data.results;
  if (!plain || !promiseAll || !ours) {
    throw new Error('Expected three results: plain, Promise.all, library');
  }
  const speedup = (ours.messagesPerSecond / plain.messagesPerSecond).toFixed(1);
  const s = data.setup;
  const setupLine = `${fmt(s.totalMessages)} messages · ${String(s.keys)} orders × ${String(s.eventsPerKey)} events · ${String(s.partitions)} partitions · handler ${String(s.handlerMs)} ms · 3-broker TLS cluster · Node ${s.node}`;

  return `<!doctype html><html><head><meta charset="utf-8"><title>Benchmark preview</title>
<style>
  body { margin: 0; background: #f8fafc; font-family: Segoe UI, Arial, sans-serif; color: #0f172a; }
  .card { width: 1120px; margin: 24px auto; background: #fff; border: 1px solid #e2e8f0; border-radius: 16px; padding: 28px 32px; box-sizing: border-box; }
  h1 { font-size: 26px; margin: 0 0 4px; } h2 { font-size: 18px; margin: 0 0 14px; }
  .sub { color: #475569; font-size: 14px; margin-bottom: 20px; }
  .kpis { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; margin-bottom: 8px; }
  .kpi { border-radius: 12px; padding: 14px 16px; background: #eff6ff; border: 1px solid #bfdbfe; }
  .kpi b { display: block; font-size: 30px; color: #1d4ed8; } .kpi span { font-size: 13px; color: #334155; }
  .kpi.bad { background: #fff7ed; border-color: #fed7aa; } .kpi.bad b { color: #c2410c; }
  .legend { display: flex; gap: 22px; font-size: 14px; margin: 6px 0 10px; }
  .legend i { display: inline-block; width: 14px; height: 14px; border-radius: 4px; margin-right: 7px; vertical-align: -2px; }
  .grid { stroke: #e2e8f0; } .axis { font-size: 12px; fill: #64748b; }
  .rowlabel { font-size: 15px; fill: #0f172a; } .value { font-size: 15px; font-weight: 700; fill: #0f172a; }
  .note { font-size: 12px; color: #64748b; margin-top: 12px; }
</style></head><body>

<div class="card" id="summary">
  <h1>Key-ordered parallel Kafka consumer for Node.js</h1>
  <div class="sub">${setupLine}</div>
  <div class="kpis">
    <div class="kpi"><b>${speedup}×</b><span>faster than KafkaJS eachMessage (${fmt(ours.messagesPerSecond)} vs ${fmt(plain.messagesPerSecond)} msg/s)</span></div>
    <div class="kpi"><b>${fmt(ours.orderViolations)}</b><span>per-key order violations, ${fmt(ours.duplicates)} duplicates, ${fmt(ours.missing)} missing</span></div>
    <div class="kpi bad"><b>${fmt(promiseAll.orderViolations)}</b><span>order violations with eachBatch + Promise.all (${Math.round((promiseAll.orderViolations / s.totalMessages) * 100).toString()}% of messages)</span></div>
  </div>
</div>

<div class="card" id="throughput">
  <h2>Messages processed over time</h2>
  ${legend(data)}
  ${lineChart(data, 1050, 360)}
</div>

<div class="card" id="speed">
  <h2>Throughput (messages per second, higher is better)</h2>
  ${barChart(
    data,
    (r) => r.messagesPerSecond,
    (n) => `${fmt(n)} msg/s`,
    1050,
  )}
</div>

<div class="card" id="order">
  <h2>Per-key order violations (lower is better)</h2>
  ${barChart(
    data,
    (r) => r.orderViolations,
    (n) => fmt(n),
    1050,
  )}
  <div class="note">An order violation is an event that ran before an earlier event of the same order, e.g. SHIPPED before PAID.</div>
</div>

</body></html>`;
}

const [input, output] = process.argv.slice(2);
if (input && output) {
  const data = JSON.parse(readFileSync(input, 'utf8')) as Results;
  writeFileSync(output, renderCharts(data));
  console.log(`charts written to ${output}`);
}
