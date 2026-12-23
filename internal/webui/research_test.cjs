const test = require("node:test"),
  assert = require("node:assert/strict");
const R = require("./static/research-charts.js"),
  C = require("./static/research-compare.js"),
  F = require("./static/research-files.js"),
  I = require("./static/result-images.js");
const close = (a, b, tol = 1e-8) =>
  assert.ok(Math.abs(a - b) <= tol, `${a} != ${b}`);
const analysis = (id, values) => ({
  version: 1,
  result: { id, name: id },
  metrics: {},
  research: {
    summary: Object.fromEntries(
      Object.entries(values).map(([key, average]) => [key, { average }]),
    ),
    messages: [],
    degreeDistribution: [],
    degreeFit: { df: 5, location: 6, scale: 2 },
  },
  observations: [],
  timeline: [],
  latencyCDF: [],
  latencyHistogram: [],
});
const entry = (series, label, values, params = {}) => ({
  series,
  case: label,
  params,
  analysis: analysis(series + label, values),
});

test("the p filter applies to comparison axes, default baseline and distribution overlays", () => {
  const excluded = entry("A", "p10", { frt: 10 });
  const included = entry("B", "p20", { frt: 2 });
  excluded.analysis.research.hopCDF = [{ x: 2, y: 1 }];
  included.analysis.research.hopCDF = [{ x: 1, y: 1 }];
  const charts = C.buildCharts([excluded, included], { p: 20 });
  const repeat = charts.find(chart => chart.id === "repeat-frt");
  assert.deepEqual(repeat.xTicks, ["p20"]);
  assert.deepEqual(repeat.series.map(s => s.name), ["B"]);
  assert.equal(charts.find(chart => chart.id === "compare-difference").series[0].points[0].y, 0);
  for (const chart of charts.filter(chart => chart.id.startsWith("overlay-"))) {
    assert.deepEqual(chart.series.map(s => s.name), ["B / p20"]);
    assert.doesNotMatch(chart.source, /Ap10/);
  }
  assert.throws(() => C.buildCharts([excluded, included], { p: 0 }), /p=0/);
});

test("comparison CSV exports contributing runs including measured zero for a selected peer group", () => {
  const samples = [1, 0, null].map((average, i) => {
    const full = analysis("case-" + i, { reachability: 0.9 });
    full.groupSeries = [{ group: "far" }];
    full.research.receiverGroups = [{ group: "far", summary: { reachability: { average } } }];
    return { series: "Trial", case: "line", analysis: R.selectPeerGroup(full, "far") };
  });
  const charts = C.buildCharts(samples, { metric: "reachability" });
  for (const id of ["repeat-reachability", "custom-scatter"]) {
    const chart = charts.find(c => c.id === id);
    const [header, row] = F.csvRows(F.chartCSV({ ...chart, peerGroup: "far" }));
    assert.equal(row[header.indexOf("peer_group")], "Group: far");
    assert.equal(row[header.indexOf("y")], "0.5");
    assert.equal(row[header.indexOf("n")], "2", id);
  }
});

test("empty repeated-run distributions do not halve observed probabilities or fitted densities", () => {
  const measured = entry("S", "4-8-12", {});
  const missing = entry("S", "4-8-12", {});
  const keys = ["degreeDistribution", "hopPDF", "hopCDF", "eagerCDF", "lazyCDF"];
  for (const key of keys) {
    measured.analysis.research[key] = [{ x: 1, y: 1 }];
    missing.analysis.research[key] = [];
  }
  measured.analysis.research.degreeFit.density = [{ x: 1, y: 0.8 }];
  missing.analysis.research.degreeFit = { status: "insufficient distinct degrees", density: [] };
  const charts = C.buildCharts([measured, missing]);
  for (const key of keys) {
    assert.equal(charts.find(c => c.id === `overlay-${key}-raw`).series[0].points[0].y, 1, key);
  }
  const fit = charts.find(c => c.id === "degree-observed-fit-prediction-0");
  assert.equal(fit.series[0].points[0].y, 1);
  assert.equal(fit.series[0].points[0].n, 1);
  assert.equal(fit.series[1].points[0].n, 1);
  assert.equal(fit.series[1].points[0].y, 0.8);
});

test("zero eligible receipts contribute to a repeated-run CDF, absent population does not", () => {
  const reached = entry("S", "case", { reachability: 1 });
  reached.analysis.research.eligiblePopulation = 4;
  const missed = entry("S", "case", { reachability: 0 });
  missed.analysis.research.eligiblePopulation = 4;
  missed.analysis.metrics.duplicates = 0;
  const unavailable = entry("S", "case", {});
  unavailable.analysis.research.eligiblePopulation = 0;
  for (const key of ["propagationCDF", "duplicateCDF"]) {
    reached.analysis.research[key] = [{ x: 1, y: 1 }];
    missed.analysis.research[key] = [];
    unavailable.analysis.research[key] = [];
  }
  const charts = C.buildCharts([reached, missed, unavailable]);
  for (const key of ["propagationCDF", "duplicateCDF"]) {
    const points = charts.find(c => c.id === `overlay-${key}-raw`).series[0].points;
    assert.equal(points.at(-1).y, 0.5, key);
    assert.equal(points.at(-1).n, 2, key);
    assert.equal(charts.find(c => c.id === `overlay-${key}-peak`).series[0].points.at(-1).n, 2, key);
  }
});

test("zero first receivers contribute zero counts while missing time or hop evidence stays unavailable", () => {
  const a = analysis("partition", { reachability: 0 });
  a.research.eligiblePopulation = 2;
  for (const [nodes, expected] of [[[], [{ x: 0, y: 0 }]], [[{ id: "seen" }], []]]) {
    a.research.messages = [{ nodes }];
    const charts = R.buildCharts(a, I);
    for (const id of ["time", "hop", "time-increments", "hop-increments"]) {
      const chart = charts.find(c => c.id === "mean-receivers-" + id);
      assert.deepEqual(chart.series[0].points, expected, id);
    }
    assert.deepEqual(charts.find(c => c.id === "research-hopPDF").series[0].points, []);
  }
});

test("publisher returns leave a measured zero on single and repeated duplicate curves", () => {
  const echo = entry("S", "case", { drc: 0 });
  const normal = entry("S", "case", { drc: 2 });
  const untimed = entry("S", "case", { drc: 1 });
  for (const item of [echo, normal, untimed]) {
    item.analysis.metrics.duplicates = 2;
    item.analysis.research.eligiblePopulation = 2;
  }
  normal.analysis.research.duplicateCDF = [{ x: 1, y: 1 }];
  const curve = a => R.buildCharts(a, I).find(c => c.id === "research-duplicateCDF").series[0].points;
  assert.deepEqual(curve(echo.analysis), [{ x: 0, y: 0 }]);
  assert.deepEqual(curve(untimed.analysis), []);
  const charts = C.buildCharts([echo, normal, untimed]);
  const repeated = charts.find(c => c.id === "overlay-duplicateCDF-raw").series[0].points;
  assert.equal(repeated.at(-1).n, 2);
  assert.equal(repeated.at(-1).y, 0.5);
});

test("fitted densities interpolate within each run's sampled degree range", () => {
  const inputs = [entry("S", "4-8-12", {}), entry("S", "4-8-12", {})];
  inputs[0].analysis.research.degreeFit.density = [{ x: 0, y: 0.2 }, { x: 2, y: 0.6 }];
  inputs[1].analysis.research.degreeFit.density = [{ x: 1, y: 0.3 }, { x: 3, y: 0.1 }];
  const chart = C.buildCharts(inputs).find(c => c.id === "degree-observed-fit-prediction-0");
  const points = chart.series[1].points;
  assert.deepEqual(points.map(p => p.x), [0, 1, 2, 3]);
  assert.deepEqual(points.map(p => p.n), [1, 2, 2, 1]);
  [0.2, 0.35, 0.4, 0.1].forEach((expected, i) => close(points[i].y, expected));
});

test("rejected-only bandwidth does not count as measured zero in repeated comparisons", () => {
  const inputs = [entry("S", "case", {}), entry("S", "case", {}), entry("S", "case", {})];
  inputs[0].analysis.metrics.bandwidth = { samples: 1, sentBytes: 60, receivedBytes: 90 };
  inputs[1].analysis.metrics.bandwidth = { samples: 1, sentBytes: 0, receivedBytes: 0 };
  inputs[2].analysis.metrics.bandwidth = { samples: 0, rejectedSamples: 1, sentBytes: 0, receivedBytes: 0 };
  const [group] = C.aggregate(inputs);
  for (const [key, mean] of [["bandwidth_sent", 30], ["bandwidth_received", 45]]) {
    const stat = C.metric(group, key);
    assert.equal(stat.n, 2);
    assert.equal(stat.mean, mean);
  }
});
test("repeat statistics keep zero reachability, exact decimal cases, and unknown single-run SD", () => {
  const groups = C.aggregate([
    entry("a", "i1-f0.1-p100", { frt: 1, reachability: 0 }),
    entry("a", "i1-f0.1-p100", { frt: 3 }),
    entry("a", "i1-f0.9-p100", { frt: 8 }),
  ]);
  assert.equal(groups.length, 2);
  const stat = C.metric(groups[0], "frt");
  close(stat.mean, 2);
  close(stat.sd, Math.sqrt(2));
  assert.equal(C.metric(groups[1], "frt").sd, null);
  assert.equal(C.metric(groups[0], "reachability").mean, 0);
  assert.deepEqual(C.parameters("i2-f0.25-p90"), { i: 2, f: 0.25, p: 90 });
  assert.deepEqual(C.parameters("arbitrary name"), {});
  assert.throws(
    () =>
      C.aggregate([
        entry("a", "x", {}, { i: 1 }),
        entry("a", "x", {}, { i: 2 }),
      ]),
    /inconsistent/,
  );
});
test("comparison derivatives and zero denominators do not fabricate certainty", () => {
  const target = { mean: 6, sd: 2 },
    base = { mean: 2, sd: 1 };
  let result = C.comparison(target, base, "difference");
  close(result.y, 4);
  close(result.error, Math.sqrt(5));
  result = C.comparison(target, base, "ratio");
  close(result.y, 0.75);
  close(result.error, Math.hypot((2 / 64) * 2, 6 / 64));
  result = C.comparison(target, base, "division");
  close(result.y, 3);
  close(result.error, Math.hypot(1, 1.5));
  assert.equal(
    C.comparison({ mean: 0, sd: 0 }, { mean: 0, sd: 0 }, "ratio").y,
    null,
  );
  assert.equal(
    C.comparison(target, { mean: 2, sd: null }, "difference").error,
    null,
  );
  assert.deepEqual(C.comparison(base, base, "difference", true), {
    y: 0,
    error: 0,
  });
});
test("Pareto dominance includes reach as a third objective; constant scores are neutral", () => {
  const a = { frt: 1, drc: 1, reach: 0.2 },
    b = { frt: 2, drc: 2, reach: 1 },
    c = { frt: 3, drc: 3, reach: 0.1 };
  assert.deepEqual(C.pareto([a, b, c]), [a]);
  assert.deepEqual(C.pareto([a, b, c], true), [a, b]);
  assert.equal(C.scores([a])[0].score, 0.5);
  assert.throws(() => C.scores([a], [0, 0, 0]), /positive/);
});
test("full rank regressions recover coefficients and dependent designs remain unavailable", () => {
  const x = Array.from({ length: 16 }, (_, i) => [1, i, i * i]),
    ys = x.map(([one, v, sq]) => 2 - 3 * v + 0.5 * sq),
    fit = C.regress(x, ys);
  assert.equal(fit.ok, true);
  [2, -3, 0.5].forEach((v, i) => close(fit.coefficients[i], v));
  close(fit.r2, 1);
  assert.equal(
    C.regress(
      [
        [1, 2],
        [1, 2],
        [1, 2],
      ],
      [1, 2, 3],
    ).ok,
    false,
  );
  assert.equal(C.regress([[1, 2]], [3]).status, "insufficient observations");
  for (const model of C.duplicateModels) {
    const rows = Array.from({ length: 30 }, (_, i) =>
        model.row({ i: 1 + (i % 7), f: 0.1 + (i % 5) / 5, p: (i % 6) * 15 }),
      ),
      coefficients = model.names.map((_, i) => i + 1),
      y = rows.map((r) => r.reduce((s, v, i) => s + v * coefficients[i], 0)),
      fit = C.regress(rows, y);
    assert.equal(fit.ok, true);
    coefficients.forEach((v, i) => close(fit.coefficients[i], v, 1e-6));
  }
  close(C.studentPDF(0, 1, 0, 1), 1 / Math.PI);
  assert.equal(C.studentPDF(0, -1, 0, 1), null);
});
test("lazy metrics use matched deltas and preserve noisy negative estimates", () => {
  const on = C.aggregate([
      entry("on", "a", {
        node_count: 100,
        lazy_count: 20,
        reachability: 0.6,
        logical_recv_iwant: 40,
      }),
    ])[0],
    off = C.aggregate([entry("off", "a", { reachability: 0.7 })])[0];
  on.runs[0].research.messageCount = 2;
  const result = C.lazyMetrics(on, off);
  close(result.delta_reachability, -0.1);
  close(result.net_coverage, -10);
  close(result.overlap, 30);
  close(result.net_efficiency, -0.5);
  close(result.per_iwant, 1);
});
test("zero-time and missing hops are handled without division by zero or fake hop 0", () => {
  assert.deepEqual(R.cumulative([0, 0, null, 1]), [
    { x: 0, y: 2 / 3 },
    { x: 1, y: 1 },
  ]);
  assert.deepEqual(R.pdf([null, 1, 1, 2]), [
    { x: 1, y: 2 / 3 },
    { x: 2, y: 1 / 3 },
  ]);
  const average = R.averageCurves([[{ x: 0, y: 1 }], []]);
  assert.deepEqual(average, [{ x: 0, y: 0.5 }]);
});
test("v2 imports retain decimal labels, imported errors, degree ratios, tree hops and quoted CSV", () => {
  let data = F.parseImport(
    '{"x_case":["0.1","0.9"],"y":[1,2],"yerr":[0.2,0.3]}',
    "input.json",
    "frt",
  );
  assert.equal(data.entries.length, 2);
  close(C.metric(C.aggregate(data.entries)[0], "frt").sd, 0.2);
  data = F.parseImport(
    '{"m1":{"degree":{"Total":8,"Count":2}},"m2":{"degree":{"Total":6,"Count":3}}}',
    "metrics.jsonl",
  );
  close(data.entries[0].analysis.research.summary.average_degree.average, 3);
  data = F.parseImport(
    '{"m":{"id":"root","time":3,"children":[{"id":"a","time":4,"children":[]}]}}',
    "propagation.jsonl",
  );
  assert.equal(data.entries[0].analysis.research.messages[0].nodes[0].hop, 1);
  assert.equal(
    data.entries[0].analysis.research.messages[0].nodes[0].seconds,
    1,
  );
  data = F.parseImport(
    'series,time,cdf\n"case, one",0,0\n"case, one",1,1\n',
    "curves.csv",
  );
  assert.equal(data.curves[0].name, "case, one");
  assert.equal(data.curves[0].points[1].y, 1);
  assert.throws(() => F.parseImport("x,y\n1,wrong", "x.csv"), /Non-numeric/);
  assert.throws(() => F.parseImport("not JSON", "x.json"), /Invalid JSON/);
});

test("v2 imports reject booleans and arrays as numeric measurements", () => {
  for (const value of [true, false, [3], {value: 3}]) {
    assert.throws(() => F.parseImport(JSON.stringify({x: [1], y: [value]}), "invalid.json"), /finite numbers/);
  }
  const parsed = F.parseImport('{"x":["1"],"y":["2.5"]}', "numeric.json");
  assert.equal(parsed.curves[0].points[0].y, 2.5);
  assert.throws(() => F.parseImport('{"m":{"id":"p","time":false,"children":[]}}', "tree.json"), /finite time/);
});

test("v2 x/y JSONL imports every record with distinct source identities", () => {
  const text = [
    {x_case: ["0.1"], y: [2], yerr: [0.2]},
    {x_case: ["0.1"], y: [4], yerr: [0.4]},
  ].map(JSON.stringify).join("\n");
  const parsed = F.parseImport(text, "repeats.jsonl", "frt");
  assert.equal(parsed.entries.length, 2);
  assert.equal(parsed.curves.length, 2);
  assert.notEqual(parsed.curves[0].name, parsed.curves[1].name);
  assert.notEqual(parsed.entries[0].analysis.result.id, parsed.entries[1].analysis.result.id);
  const stat = C.metric(C.aggregate(parsed.entries)[0], "frt");
  assert.equal(stat.n, 2);
  close(stat.mean, 3);
  close(stat.sd, Math.sqrt(2));
});

test("v2 imports reject mixed JSONL layouts instead of discarding records", () => {
  const records = [{x: [1], y: [2]}, {m: {frt: {average: 9}}}].map(JSON.stringify);
  for (const text of [records.join("\n"), records.reverse().join("\n")]) {
    assert.throws(() => F.parseImport(text, "mixed.jsonl"), /mix.*x\/y/i);
  }
});

test("score weights remain proportional at extreme finite scales", () => {
  const rows = [
    {frt: 2, drc: 2, reach: 0.5},
    {frt: 1, drc: 1, reach: 1},
    {frt: 3, drc: 3, reach: 0},
  ];
  const reference = C.scores(rows, [1, 1, 1]);
  for (const scale of [1e308, Number.MIN_VALUE]) {
    const result = C.scores(rows, [scale, scale, scale]);
    for (let i = 0; i < result.length; i++) close(result[i].score, reference[i].score);
  }
});
test("all chart families render finite escaped SVGs with unique download names", () => {
  const a = analysis("test<script>", {
      frt: 1,
      reachability: 0.8,
      drc_per_node_count: 2,
    }),
    charts = I.buildCharts(a);
  assert.ok(charts.some((c) => c.id === "graph-modularity-gossipsub"));
  assert.ok(charts.some((c) => c.id === "bandwidth-protocol-send-rate"));
  assert.equal(new Set(charts.map((c) => c.id)).size, charts.length);
  const entries = Array.from({ length: 15 }, (_, i) =>
    entry(
      i % 2 ? "on" : "off",
      `i${i + 1}-f${(i % 3) + 1}-p${(i % 4) * 25}`,
      {
        frt: i + 1,
        drc_per_node_count: 15 - i,
        reachability: 0.8,
        node_count: 50,
        lazy_count: 5,
      },
      { dLow: (i % 3) + 2, d: (i % 5) + 5, dHigh: (i % 7) + 10 },
    ),
  );
  const comparison = C.buildCharts(entries, {
      predictions: [{ dLow: 4, d: 8, dHigh: 12 }],
    }),
    all = [...charts, ...comparison, ...C.referenceCharts()];
  assert.ok(comparison.some((c) => c.id === "dup-model-interaction-01"));
  assert.ok(comparison.some((c) => c.id === "degree-multivariate-inverse_df"));
  assert.equal(new Set(comparison.map((c) => c.id)).size, comparison.length);
  for (const chart of all) {
    const svg = I.chartSVG(chart);
    assert.doesNotMatch(svg, /NaN|Infinity|<script>/);
    assert.match(svg, /<svg/);
  }
  const log = I.chartSVG({
    title: "log",
    xLabel: "s",
    yLabel: "ratio",
    logX: true,
    series: [
      {
        name: "x",
        points: [
          { x: 0, y: 0 },
          { x: 0.01, y: 0.5, error: 0.1 },
          { x: 1, y: 1 },
        ],
      },
    ],
  });
  assert.doesNotMatch(log, /NaN|Infinity/);
});
test("CSV score gaps survive export, import and curve rendering",()=>{
  const points=[{x:0,y:0},{x:5,y:-3,breakBefore:true},{x:10,y:2}];
  const csv=F.chartCSV({title:'Scores',series:[{name:'workers',points}]});
  const imported=F.parseImport(csv,'scores.csv');
  assert.deepEqual(imported.curves[0].points,points);
  for(const chart of F.curveCharts(imported.curves)) {
    assert.equal(chart.series[0].points[1].breakBefore,true);
    const path=I.chartSVG(chart).match(/<path d="([^"]+)"[^>]+stroke-width="2"/)[1];
    assert.equal((path.match(/M/g)||[]).length,2);
  }
  for(const invalid of ['yes','1',''])
    assert.throws(()=>F.parseImport(`x,y,break_before\n0,1,${invalid}\n`,'bad.csv'),/Invalid break_before/);
  assert.deepEqual(F.parseImport('x,y\n0,1\n','legacy.csv').curves[0].points,[{x:0,y:1}]);
});

test("chart CSV keeps user labels literal while preserving signed measurements", () => {
  for (const text of ['=1+1', '+SUM(1,2)', '-1+2', '@SUM(1,2)', ' \t=1+1', '\r\n=1+1']) {
    const chart = {title: text, series: [{name: text, points: [{x: -2, y: -3.5, error: .5, label: text}]}]};
    const original = JSON.stringify(chart), rows = F.csvRows(F.chartCSV(chart));
    assert.equal(rows[1][0], "'" + text);
    assert.equal(rows[1][1], "'" + text);
    assert.equal(rows[1][7], "'" + text);
    assert.deepEqual(rows[1].slice(2, 5), ['-2', '-3.5', '0.5']);
    assert.equal(JSON.stringify(chart), original, 'CSV escaping must not modify the displayed chart');
    assert.deepEqual(F.parseImport(F.chartCSV(chart), 'signed.csv').curves[0].points, [{x: -2, y: -3.5}]);
  }
  const normal = F.csvRows(F.chartCSV({title: '한글, "quoted"', series: [{name: 'workers', points: [{x: 0, y: null}]}]}));
  assert.deepEqual(normal[1].slice(0, 4), ['한글, "quoted"', 'workers', '0', '']);
});

test("partial score CSV preserves missing values through raw and peak-normalized curves",()=>{
  const points=[{x:0,y:0},{x:5,y:null,breakBefore:true},{x:10,y:-3,breakBefore:true},{x:15,y:2}];
  const csv=F.chartCSV({title:'Partial score evidence',series:[{name:'workers',points}]});
  const imported=F.parseImport(csv,'partial-scores.csv');
  assert.deepEqual(imported.curves[0].points,points);
  const [raw,peak]=F.curveCharts(imported.curves);
  assert.deepEqual(raw.series[0].points,points);
  assert.deepEqual(peak.series[0].points.map(p=>p.y),[0,null,-1.5,1]);
  for(const chart of [raw,peak]) {
    assert.deepEqual(chart.series[0].points.map(p=>Boolean(p.breakBefore)),[false,true,true,false]);
    const svg=I.chartSVG(chart);
    const path=svg.match(/<path d="([^"]+)"[^>]+stroke-width="2"/)[1];
    assert.equal((path.match(/M/g)||[]).length,2);
    assert.equal((svg.match(/<circle /g)||[]).length,3,'a missing component must not become a measured zero');
    assert.doesNotMatch(svg,/NaN|Infinity/);
  }
  assert.deepEqual(F.parseImport(F.chartCSV(peak),'normalized.csv').curves[0].points,peak.series[0].points);
  const missing=F.parseImport('x,y\n0,\n5, \n','missing.csv');
  for(const chart of F.curveCharts(missing.curves)) {
    assert.deepEqual(chart.series[0].points.map(p=>p.y),[null,null]);
    assert.match(I.chartSVG(chart),/No eligible observations available/);
    assert.doesNotMatch(I.chartSVG(chart),/NaN|Infinity/);
  }
});

test("CSV gaps accept only explicit empty y cells and keep numeric validation strict",()=>{
  for(const csv of ['x,y\n0,abc\n','x,y\n0,NaN\n','x,y\n0,Infinity\n','x,y\n0,null\n','x,y\n0\n','x,y\n,1\n','x,y\nNaN,1\n']) {
    assert.throws(()=>F.parseImport(csv,'invalid.csv'),/Non-numeric CSV value/);
  }
  assert.deepEqual(F.parseImport('x,y\n0,0\n1,-3\n2, \n','values.csv').curves[0].points,[{x:0,y:0},{x:1,y:-3},{x:2,y:null}]);
});

test("CSV and ZIP downloads preserve exact graph values and valid signatures", async () => {
  const csv = F.chartCSV({
    title: "title",
    series: [{ name: 'a"b', points: [{ x: 0.125, y: 1.25, error: 0.2 }] }],
  });
  assert.match(csv, /a""b/);
  assert.match(csv, /0.125/);
  const zip = F.zip([{ name: "one.csv", data: csv }]);
  const bytes = Buffer.from(await zip.arrayBuffer());
  assert.equal(bytes.readUInt32LE(), 0x04034b50);
  assert.equal(bytes.readUInt32LE(bytes.length - 22), 0x06054b50);
  assert.equal(bytes.readUInt16LE(bytes.length - 12), 1);
});
test("server-marked old analysis cache upgrades once without explicit refresh", async () => {
  const elements = new Map(),
    el = (id) => {
      if (!elements.has(id))
        elements.set(id, {
          innerHTML: "",
          listeners: {},
          querySelectorAll() { return []; },
          classList: { toggle() {} },
          setAttribute() {},
          removeAttribute() {},
          addEventListener(k, fn) {
            this.listeners[k] = fn;
          },
          showModal() {
            this.open = true;
          },
          insertAdjacentHTML(_, s) {
            this.innerHTML += s;
          },
          close() {},
        });
      return elements.get(id);
    };
  let posts = 0;
  const a = analysis("old", {});
  a.analysisId = "new";
  const ui = I.createUI({
    document: { querySelector: (s) => el(s.slice(1)) },
    renderImage: async () => "data:image/png;base64,iVBORw0KGgo=",
    api: async (path, opts) => {
      if (path.includes("/result?")) return { ...a, analysisId: path.includes("jobId=previous") ? "previous" : "new" };
      if (opts.method === "POST") {
        posts++;
        return {
          version: 1,
          analysisVersion: 6,
          id: "new",
          runId: "old",
          state: "completed",
        };
      }
      return { version: 1, analysisVersion: posts ? 6 : 5, id: posts ? "new" : "previous", runId: "old", state: "completed", stale: posts === 0 };
    },
  });
  await ui.open("old");
  await ui.open("old");
  assert.equal(posts, 1);
  assert.match(el("resultImagesStatus").textContent, /images ready/);
});

test("origin plots and CSV retain unknown estimates and per-link evidence", () => {
  const a = analysis("origins", {});
  a.research.messages = [
    {
      id: "m",
      topic: "t",
      publisher: "p",
      nodes: [
        {
          id: "a",
          parent: "p",
          hop: 1,
          seconds: 1,
          source: "eager",
          linkEstimate: "eager",
          evidence: ["GRAFT"],
        },
        {
          id: "b",
          parent: "p",
          hop: 1,
          seconds: 2,
          source: "unknown",
          linkEstimate: "unknown",
          evidence: ["push and pull evidence conflict"],
        },
      ],
      metrics: {},
    },
  ];
  const chart = R.buildCharts(a, I).find((c) => c.id === "origin-estimates");
  assert.deepEqual(
    chart.series[0].points.map((p) => p.y),
    [1, 0, 1],
  );
  assert.match(chart.note, /Message IDs are matched/);
  const tree = R.messageCharts(a, 0).find((c) => c.tree);
  const csv = F.chartCSV(tree);
  assert.match(csv, /^"node_id","parent","time_s","hop","estimated_path_source","estimated_link_source","evidence"\r\n/);
  assert.equal(csv.trimEnd().split("\r\n").length, 1 + tree.tree.nodes.length);
  assert.match(csv, /push and pull evidence conflict/);
});

test('peak normalization scales imported standard deviations in the same units as their means', () => {
  const { curves } = F.parseImport('{"x":[1,2],"y":[10,20],"yerr":[1,4]}', 'errors.json');
  curves.push({ name: 'second', xLabel: 'x', yLabel: 'frt', points: [{ x: 1, y: 100, error: 10, xError: 2 }] });
  const original = JSON.stringify(curves);
  const [raw, normalized] = F.curveCharts(curves);
  assert.equal(raw.series[0].points[1].error, 4);
  assert.equal(normalized.series[0].points[0].y, .5);
  assert.equal(normalized.series[0].points[0].error, .05);
  assert.equal(normalized.series[0].points[1].y, 1);
  assert.equal(normalized.series[0].points[1].error, .2);
  assert.equal(normalized.series[1].points[0].error, .1);
  assert.equal(normalized.series[1].points[0].xError, 2);
  assert.equal(JSON.stringify(curves), original, 'normalizing changed the imported source data');
  const csv = F.csvRows(F.chartCSV(normalized));
  assert.equal(csv[1][4], '0.05');
  const unavailable = F.curveCharts([{ name: 'zero', points: [{ x: 0, y: 0, error: 1 }] }])[1];
  assert.equal(unavailable.series[0].points[0].y, null);
  assert.equal(unavailable.series[0].points[0].error, null);
});

test("graph metrics have separate protocol variants without mixing group series", () => {
  const a = analysis("layers", {});
  const protocols = ["gossipsub", "kademlia", "transport"];
  const protocolLabels = ["GossipSub", "Kademlia", "Transport"];
  a.observations = [
    {
      at: "2026-09-13T00:00:00Z",
      groups: ["", "workers"].map((group, groupIndex) => ({
        group,
        layers: protocols.map((protocol, index) => ({
          protocol,
          nodes: (index + 1) * 10 + groupIndex,
          averageDegree: (index + 1) * 2 + groupIndex,
          clustering: (index + 1) / 10,
          metrics: Object.fromEntries(R.graphKeys.map(key => [key, index + 1])),
        })),
      })),
    },
  ];
  const charts = I.buildCharts(a).filter(chart => chart.id.startsWith("graph-"));
  assert.equal(charts.length, (R.graphKeys.length - 1) * protocols.length + 1);
  assert.equal(new Set(charts.map(chart => chart.id)).size, charts.length);
  for (const key of R.graphKeys.filter(key => key !== "node_count")) {
    const variants = charts.filter(chart => chart.groupId === "graph-" + key);
    assert.deepEqual(variants.map(chart => chart.protocol), protocols);
    for (const [index, chart] of variants.entries()) {
      assert.equal(chart.id, "graph-" + key + "-" + protocols[index]);
      assert.equal(chart.groupTitle, R.labels[key]);
      assert.equal(chart.title, R.labels[key] + " · " + protocolLabels[index]);
      assert.ok(chart.series.every(series => series.name.startsWith(protocolLabels[index] + " · ")));
    }
  }
  const nodes = charts.find(chart => chart.id === "graph-node_count");
  assert.equal(nodes.category, "common");
  assert.equal(nodes.protocol, undefined);
  assert.deepEqual(nodes.series.map(series => series.points[0].y), [10, 11, 20, 21, 30, 31]);
  assert.match(nodes.note, /counts can differ/);
  for (const [index, protocol] of protocols.entries()) {
    const degree = charts.find(chart => chart.id === "graph-average_degree-" + protocol);
    assert.deepEqual(degree.series.map(series => series.name), [protocolLabels[index] + " · All Peers", protocolLabels[index] + " · workers"]);
    assert.deepEqual(degree.series.map(series => series.points[0].y), [(index + 1) * 2, (index + 1) * 2 + 1]);
    const diameter = charts.find(chart => chart.id === "graph-diameter-" + protocol);
    assert.equal(diameter.series.length, 1);
    assert.equal(diameter.series[0].name, protocolLabels[index] + " · All Peers");
  }
});

test("unobserved graph protocols remain unavailable instead of borrowing another layer", () => {
  const a = analysis("only-mesh", {});
  a.observations = [{
    at: "2026-09-13T00:00:00Z",
    groups: [{ group: "", layers: [{ protocol: "gossipsub", nodes: 10, averageDegree: 4 }] }],
  }];
  const charts = I.buildCharts(a);
  assert.equal(charts.find(chart => chart.id === "graph-average_degree-gossipsub").series[0].points[0].y, 4);
  for (const protocol of ["kademlia", "transport"]) {
    const chart = charts.find(chart => chart.id === "graph-average_degree-" + protocol);
    assert.deepEqual(chart.series, [{ name: R.categoryLabels[protocol] + " · All Peers", points: [{ x: 0, y: null }] }]);
    assert.match(I.chartSVG(chart), /No eligible observations available/);
  }
  // Stream protocol IDs have different attribution semantics from graph layers.
  const bandwidth = charts.filter(chart => chart.id.startsWith("bandwidth-protocol-"));
  assert.equal(bandwidth.length, 4);
  assert.ok(bandwidth.every(chart => chart.protocol === undefined && chart.groupId === undefined));
});


test("metric title case preserves protocol names, acronyms and measurement units", () => {
  assert.equal(R.metricTitle("GossipSub degree distribution · Student-t fit (ms)"), "GossipSub Degree Distribution · Student-t Fit (ms)");
  assert.equal(R.metricTitle("PageRank and FRT (s) · run mean"), "PageRank and FRT (s) · Run Mean");
  assert.equal(R.labels.node_count, "Node Count");
  assert.equal(R.labels.send_ihave, "Sent IHAVE RPCs");
});

test("local publication stays selectable and does not dilute remote metrics", () => {
  const a = analysis("mixed", { lazy_count: 2, logical_recv_iwant: 4 });
  const local = { id: "private", topic: "topic", localPublication: true, nodes: [], metrics: {} };
  Object.assign(a.research, { messageCount: 3, localPublications: 1, messages: [
    local, { nodes: [{ id: "receiver", seconds: 1, hop: 1 }] }, { nodes: [] },
  ] });
  const points = id => R.buildCharts(a, I).find(c => c.id === id).series[0].points;
  for (const kind of ["time", "hop"]) {
    assert.equal(points("mean-receivers-" + kind).at(-1).y, 0.5);
  }
  assert.match(R.messageCharts(a, 0)[0].source, /Local only/);
  const group = { runs: [a] };
  assert.equal(C.lazyMetrics(group, group).per_iwant, 1);
  a.research.messages = [];
  assert.equal(C.lazyMetrics(group, group).per_iwant, 1);
  a.research.messageCount = 1;
  a.research.messages = [local];
  assert.deepEqual(points("mean-receivers-time"), []);
  assert.deepEqual(points("origin-estimates"), []);
});
