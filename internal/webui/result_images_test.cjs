const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const images = require("./static/result-images.js");
const png = "data:image/png;base64,iVBORw0KGgo=";
function sample(id = "run") {
  return {
    version: 1,
    result: { id, name: "Example <run>", state: "completed" },
    asOf: "2026-09-09T00:00:00Z",
    binSeconds: 2,
    metrics: {
      definition: "session-window-v1",
      deliveryWindows: ["1s"],
      latencySamples: 2,
      averageLatencyMs: 15,
      p95LatencyMs: 20,
    },
    latencyCDF: [
      { x: 10, y: 0.5 },
      { x: 20, y: 1 },
    ],
    latencyHistogram: [
      { x: 10, y: 1 },
      { x: 20, y: 1 },
    ],
    timeline: [
      { at: "2026-09-09T00:00:00Z", publish: 2, deliver: 4, duplicate: 0 },
    ],
    observations: [],
  };
}
function fixture(api, renderImage = async () => png, options = {}) {
  const elements = new Map();
  const element = (id) => {
    if (!elements.has(id))
      elements.set(id, {
        innerHTML: "",
        textContent: "",
        open: false,
        hidden: false,
        value: "",
        focus() {},
        listeners: {},
        classList: { toggle() {} },
        querySelectorAll() { return []; },
        setAttribute() {},
        removeAttribute() {},
        insertAdjacentHTML(position, html) {
          this.innerHTML += html;
        },
        addEventListener(name, fn) {
          this.listeners[name] = fn;
        },
        showModal() {
          this.open = true;
        },
        close() {
          this.open = false;
          this.listeners.close?.();
        },
      });
    return elements.get(id);
  };
  return {
    element,
    ui: images.createUI({
      api,
      renderImage,
      pollInterval: 0,
      ...options,
      document: { querySelector: (selector) => element(selector.slice(1)) },
    }),
  };
}
async function settle(predicate, nextTurn = () => new Promise(resolve => setTimeout(resolve, 0))) {
  if (predicate()) return;
  for (let i = 0; i < 40; i++) {
    // UI polling uses timers. Yield that phase before checking progress,
    // including work completed on the final permitted turn.
    await nextTurn();
    if (predicate()) return;
  }
  assert.fail("image request did not settle");
}

test('image fixture checks readiness on its final permitted turn and keeps the turn budget', async () => {
  let turns = 0;
  await settle(() => turns === 40, async () => { turns++; });
  assert.equal(turns, 40);
  let exhausted = 0;
  await assert.rejects(settle(() => false, async () => { exhausted++; }), /image request did not settle/);
  assert.equal(exhausted, 40);
});

test("completed analysis reads renew the idle timeout on each chunk, independent of the progress display", async () => {
  let now = 0;
  const timers = new Set(), progress = [];
  const context = {
    AbortController, Date: {now: () => 0}, // hold the progress display at the first update
    setTimeout(fn, delay) {
      const timer = {fn, at: now + delay};
      timers.add(timer);
      return timer;
    },
    clearTimeout: timer => timers.delete(timer),
  };
  vm.runInNewContext(fs.readFileSync(require.resolve("./static/result-images.js"), "utf8"), context);
  const api = async (path, {signal, onDownloadProgress}) => {
    for (let chunk = 1; chunk <= 3; chunk++) {
      now += 20000;
      for (const timer of timers) if (timer.at <= now) timer.fn();
      assert.equal(signal.aborted, false);
      onDownloadProgress(chunk * 1024 * 1024, 3 * 1024 * 1024);
      assert.equal(timers.size, 1);
    }
    return "complete";
  };
  const result = await context.KPLResultImages.requestAnalysis(api, "/result",
    {onTransfer: message => progress.push(message)}, new AbortController().signal);
  assert.equal(result, "complete");
  assert.equal(timers.size, 0);
  assert.equal(progress.length, 2);
  assert.match(progress.at(-1), /3\.0 \/ 3\.0 MiB/);
});

test("closing the analysis window during transfer aborts the read and suppresses late progress", async () => {
  let transfer;
  const {ui, element} = fixture(async (path, options) => {
    if (!path.includes("/result?")) {
      assert.equal(options.onDownloadProgress, undefined);
      return job("run", "completed");
    }
    transfer = options;
    options.onDownloadProgress(1048576, 0);
    return new Promise((resolve, reject) => options.signal.addEventListener("abort", () => reject(options.signal.reason)));
  });
  const work = ui.open("run");
  await settle(() => transfer);
  assert.match(element("resultImagesStatus").textContent, /1\.0 MiB/);
  element("resultImagesDialog").close();
  await work;
  assert.equal(transfer.signal.aborted, true);
  const status = element("resultImagesStatus").textContent;
  transfer.onDownloadProgress(2097152, 2097152);
  assert.equal(element("resultImagesStatus").textContent, status);
  assert.equal(element("downloadResultAnalysis").hidden, true);
});

test("a queued close from the previous result cannot cancel a newly opened analysis", async () => {
  const { ui, element } = fixture(async path => {
    const id = path.includes("/next") ? "next" : "run";
    return path.includes("/result?") ? artifact(id) : job(id);
  });
  const dialog = element("resultImagesDialog");
  await ui.open("run");
  // Browsers dispatch close asynchronously. The dialog can reopen before it arrives.
  dialog.open = false;
  const opened = ui.open("next");
  assert.equal(dialog.open, true);
  dialog.listeners.close();
  await opened;
  assert.match(element("downloadResultAnalysis").href, /next-job$/);
  assert.equal(element("downloadAllResultImages").hidden, false);
  assert.equal(element("resultPeerGroup").disabled, false);
  dialog.close();
  assert.equal(element("downloadAllResultImages").hidden, true);
});

test("retry restores saved-result images after a research rendering failure", async () => {
  const previous = globalThis.KPLResearchTools;
  let renderTools;
  globalThis.KPLResearchTools = { create(options) {
    renderTools = options.render;
    return { cancel() {}, setData() {}, clearData() {} };
  } };
  try {
    let fail = false, rendered = 0;
    const { ui, element } = fixture(async url => url.includes('/result?') ? artifact('run') : job('run', 'completed'), async () => {
      rendered++;
      if (fail) throw new Error('PNG conversion failed');
      return png;
    });
    await ui.open('run');
    const originalImages = element('resultImagesGrid').innerHTML;
    fail = true;
    await renderTools([{ id: 'imported-preview', title: 'Imported preview', xLabel: 'x', yLabel: 'y', series: [{ name: 'import', points: [{ x: 0, y: 1 }] }] }], 'imported');
    assert.match(element('resultImagesStatus').textContent, /PNG conversion failed/);
    assert.equal(element('retryResultImages').hidden, false);
    const beforeRetry = rendered;
    fail = false;
    await ui.open('run', { retry: true });
    assert.ok(rendered > beforeRetry, 'retry treated replaced research previews as completed result images');
    assert.equal(element('resultImagesGrid').innerHTML, originalImages);
    assert.equal(element('retryResultImages').hidden, true);
    element('resultImagesDialog').close();
  } finally {
    globalThis.KPLResearchTools = previous;
  }
});

test("closing an analysis releases its data and message controls", async () => {
  const previous = globalThis.KPLResearchTools;
  let getData, clears = 0;
  globalThis.KPLResearchTools = { create(options) {
    getData = options.getData;
    return { cancel() {}, setData() {}, clearData() { clears++; } };
  } };
  try {
    const data = artifact('run');
    const { ui, element } = fixture(async url => url.includes('/result?') ? data : job('run', 'completed'));
    await ui.open('run');
    assert.equal(getData(), data, 'completed analysis was not retained while open');
    const before = clears;
    element('resultImagesDialog').close();
    assert.equal(getData(), null, 'closed dialog still retained the full analysis');
    assert.equal(clears, before + 1, 'message controls were not cleared');
    assert.equal(element('resultImagesGrid').innerHTML, '');
  } finally {
    if (previous === undefined) delete globalThis.KPLResearchTools;
    else globalThis.KPLResearchTools = previous;
  }
});

test('saved-only batch preview keeps charts and JSON available without missing-source reanalysis',async()=>{
 const data={version:1,analysisId:'saved',batchId:'b',name:'Saved mean',aggregation:'equal-run-mean-v1',expectedRuns:2,missingRuns:0,excluded:[],summary:{},
  runs:['a','b'].map(id=>({...sample(id),result:{...sample(id).result,batchId:'b'},analysisId:'analysis-'+id}))};
 const calls=[];
 const {ui,element}=fixture(async(path,options)=>{
  calls.push([path,options.method]);
  if(path.includes('/result?'))return data;
  return {batchId:'b',state:'idle',id:'saved',stale:true};
 });
 await ui.openBatch('b',{savedOnly:true});
 assert.deepEqual(calls,[['/api/v1/batch-analysis-jobs/b',undefined],['/api/v1/batch-analysis-jobs/b/result?jobId=saved&saved=1',undefined]]);
 assert.equal(element('refreshResultImages').hidden,true);
 assert.equal(element('downloadResultAnalysis').hidden,false);
 assert.match(element('resultImagesGrid').innerHTML,/Run Mean/);
 assert.match(element('resultImagesStatus').textContent,/Original result data is unavailable/);
 element('resultImagesDialog').close();
});

test('saved-only batch preview opens legacy null exclusions using its original snapshot', async () => {
  const data = {
    version:1, analysisId:'saved', batchId:'batch', name:'Saved mean', aggregation:'equal-run-mean-v1',
    expectedRuns:2, missingRuns:0, excluded:null, summary:{},
    runs:['a', 'b'].map(id => ({...sample(id), result:{...sample(id).result, batchId:'batch'}})),
  };
  const original = JSON.stringify(data), calls = [];
  const {ui, element} = fixture(async (path, options) => {
    calls.push([path, options.method]);
    return path.includes('/result?') ? data : {batchId:'batch', state:'idle', id:'saved', stale:true};
  });
  try {
    await ui.openBatch('batch', {savedOnly:true});
    assert.deepEqual(calls, [
      ['/api/v1/batch-analysis-jobs/batch', undefined],
      ['/api/v1/batch-analysis-jobs/batch/result?jobId=saved&saved=1', undefined],
    ]);
    assert.match(element('resultImagesGrid').innerHTML, /Run Mean/);
    assert.match(element('resultImagesDate').textContent, /2\/2 runs included/);
    assert.equal(element('downloadResultAnalysis').hidden, false);
    assert.equal(element('retryResultImages').hidden, true);
    assert.equal(JSON.stringify(data), original);
  } finally {
    element('resultImagesDialog').close();
  }
});

test("dashboard has one per-result image dialog and no comparison workspace", () => {
  const html = fs.readFileSync(__dirname + "/static/index.html", "utf8");
  assert.match(html, /<dialog[^>]+id="resultImagesDialog"/);
  assert.match(html, /src="\/result-images.js"/);
  assert.doesNotMatch(
    html,
    /analysisPanel|analysisRun|analysisGroup|Add run\b|Visualize &amp; compare|\/analysis.js/,
  );
  const app = fs.readFileSync(__dirname + "/static/app.js", "utf8");
  assert.match(app, /data-result-images=/);
  assert.match(app, /KPLResultImages\?\.open/);
  assert.doesNotMatch(app, /KPLAnalysis|resultAnalysisButton/);
});

test("one result produces fixed images and does not invent absent bandwidth or scores", () => {
  const data = sample(),
    charts = images.buildCharts(data);
  assert.deepEqual(
    charts.slice(0, 3).map((c) => c.id),
    ["latency-cdf", "latency-distribution", "message-activity"],
  );
  assert.match(
    images.chartSVG(charts.find((c) => c.id === "graph-diameter-gossipsub")),
    /No eligible observations/,
  );
  assert.equal(new Set(charts.map((c) => c.id)).size, charts.length);
  assert.equal(charts[0].series[0].points.at(-1).y, 100);
  assert.equal(charts[2].series[0].points[0].y, 1);
  assert.match(charts[0].note, /not network reachability/);
  assert.match(charts[0].source, /Example <run>.*run/);
  data.metrics.latencySamples = 0;
  data.latencyCDF = [];
  data.latencyHistogram = [];
  assert.equal(images.metricValue(data.metrics, "averageLatencyMs"), null);
  assert.match(
    images.chartSVG(images.buildCharts(data)[0]),
    /No eligible observations/,
  );
});

test("optional images preserve control units and separate experiment groups", () => {
  const data = sample();
  data.metrics.gossipsubControl = [
    {
      direction: "send",
      controlType: "ihave",
      rpcs: 2,
      entries: 10,
      messageIds: 50,
    },
    { direction: "recv", controlType: "iwant", rpcs: 3 },
  ];
  data.bandwidthBinSeconds = 2;
  data.bandwidthTimeline = [
    { at: data.asOf, sentBytes: 1000, receivedBytes: 2000, protocols: [] },
  ];
  data.observations = [
    {
      at: data.asOf,
      groups: [
        { group: "", scoreMean: 50, layers: [] },
        {
          group: "low",
          scoreMean: 2,
          layers: [{ protocol: "gossipsub", averageDegree: 6 }],
        },
        {
          group: "high",
          scoreMean: -4,
          layers: [{ protocol: "gossipsub", averageDegree: 3 }],
        },
      ],
    },
  ];
  const charts = images.buildCharts(data);
  const control = charts.find((c) => c.id === "gossipsub-control");
  assert.equal(control.series[0].points[0].y, 2);
  assert.equal(control.series[1].points[1].y, 3);
  assert.match(images.chartSVG(control), /IHAVE/);
  assert.equal(
    charts.find((c) => c.id === "p2p-throughput").series[0].points[0].y,
    4,
  );
  assert.deepEqual(
    charts.find((c) => c.id === "peer-scores").series.map((s) => s.name),
    ["high", "low"],
  );
});

test("PNG source SVG uses a white background and embeds escaped source and definitions", () => {
  const chart = images.buildCharts(sample())[0],
    svg = images.chartSVG(chart);
  assert.match(svg, /fill="#ffffff"/);
  assert.match(svg, /Example &lt;run&gt;/);
  assert.match(svg, /session-window-v1/);
  assert.doesNotMatch(svg, /<run>/);
  for (const points of [
    [{ x: 0, y: 0 }],
    [{ x: 1e308, y: 1e308 }],
    [
      { x: -1e308, y: -1e308 },
      { x: 1e308, y: 1e308 },
    ],
  ]) {
    const actual = images.chartSVG({
      ...chart,
      series: [{ name: "numbers", points }],
      yMax: undefined,
      zeroX: false,
    });
    assert.doesNotMatch(actual, /NaN|Infinity/);
  }
});

const job = (id = "run", state = "completed", extra = {}) => ({
  version: 1,
  analysisVersion: 5,
  id: id + "-job",
  runId: id,
  state,
  progress: state === "completed" ? 100 : 50,
  phase: "events.jsonl",
  processedBytes: 1048576,
  totalBytes: 2097152,
  ...extra,
});

test('analysis descriptions distinguish cached Run reuse from raw calculation without changing legacy statuses',()=>{
  assert.match(images.jobDescription(job('run','running',{phase:'Run 2/3 · reusing-analysis'})),/Run 2\/3 · Reusing saved Run analysis/);
  const batch=job('run','completed',{batchId:'batch',reusedRuns:20,analyzedRuns:1});
  assert.match(images.jobDescription(batch),/20 Run analyses reused; 1 calculated\./);
  assert.match(images.jobDescription({...batch,reusedRuns:undefined}),/0 Run analyses reused; 1 calculated\./);
  assert.doesNotMatch(images.jobDescription(job()),/Run analyses reused/);
  assert.doesNotMatch(images.jobDescription({...batch,reusedRuns:-1}),/Run analyses reused/);
  assert.doesNotMatch(images.jobDescription({...batch,reusedRuns:'20'}),/Run analyses reused/);
});

test('completed batch preview retains reuse counts after images become ready',async()=>{
  const completed={batchId:'batch',id:'batch-job',analysisVersion:9,state:'completed',reusedRuns:2,analyzedRuns:1};
  const data={version:1,analysisVersion:9,analysisId:'batch-job',batchId:'batch',name:'Extended mean',aggregation:'equal-run-mean-v1',expectedRuns:3,missingRuns:0,excluded:[],summary:{},
    runs:['a','b','c'].map(id=>({...sample(id),result:{...sample(id).result,batchId:'batch'}}))};
  const {ui,element}=fixture(async path=>path.includes('/result?')?data:completed);
  await ui.open('batch',{isBatch:true});
  assert.match(element('resultImagesStatus').textContent,/images ready.*2 Run analyses reused; 1 calculated\./);
  element('resultImagesDialog').close();
});
const artifact = (id) => ({ ...sample(id), analysisId: id + "-job" });
const completedAPI = async (url) => {
  const id = url.split("/")[4].split("?")[0];
  return url.includes("/result?") ? artifact(id) : job(id);
};

test("a new result starts once, polls byte progress, and downloads the completed snapshot", async () => {
  const calls = [],
    updates = [];
  let poll = 0;
  const { ui, element } = fixture(
    async (url, options) => {
      calls.push({ url, options });
      if (url.includes("/result?")) return artifact("one");
      if (options.method === "POST") return job("one", "queued");
      return ++poll === 1
        ? job("one", "idle")
        : job("one", poll === 2 ? "running" : "completed");
    },
    undefined,
    { onJob: (value) => updates.push(value.state) },
  );
  await ui.open("one");
  assert.equal(calls.filter((c) => c.options.method === "POST").length, 1);
  assert.deepEqual(updates, ["queued", "running", "completed"]);
  assert.ok(calls.every((c) => c.options.cache === "no-store"));
  assert.ok(calls.every((c) => !c.url.endsWith("/analysis")));
  assert.equal(element("resultImagesDialog").open, true);
  assert.equal(element("resultImagesName").textContent, "Example <run>");
  assert.equal(
    (element("resultImagesGrid").innerHTML.match(/<details/g) || []).length,
    images.filterMetricGroups(images.groupCharts(images.buildCharts(sample()))).length,
  );
  assert.match(
    element("downloadResultAnalysis").href,
    /one\/result\?jobId=one-job$/,
  );
  assert.equal(element("downloadResultAnalysis").hidden, false);
  assert.equal(element("refreshResultImages").hidden, false);
  assert.match(element("resultImagesStatus").textContent, /images ready/);
  assert.match(images.jobDescription(job()), /Analysis complete/);
  assert.match(images.jobDescription(job("one", "running")), /1 \/ 2 MiB read/);
});

test("closing detaches from server analysis and reopening completed work does not POST", async () => {
  let resolveStatus;
  const calls = [];
  const { ui, element } = fixture((url, options) => {
    calls.push({ url, options });
    if (calls.length === 1)
      return new Promise((resolve) => (resolveStatus = resolve));
    return completedAPI(url);
  });
  const first = ui.open("one");
  element("resultImagesDialog").close();
  assert.equal(calls[0].options.signal.aborted, true);
  const second = ui.open("two");
  resolveStatus(job("one", "running"));
  await first;
  await second;
  assert.match(element("resultImagesGrid").innerHTML, /data-image-group="graph-node_count"/);
  assert.equal(element("downloadAllResultImages").download, "[Example _run_]-two-images.zip");
  assert.match(element("downloadResultAnalysis").href, /two\/result\?jobId=two-job$/);
  assert.ok(calls.every((call) => !call.options.method));
  ui.remove("two");
  assert.equal(element("resultImagesDialog").open, false);
  assert.equal(element("resultImagesGrid").innerHTML, "");
});

test("closing during PNG conversion preserves server artifacts and rejects late gallery writes", async () => {
  let finish;
  const { ui, element } = fixture(
    completedAPI,
    () => new Promise((resolve) => (finish = resolve)),
  );
  const work = ui.open("run");
  await settle(() => finish);
  element("resultImagesDialog").close();
  finish(png);
  await work;
  assert.equal(element("resultImagesGrid").innerHTML, "");
});

test("status failures reconnect without resubmitting jobs; saved failures require explicit retry", async () => {
  let failed = true,
    posts = 0;
  const { ui, element } = fixture(async (url, options) => {
    if (url.includes("/result?")) return artifact("run");
    if (options.method === "POST") {
      posts++;
      failed = false;
    }
    return job("run", failed ? "failed" : "completed", {
      error: "Unreadable event log",
    });
  });
  await ui.open("run");
  assert.equal(posts, 0);
  assert.equal(element("retryResultImages").hidden, false);
  assert.match(
    element("resultImagesStatus").textContent,
    /Unreadable event log/,
  );
  element("retryResultImages").listeners.click();
  await settle(() => /images ready/.test(element("resultImagesStatus").textContent));
  assert.equal(posts, 1);
  let calls = 0;
  const transient = fixture(async (url, options) => {
    calls++;
    if (calls === 1) throw Error("Connection lost");
    assert.ok(!options.method);
    return completedAPI(url);
  });
  await transient.ui.open("run");
  transient.element("retryResultImages").listeners.click();
  await settle(() => /images ready/.test(transient.element("resultImagesStatus").textContent));
});

test("explicit refresh requests a new snapshot and authentication failures do not request another credential", async () => {
  const methods = [];
  const refresh = fixture(async (url, options) => {
    methods.push([url, options.method]);
    return completedAPI(url);
  });
  await refresh.ui.open("run");
  refresh.element("refreshResultImages").listeners.click();
  await settle(() =>
    methods.some(
      ([url, method]) => url.endsWith("?refresh=1") && method === "POST",
    ),
  );
  await settle(() => /images ready/.test(refresh.element("resultImagesStatus").textContent));
  const auth = fixture(async () => {
    throw Object.assign(Error("login required"), {status:401});
  });
  await auth.ui.open("run");
  assert.match(auth.element("resultImagesStatus").textContent, /login required/);
  const markup = fs.readFileSync(require("node:path").join(__dirname, "static/index.html"), "utf8");
  assert.doesNotMatch(markup, /resultImagesToken|deleteApiToken|id="apiToken"/);
});

test("corrupt artifacts and PNG errors stay retryable without discarding saved analysis access", async () => {
  for (const data of [
    { ...artifact("run"), analysisId: "wrong" },
    { ...artifact("run"), observations: [{ at: sample().asOf, groups: null }] },
  ]) {
    const { ui, element } = fixture(async (url) =>
      url.includes("/result?") ? data : job(),
    );
    await ui.open("run");
    assert.equal(element("retryResultImages").hidden, false);
    assert.equal(element("resultImagesGrid").innerHTML, "");
  }
  const { ui, element } = fixture(completedAPI, async () => {
    throw Error("Canvas unavailable");
  });
  await ui.open("run");
  assert.match(element("resultImagesStatus").textContent, /Canvas unavailable/);
  assert.equal(element("retryResultImages").hidden, false);
  assert.equal(element("downloadResultAnalysis").hidden, false);
});

test("completed jobs with unavailable artifacts can be explicitly reanalyzed on first open", async () => {
  for (const isBatch of [false, true]) for (const corrupt of [false, true]) {
    let recomputed = false, posts = 0;
    const first = sample('run'), second = sample('other');
    first.result.batchId = second.result.batchId = 'run';
    const data = isBatch ? {
      version: 1, aggregation: 'equal-run-mean-v1', batchId: 'run', expectedRuns: 2,
      missingRuns: 0, excluded: [], summary: {}, runs: [first, second],
    } : artifact('run');
    const status = () => isBatch ? { batchId: 'run', id: recomputed ? 'new-job' : 'old-job', state: 'completed' }
      : job('run', 'completed', { id: recomputed ? 'new-job' : 'old-job' });
    const { ui, element } = fixture(async (url, options) => {
      if (url.includes('/result?')) {
        if (!recomputed && !corrupt) throw Object.assign(Error('Analysis artifact is unavailable'), { status: 404 });
        return { ...data, analysisId: recomputed ? 'new-job' : 'wrong-job' };
      }
      if (options.method === 'POST') {
        assert.ok(url.endsWith('?refresh=1'), 'recovery must request a new computation');
        posts++;
        recomputed = true;
      }
      return status();
    });
    await ui.open('run', { isBatch });
    assert.equal(posts, 0, 'opening an unavailable cache must not force a computation');
    assert.equal(element('retryResultImages').hidden, false);
    assert.equal(element('refreshResultImages').hidden, false, 'first-open artifact failure must leave Reanalyze reachable');
    assert.equal(element('refreshResultImages').disabled, false);
    element('refreshResultImages').listeners.click();
    await settle(() => /images ready/.test(element('resultImagesStatus').textContent));
    assert.equal(posts, 1);
    assert.equal(element('retryResultImages').hidden, true);
    assert.match(element('downloadResultAnalysis').href, /jobId=new-job$/);
    element('resultImagesDialog').close();
  }
});

test('batch and individual analyses use separate jobs even when batch ID equals the first run ID', async () => {
  let releaseIndividual;
  const first = sample('run'), second = sample('other');
  for (const data of [first, second]) data.result.batchId = 'run';
  const calls = [];
  const job = { batchId: 'run', id: 'batch-job', analysisVersion: 5, state: 'completed' };
  const batchData = { name: '한글 Batch', version: 1, aggregation: 'equal-run-mean-v1', analysisId: job.id, batchId: 'run', expectedRuns: 2, missingRuns: 0, excluded: [], summary: { 'metrics.averageLatencyMs': { average: 15, deviation: 0, count: 2 } }, runs: [first, second] };
  const { ui, element } = fixture(async (path, options) => {
    calls.push({ path, method: options.method || 'GET' });
    if (path === '/api/v1/analysis-jobs/run') return new Promise(resolve => { releaseIndividual = resolve; });
    if (path === '/api/v1/batch-analysis-jobs/run') return job;
    if (path === '/api/v1/batch-analysis-jobs/run/result?jobId=batch-job') return batchData;
    throw new Error(`Unexpected request: ${path}`);
  });
  const individual = ui.open('run');
  await ui.openBatch('run');
  releaseIndividual({ runId: 'run', id: 'individual-job', state: 'completed', analysisVersion: 5 });
  await individual;
  assert.match(element('resultImagesName').textContent, /Batch mean/);
  assert.equal(element('batchAnalysisSummary').hidden, false);
  assert.match(element('batchAnalysisSummary').innerHTML, /contributing run counts/);
  assert.equal(element('downloadResultAnalysis').href, '/api/v1/batch-analysis-jobs/run/result?jobId=batch-job');
  assert.equal(element('downloadAllResultImages').download, '[한글 Batch]-run-batch-mean-images.zip');
  assert.equal(calls.filter(call => call.method === 'POST').length, 0);
});


test("image families keep one closed title per graph metric without losing any protocol", async () => {
  const charts = images.buildCharts(sample());
  const groups = images.groupCharts(charts);
  const graphGroups = groups.filter(group => group.id.startsWith("graph-"));
  assert.equal(graphGroups.length, 14);
  for (const group of graphGroups.filter(group => group.id !== "graph-node_count")) {
    assert.deepEqual(group.charts.map(chart => chart.protocol), ["gossipsub", "kademlia", "transport"]);
    assert.equal(new Set(group.charts.map(chart => chart.id)).size, 3);
  }
  assert.equal(groups.length, charts.length - 26);
  const { ui, element } = fixture(completedAPI);
  await ui.open("run");
  const markup = element("resultImagesGrid").innerHTML;
  assert.equal((markup.match(/<details /g) || []).length, images.filterMetricGroups(groups).length);
  assert.doesNotMatch(markup, /<img|<figure|<details[^>]*\bopen(?:[\s=>])/);
  assert.equal(element("resultImageProtocols").hidden, false);
  element("resultImagesDialog").close();
  assert.equal(element("resultImageProtocols").hidden, true);
});

test("the complete image ZIP contains separately named PNG and CSV files for all protocols", async () => {
  const { ui, element } = fixture(completedAPI);
  await ui.open("run");
  const bytes = Buffer.from(await (await fetch(element("downloadAllResultImages").href)).arrayBuffer());
  const entries = new Map();
  let offset = 0;
  while (bytes.readUInt32LE(offset) === 0x04034b50) {
    const size = bytes.readUInt32LE(offset + 18), nameLength = bytes.readUInt16LE(offset + 26), extraLength = bytes.readUInt16LE(offset + 28);
    const name = bytes.toString("utf8", offset + 30, offset + 30 + nameLength);
    const start = offset + 30 + nameLength + extraLength;
    entries.set(name, bytes.subarray(start, start + size));
    offset = start + size;
  }
  for (const protocol of ["gossipsub", "kademlia", "transport"]) {
    for (const extension of ["png", "csv"]) assert.ok(entries.has(`run-graph-diameter-${protocol}.${extension}`));
  }
  assert.equal(entries.has("run-graph-diameter.png"), false);
  assert.ok(entries.has("run-latency-cdf.png"));
  const definitions = JSON.parse(entries.get("run-chart-definitions.json").toString());
  const diameter = definitions.charts.filter(chart => chart.groupId === "graph-diameter");
  assert.equal(diameter.length, 3);
  for (const chart of diameter) assert.ok(chart.series.every(series => series.name.startsWith(({ gossipsub: "GossipSub", kademlia: "Kademlia", transport: "Transport" })[chart.protocol] + " · ")));
  element("resultImagesDialog").close();
});


test("opening an image uses a CSP-compatible preview and protocol switching keeps its disclosure open", async () => {
  const { ui, element } = fixture(completedAPI);
  await ui.open("run");
  element("resultImageProtocols").listeners.change({ target: { name: "resultImageProtocol", checked: true, value: "gossipsub" } });
  const groups = images.groupCharts(images.buildCharts(sample()));
  const body = { innerHTML: "", dataset: {} };
  const details = {
    dataset: { imageIndex: String(groups.findIndex(group => group.id === "graph-diameter")) },
    open: true,
    matches: () => true,
    querySelector: () => body,
  };
  const grid = element("resultImagesGrid");
  grid.querySelectorAll = () => details.open ? [details] : [];
  grid.listeners.toggle({ target: details });
  assert.match(body.innerHTML, /<img src="data:image\/png;base64,/);
  assert.match(body.innerHTML, /run-graph-diameter-gossipsub.png/);
  for (const protocol of ["kademlia", "transport", "gossipsub"]) {
    element("resultImageProtocols").listeners.change({ target: { name: "resultImageProtocol", checked: true, value: protocol } });
    assert.equal(details.open, true);
    assert.match(body.innerHTML, new RegExp(`run-graph-diameter-${protocol}\\.png`));
    assert.match(body.innerHTML, new RegExp(`run-graph-diameter-${protocol}\\.csv`));
    assert.match(body.innerHTML, /<img src="data:image\/png;base64,/);
    assert.doesNotMatch(body.innerHTML, /<img src="blob:/);
  }
  details.open = false;
  grid.listeners.toggle({ target: details });
  assert.equal(body.innerHTML, "");
  element("resultImagesDialog").close();
});


test("metric categories separate common evidence and protocol-specific metrics", () => {
  const charts = images.buildCharts(sample());
  const groups = images.groupCharts(charts);
  const ids = category => images.filterMetricGroups(groups, { category }).map(group => group.id);
  assert.ok(ids("common").includes("graph-node_count"));
  assert.ok(ids("common").includes("peer-lifecycle"));
  assert.ok(ids("common").includes("bandwidth-cumulative"));
  assert.ok(!ids("common").includes("latency-cdf"));
  assert.ok(ids("gossipsub").includes("latency-cdf"));
  assert.ok(ids("gossipsub").includes("control-raw"));
  for (const category of ["kademlia", "transport"]) {
    assert.equal(ids(category).length, 13);
    assert.ok(ids(category).every(id => id.startsWith("graph-") && id !== "graph-node_count"));
  }
  assert.equal(charts.find(chart => chart.id === "graph-average_degree-kademlia").title, "Mean Degree · Kademlia");
});

test("metric search, type filters and natural name sorting preserve the chart inputs", () => {
  const groups = images.groupCharts(images.buildCharts(sample()));
  const original = JSON.stringify(groups);
  const search = images.filterMetricGroups(groups, { category: "gossipsub", query: "  MEAN degree " });
  assert.deepEqual(search.map(group => group.id), ["graph-average_degree"]);
  assert.deepEqual(images.filterMetricGroups(groups, { query: "node_count" }).map(group => group.id), ["graph-node_count"]);
  assert.equal(images.filterMetricGroups(groups, { query: "<not-found>" }).length, 0);
  assert.equal(images.filterMetricGroups(groups, { category: "transport", type: "delivery" }).length, 0);
  const topology = images.filterMetricGroups(groups, { category: "gossipsub", type: "topology", sort: "asc" });
  assert.ok(topology.every(group => group.type === "topology"));
  const descending = images.filterMetricGroups(groups, { category: "gossipsub", type: "topology", sort: "desc" });
  assert.deepEqual(descending.map(group => group.id), topology.map(group => group.id).reverse());
  assert.equal(JSON.stringify(groups), original);
});

test("filtering metrics keeps expanded charts and does not request or render images again", async () => {
  let requests = 0, renders = 0;
  const { ui, element } = fixture(async (...args) => { requests++; return completedAPI(...args); }, async () => { renders++; return png; });
  await ui.open("run");
  const before = { requests, renders };
  const groups = images.groupCharts(images.buildCharts(sample()));
  const index = groups.findIndex(group => group.id === "graph-node_count");
  const details = { dataset: { imageIndex: String(index) }, open: true, matches: () => true, querySelector: () => ({ innerHTML: "", dataset: {} }) };
  const grid = element("resultImagesGrid");
  grid.listeners.toggle({ target: details });
  element("resultMetricSearch").value = "NOT FOUND";
  element("resultMetricSearch").listeners.input();
  assert.match(grid.innerHTML, /No matching metrics/);
  assert.equal(element("resultMetricCount").textContent, "0 of 8 metrics");
  element("clearResultMetricFilters").listeners.click();
  assert.match(grid.innerHTML, new RegExp(`data-image-index="${index}" open`));
  assert.match(grid.innerHTML, /Nodes &amp; Peers/);
  element("resultMetricSort").value = "desc";
  element("resultMetricSort").listeners.change();
  assert.match(grid.innerHTML, new RegExp(`data-image-index="${index}" open`));
  assert.deepEqual({ requests, renders }, before);
  element("resultImagesDialog").close();
});


test("hash verification may finish with the original saved job identity", async () => {
  let gets = 0;
  const posts = [];
  const { ui, element } = fixture(async (url, options) => {
    if (url.includes("/result?")) {
      assert.match(url, /jobId=run-job$/);
      return artifact("run");
    }
    if (options.method === "POST") {
      posts.push(url);
      return job("run", "running", { id: "verification-job", phase: "checking-sources" });
    }
    return ++gets === 1 ? job("run", "completed", { stale: true }) : job("run", "completed", { reused: true });
  });
  await ui.open("run");
  assert.deepEqual(posts, ["/api/v1/analysis-jobs/run"]);
  assert.match(element("resultImagesDate").textContent, /Source unchanged; saved analysis reused/);
  assert.equal(element("refreshResultImages").hidden, false);
  assert.match(element("downloadResultAnalysis").href, /jobId=run-job$/);
  assert.match(images.jobDescription(job("run", "running", { phase: "checking-sources" })), /Comparing source content hashes/);
  assert.match(images.jobDescription(job("run", "completed", { reused: true })), /Source unchanged/);
});

test("score component charts keep observer groups, negative penalties and missing gaps",()=>{
 const a=sample();a.observations=[
  {at:"2026-09-09T00:00:00Z",groups:[{group:"workers",layers:[],scoreComponents:{p1:{count:2,mean:4},p3b:{count:2,mean:-3}}},{group:"boot",layers:[],scoreComponents:{p1:{count:1,mean:2}}}]},
  {at:"2026-09-09T00:00:05Z",groups:[{group:"workers",layers:[]},{group:"boot",layers:[],scoreComponents:{p1:{count:0,mean:0}}}]},
 ];
 const charts=images.buildCharts(a),p1=charts.find(c=>c.id==='peer-score-p1'),p3b=charts.find(c=>c.id==='peer-score-p3b');
 assert.equal(p1.category,'gossipsub');assert.deepEqual(p1.series.map(s=>s.name),['boot','workers']);
 assert.equal(p1.series[1].points[0].y,4);assert.equal(p1.series[1].points[1].y,null);
 assert.equal(p3b.series[0].points[0].y,-3);
 const p7=charts.find(c=>c.id==='peer-score-p7');
 assert.deepEqual(p7.series,[]);
 assert.match(images.chartSVG(p7),/N\/A · No recorded score component samples/);
});

test("independent score timelines retain measured groups and gaps without topology observations",()=>{
 const a=sample();a.result.startedAt=a.asOf;a.observations=[];
 a.scoreTimeline=[{group:"workers",points:[
  {at:"2026-09-09T00:00:05Z",components:{p1:{count:2,mean:0},p7:{count:2,mean:-3}}},
  {at:"2026-09-09T00:00:15Z",components:{p1:{count:2,mean:12},p7:{count:2,mean:-5}},breakBefore:true},
  {at:"2026-09-09T00:00:20Z",components:{p1:{count:0,mean:0},p7:{count:2,mean:-2}}},
 ]}];
 const charts=images.buildCharts(a),p1=charts.find(c=>c.id==='peer-score-p1');
 assert.deepEqual(p1.series.map(s=>s.name),['workers']);
 assert.deepEqual(p1.series[0].points,[{x:5,y:0},{x:15,y:12,breakBefore:true},{x:20,y:null}]);
 assert.deepEqual(charts.find(c=>c.id==='peer-score-p7').series[0].points.map(p=>p.y),[-3,-5,-2]);
 assert.equal(images.filterMetricGroups(images.groupCharts(charts),{category:'gossipsub',type:'scores',query:'P1'}).length,1);
});

test("score timelines are authoritative and use one origin across their groups",()=>{
 const a=sample();a.observations=[{at:a.asOf,groups:[{group:"old",layers:[],scoreComponents:{p1:{count:1,mean:999}}}]}];
 a.scoreTimeline=[];
 assert.deepEqual(images.buildCharts(a).find(c=>c.id==='peer-score-p1').series,[]);
 a.scoreTimeline=[
  {group:"later",points:[{at:"2026-09-09T00:00:10Z",components:{p1:{count:1,mean:8}}}]},
  {group:"earlier",points:[{at:"2026-09-09T00:00:05Z",components:{p1:{count:1,mean:4}}}]},
 ];
 let series=images.buildCharts(a).find(c=>c.id==='peer-score-p1').series;
 assert.deepEqual(series.map(s=>[s.name,s.points[0]]),[['earlier',{x:0,y:4}],['later',{x:5,y:8}]]);
 a.timeOrigin="2026-09-09T00:00:00Z";
 series=images.buildCharts(a).find(c=>c.id==='peer-score-p1').series;
 assert.deepEqual(series.map(s=>s.points[0].x),[5,10]);
});

test("score timelines preserve overall measurements when named groups only measure other components",()=>{
 const a=sample();a.scoreTimeline=[
  {group:"",points:[{at:a.asOf,components:{p1:{count:1,mean:12},p2:{count:1,mean:4}}}]},
  {group:"workers",points:[{at:a.asOf,components:{p2:{count:1,mean:0}}}]},
 ];
 const charts=images.buildCharts(a);
 assert.deepEqual(charts.find(c=>c.id==='peer-score-p1').series,[{name:'All peers',points:[{x:0,y:12}]}]);
 assert.deepEqual(charts.find(c=>c.id==='peer-score-p2').series,[{name:'workers',points:[{x:0,y:0}]}]);
});

test("score timelines reject invalid timestamps and malformed gap flags",()=>{
 for(const point of [
  {at:"invalid",components:{}},
  {at:sample().asOf,components:{},breakBefore:"yes"},
  {at:sample().asOf,components:[]},
 ]) assert.throws(()=>images.buildCharts({...sample(),scoreTimeline:[{group:'workers',points:[point]}]}),/invalid chart data/);
});

test("score components use overall measurements only when named groups lack that component",()=>{
 const a=sample();a.observations=[
  {at:a.asOf,groups:[
   {group:"",layers:[],scoreComponents:{p1:{count:2,mean:12},p2:{count:2,mean:4}}},
   {group:"workers",layers:[],scoreComponents:{p1:{count:0,mean:0},p2:{count:1,mean:0}}},
  ]},
  {at:"2026-09-09T00:00:05Z",groups:[{group:"",layers:[]},{group:"workers",layers:[]}]},
 ];
 let charts=images.buildCharts(a);
 const p1=charts.find(c=>c.id==='peer-score-p1');
 assert.deepEqual(p1.series.map(s=>s.name),['All peers']);
 assert.deepEqual(p1.series[0].points.map(p=>p.y),[12,null]);
 const p2=charts.find(c=>c.id==='peer-score-p2');
 assert.deepEqual(p2.series.map(s=>s.name),['workers']);
 assert.deepEqual(p2.series[0].points.map(p=>p.y),[0,null]);
 a.observations[0].groups[1].scoreComponents.p1={count:1,mean:-3};
 charts=images.buildCharts(a);
 assert.deepEqual(charts.find(c=>c.id==='peer-score-p1').series.map(s=>s.name),['workers']);
 assert.equal(charts.find(c=>c.id==='peer-score-p1').series[0].points[0].y,-3);
});

test("missing score components stay searchable without turning missing or empty samples into zero",()=>{
 for (const components of [undefined,{p1:{count:0,mean:0}}]) {
  const a=sample();a.observations=[{at:a.asOf,groups:[{group:"workers",layers:[],scoreMean:5,scoreComponents:components}]}];
  const charts=images.buildCharts(a);
  const componentsOnly=charts.filter(c=>c.id.startsWith('peer-score-'));
  assert.equal(componentsOnly.length,10);
  assert.ok(componentsOnly.every(c=>c.series.length===0));
  const matches=images.filterMetricGroups(images.groupCharts(charts),{category:'gossipsub',type:'scores',query:'P1'});
  assert.equal(matches.length,1);
  assert.equal(matches[0].id,'peer-score-p1');
 }
 const a=sample();a.observations=[{at:a.asOf,groups:[{group:"workers",layers:[],scoreComponents:{p1:{count:1,mean:0}}}]}];
 const measured=images.buildCharts(a).find(c=>c.id==='peer-score-p1');
 assert.equal(measured.series[0].points[0].y,0);
 assert.doesNotMatch(images.chartSVG(measured),/No recorded score component samples/);
});

for (const outcome of ['unchanged', 'changed', 'failed']) {
  test(`saved analysis stays visible while hashes are checked: ${outcome}`, async () => {
    let poll, reads = 0, renders = 0;
    const requests = [];
    const { ui, element } = fixture(async (url, options) => {
      requests.push(url);
      if (url.includes('/result?')) {
        const data = artifact('run');
        if (url.includes('jobId=new-job')) {
          data.analysisId = 'new-job';
          data.result.name = 'Updated run';
        }
        return data;
      }
      if (options.method === 'POST') return job('run', 'running', { id: 'check-job', phase: 'checking-sources', savedAnalysisId: 'run-job' });
      if (++reads === 1) return job('run', 'completed', { stale: true });
      return new Promise(resolve => { poll = resolve; });
    }, async () => { renders++; return png; });
    const work = ui.open('run');
    await settle(() => poll);
    assert.match(element('resultImagesGrid').innerHTML, /graph-node_count/);
    assert.match(element('resultImagesStatus').textContent, /Showing saved analysis.*Comparing source content hashes/);
    assert.match(element('resultImagesDate').textContent, /Saved analysis; checking for updates/);
    assert.equal(element('downloadResultAnalysis').hidden, false);
    assert.match(element('downloadResultAnalysis').href, /jobId=run-job&saved=1$/);
    assert.equal(element('refreshResultImages').disabled, true);
    assert.equal(element('resultImagesProgress').hidden, false);
    const before = renders;
    element('resultMetricSearch').value = 'node';
    element('resultMetricSearch').listeners.input();
    if (outcome === 'unchanged') poll(job('run', 'completed', { reused: true }));
    else if (outcome === 'changed') poll(job('run', 'completed', { id: 'new-job' }));
    else poll(job('run', 'failed', { id: 'check-job', error: 'Archive is unavailable' }));
    await work;
    assert.equal(element('refreshResultImages').disabled, false);
    assert.equal(element('resultImagesProgress').hidden, true);
    if (outcome === 'unchanged') {
      assert.equal(renders, before, 'unchanged hashes re-rendered all PNGs');
      assert.equal(requests.filter(url => url.includes('/result?')).length, 1);
      assert.equal(element('resultMetricSearch').value, 'node');
      assert.match(element('resultImagesDate').textContent, /Source unchanged/);
      assert.doesNotMatch(element('resultImagesDate').textContent, /checking for updates/);
    } else if (outcome === 'changed') {
      assert.ok(renders > before);
      assert.equal(element('resultImagesName').textContent, 'Updated run');
      assert.match(element('downloadResultAnalysis').href, /jobId=new-job$/);
    } else {
      assert.equal(renders, before);
      assert.match(element('resultImagesGrid').innerHTML, /graph-node_count/);
      assert.match(element('resultImagesStatus').textContent, /Showing saved analysis.*Archive is unavailable/);
      assert.equal(element('retryResultImages').hidden, false);
      assert.match(element('resultImagesDate').textContent, /update not confirmed/);
    }
    element('resultImagesDialog').close();
  });
}

test('reopening a running verification loads its saved result without submitting again', async () => {
  let poll, reads = 0, posts = 0;
  const { ui, element } = fixture(async (url, options) => {
    if (url.includes('/result?')) {
      assert.match(url, /jobId=run-job&saved=1$/);
      return artifact('run');
    }
    if (options.method === 'POST') posts++;
    if (++reads === 1) return job('run', 'running', { id: 'checking-job', savedAnalysisId: 'run-job', phase: 'checking-sources' });
    return new Promise(resolve => { poll = resolve; });
  });
  const work = ui.open('run');
  await settle(() => poll);
  assert.match(element('resultImagesGrid').innerHTML, /graph-node_count/);
  assert.match(element('resultImagesStatus').textContent, /Comparing source content hashes/);
  assert.equal(posts, 0);
  element('resultImagesDialog').close();
  poll(job('run', 'completed', { reused: true }));
  await work;
  assert.equal(element('resultImagesGrid').innerHTML, '');
  assert.equal(element('resultImagesDialog').open, false);
});

test('batch mean summary and charts remain available during source verification', async (t) => {
  let poll, reads = 0;
  const runs = [sample('first'), sample('second')];
  for (const run of runs) run.result.batchId = 'batch';
  const data = { version: 1, analysisId: 'saved-batch', batchId: 'batch', aggregation: 'equal-run-mean-v1',
    asOf: sample().asOf, expectedRuns: 2, missingRuns: 0, excluded: [], runs,
    summary: { 'metrics.averageLatencyMs': { average: 15, deviation: 0, count: 2 } } };
  const completed = { id: 'saved-batch', batchId: 'batch', state: 'completed', analysisVersion: 6 };
  const { ui, element } = fixture(async (url, options) => {
    if (url.includes('/result?')) return data;
    if (options.method === 'POST') return { ...completed, id: 'checking-batch', state: 'running', phase: 'checking-sources', totalRuns: 2, savedAnalysisId: completed.id };
    if (++reads === 1) return { ...completed, state: 'idle', stale: true };
    return new Promise(resolve => { poll = resolve; });
  });
  const work = ui.openBatch('batch');
  t.after(async () => {
    element('resultImagesDialog').close();
    poll?.({ ...completed, reused: true });
    await work;
  });
  await settle(() => poll);
  assert.equal(element('batchAnalysisSummary').hidden, false);
  assert.match(element('batchAnalysisSummary').innerHTML, /15/);
  assert.match(element('resultImagesGrid').innerHTML, /graph-node_count/);
  assert.match(element('resultImagesStatus').textContent, /Showing saved analysis.*Comparing source content hashes/);
  assert.match(element('downloadResultAnalysis').href, /batch-analysis-jobs\/batch\/result\?jobId=saved-batch&saved=1$/);
  poll({ ...completed, reused: true });
  await work;
  assert.match(element('resultImagesDate').textContent, /Source unchanged/);
  element('resultImagesDialog').close();
});

test('manual reanalysis keeps existing charts through a slow status request', async () => {
  let hold = false, release;
  const { ui, element } = fixture(async (url) => {
    if (hold && !url.includes('/result?')) return new Promise(resolve => { release = resolve; });
    return completedAPI(url);
  });
  await ui.open('run');
  const grid = element('resultImagesGrid').innerHTML;
  const bundle = element('downloadAllResultImages').href;
  hold = true;
  const refresh = ui.open('run', { refresh: true });
  assert.equal(element('resultImagesGrid').innerHTML, grid);
  assert.equal(element('downloadAllResultImages').href, bundle);
  await settle(() => release);
  element('resultImagesDialog').close();
  release(job());
  await refresh;
  assert.equal(element('resultImagesGrid').innerHTML, '');
});

test('missing saved artifacts do not stop source checking and current analysis', async () => {
  let posts = 0;
  const { ui, element } = fixture(async (url, options) => {
    if (url.includes('&saved=1')) throw Object.assign(new Error('Saved file unavailable'), { status: 404 });
    if (url.includes('/result?')) return { ...artifact('run'), analysisId: 'new-job' };
    if (options.method === 'POST') { posts++; return job('run', 'completed', { id: 'new-job' }); }
    return job('run', 'completed', { stale: true });
  });
  await ui.open('run');
  assert.equal(posts, 1);
  assert.match(element('resultImagesStatus').textContent, /images ready/);
  assert.match(element('downloadResultAnalysis').href, /jobId=new-job$/);
  element('resultImagesDialog').close();
});

test('image ZIP names preserve the original Run suffix and safely prefix the experiment name',()=>{
 assert.equal(images.imageZIPFilename('한글 ER 실험','run-123'),'[한글 ER 실험]-run-123-images.zip');
 assert.equal(images.imageZIPFilename('a/b\\c:*?"<>|\n','batch-batch-mean'),'[a_b_c________]-batch-batch-mean-images.zip');
 assert.equal(images.imageZIPFilename('...','run-123'),'[run-123]-run-123-images.zip');
 assert.match(images.imageZIPFilename('한'.repeat(10000),'run'),/^\[한{32}\]-run-images.zip$/);
});

test('unknown analysis admission refreshes status before allowing an explicit new retry',async()=>{
  let reads=0,posts=0;
  const {ui,element}=fixture(async(url,options)=>{
    if(url.includes('/result?'))return {...artifact('run'),analysisId:'finished'};
    if(options.method==='POST'){
      posts++;
      assert.equal(options.headers['Content-Type'],'application/json');
      assert.deepEqual(JSON.parse(options.body),{expectedAnalysis:{id:posts===1?'failed-a':'failed-b',state:'failed'}});
      if(posts===1)throw Object.assign(Error('job changed'),{status:409,code:'analysis-attempt-changed'});
      return job('run','completed',{id:'finished'});
    }
    return job('run','failed',{id:++reads===1?'failed-a':'failed-b'});
  });
  await ui.open('run',{retry:true});
  assert.equal(posts,1);assert.match(element('resultImagesStatus').textContent,/outcome unknown/);
  assert.equal(element('retryResultImages').textContent,'Refresh status');
  element('retryResultImages').listeners.click();
  await settle(()=>element('retryResultImages').textContent==='Retry'&&/Analysis failed/.test(element('resultImagesStatus').textContent));
  assert.equal(posts,1,'status refresh must not start another analysis');
  element('retryResultImages').listeners.click();
  await settle(()=>/images ready/.test(element('resultImagesStatus').textContent));
  assert.equal(posts,2);
});

test('Run and batch analysis starts and forced refresh bind the observed job ID and state',async()=>{
  for(const isBatch of [false,true])for(const refresh of [false,true]){
    let posts=0;
    const observed={id:refresh?'failed-observed':'',state:refresh?'failed':'idle'};
    const f=fixture(async(url,options)=>{
      if(options.method==='POST'){
        posts++;assert.equal(options.headers['Content-Type'],'application/json');
        assert.deepEqual(JSON.parse(options.body),{expectedAnalysis:observed});
        assert.equal(url.includes('?refresh=1'),refresh);
        assert.equal(url.includes('/batch-analysis-jobs/'),isBatch);
        throw Object.assign(Error('attempt changed'),{status:409,code:'analysis-attempt-changed'});
      }
      return {...job('run',observed.state,{id:observed.id}),...(isBatch?{batchId:'run'}:{})};
    });
    await f.ui.open('run',{isBatch,refresh});
    assert.equal(posts,1);assert.match(f.element('resultImagesStatus').textContent,/outcome unknown/);
  }
});

function groupedResult(id = "run") {
  const a = artifact(id), at = a.asOf;
  a.analysisVersion = 12;
  a.result.startedAt = at;
  a.metrics.peerGroups = [
    { group: "A", metrics: { latencySamples: 1, averageLatencyMs: 7, p95LatencyMs: 7, published: 0, delivered: 1,
      bandwidth: { samples: 1, sentBytes: 16, receivedBytes: 64 },
      gossipsubControl: [{ direction: "send", controlType: "ihave", messageIds: 3, rpcs: 2 }] } },
    { group: "B", metrics: { published: 1, delivered: 0 } },
    { group: "", metrics: { duplicates: 1 } },
  ];
  const row = (group, ready, diameter) => ({ group, ready, scoreMean: ready,
    layers: [{ protocol: "gossipsub", nodes: ready, averageDegree: 2, metrics: { diameter } }] });
  a.observations = [{ at, groups: [row("", 9, 8), row("A", 3, 1), row("B", 6, 5)] }];
  a.scoreTimeline = [row("", 9), row("A", 3), row("B", 6)].map(g => ({
    group: g.group, points: [{ at, components: { p1: { mean: g.ready, count: 1 } } }],
  }));
  a.groupSeries = [
    { group: "A", members: ["receiver"], timeline: [{ at, publish: 0, deliver: 1, duplicate: 0 }], binSeconds: 1,
      controls: [{ at, values: { send_ihave: 2 } }], controlBinSeconds: 5, bandwidthBinSeconds: 1,
      bandwidthTimeline: [{ at, sentBytes: 16, receivedBytes: 64 }],
      degreeDistribution: [{ x: 2, y: 1 }], summary: { diameter: { average: 1 } },
      messageDuplicates: { 0: [{ x: 2, y: 1 }] } },
    { group: "B", members: ["relay", "another"], timeline: [{ at, publish: 1, deliver: 0 }], binSeconds: 1 },
    { group: "" },
  ];
  a.research = {
    degreeDistribution: [{ x: 10, y: 1 }], controls: [{ at, values: { send_ihave: 99 } }],
    messages: [{ id: "message", topic: "topic", publisher: "sender", at, nodes: [
      { id: "relay", parent: "sender", seconds: .2, hop: 1, source: "eager" },
      { id: "receiver", parent: "relay", seconds: .8, hop: 2, source: "lazy" },
      { id: "another", parent: "sender", seconds: .1, hop: 1, source: "eager" },
    ], duplicateTimeline: [{ x: 2, y: 20 }] }],
    receiverGroups: [{ group: "A", messageCount: 1, eligiblePopulation: 2,
      latencyCDF: [{ x: 7, y: 1 }], latencyHistogram: [{ x: 7, y: 1 }], propagationCDF: [{ x: .8, y: .5 }],
      overview: { messageSeries: {}, originCounts: { eager: 0, lazy: 1, unknown: 0 }, receiversTime: [], receiversHop: [] },
      summary: { reachability: { average: .5 } } }],
  };
  return a;
}

test("saved peer groups use local events and preserve receiver paths across groups", () => {
  const R = require("./static/research-charts.js"), F = require("./static/research-files.js");
  const a = groupedResult(), before = JSON.stringify(a);
  const selected = R.selectPeerGroup(a, "A");
  const charts = images.buildCharts(selected);
  const chart = id => charts.find(c => c.id === id);
  const first = (id, i = 0) => chart(id).series[i].points[0].y;
  assert.equal(first("graph-diameter-gossipsub"), 1);
  assert.equal(first("peer-lifecycle"), 3);
  assert.equal(first("peer-score-p1"), 3);
  assert.equal(first("message-activity"), 0);
  assert.equal(first("message-activity", 1), 1);
  assert.equal(first("gossipsub-control"), 2);
  assert.equal(first("control-raw"), .4);
  assert.equal(first("p2p-throughput"), .128);
  assert.equal(first("research-propagationCDF"), .5);
  assert.equal(first("origin-estimates", 0), 0);
  assert.equal(chart("latency-cdf").series.length, 1);
  assert.equal(chart("latency-cdf").series[0].points.at(-1).x, 7);
  assert.equal(R.value(selected, "diameter"), 1);
  assert.equal(R.value(selected, "reachability"), .5);
  assert.equal(R.value(selected, "bandwidth_sent"), 16);
  assert.match(F.chartCSV(chart("message-activity")), /"peer_group".*"Group: A"/s);
  const detail = R.messageCharts(a, 0, "A");
  assert.deepEqual(detail[1].series[0].points, [{ x: 2, y: 1 }]);
  assert.deepEqual(detail[2].series[0].points, [{ x: 2, y: 1 }]);
  assert.deepEqual(detail[3].tree.nodes.map(n => [n.id, !!n.pathContext]), [["receiver", false], ["relay", true]]);
  const rows = F.chartCSV(detail[3]).trimEnd().split("\r\n");
  assert.equal(rows.length, 3);
  assert.match(rows[0], /^"node_id",.*"peer_group","path_context"$/);
  assert.match(rows[1], /^"receiver","relay",.*"Group: A","false"$/);
  assert.match(rows[2], /^"relay","sender",.*"Group: A","true"$/);
  assert.equal(F.chartCSV({ tree: { nodes: [] }, peerGroup: "A" }), rows[0] + "\r\n");
  assert.equal(JSON.stringify(a), before);
  assert.equal(R.selectPeerGroup(a, null), a);
  assert.equal(R.selectPeerGroup(a, "absent"), null);
});

test("unavailable receiver, graph and score evidence never falls back to Run totals", () => {
  const R = require("./static/research-charts.js");
  const a = groupedResult();
  const unknown = images.buildCharts(R.selectPeerGroup(a, ""));
  function measured(charts, id) {
    return charts.find(c => c.id === id)?.series.some(s => s.points.some(p => Number.isFinite(p.y))) || false;
  }
  for (const id of ["peer-lifecycle", "peer-score-p1", "graph-diameter-gossipsub", "control-totals-entries", "research-propagationCDF", "origin-estimates"])
    assert.equal(measured(unknown, id), false, id);
  const sender = images.buildCharts(R.selectPeerGroup(a, "B"));
  assert.equal(measured(sender, "message-activity"), true);
  assert.equal(measured(sender, "latency-cdf"), false);
  assert.equal(measured(sender, "origin-estimates"), false);
  assert.equal(measured(sender, "degree-probability"), false);
  assert.equal(R.selectPeerGroup(sample(), ""), null);
});

test("batch groups exclude absent runs, keep contributing counts and include observed zeros", () => {
  const B = require("./static/batch-analysis.js");
  const runs = [groupedResult("first"), groupedResult("second"), sample("legacy")];
  for (const run of runs) run.result.batchId = "batch";
  runs[1].groupSeries[0].timeline[0].deliver = 0;
  const summary = { "metrics.reachability": { count: 1, average: .5, deviation: null } };
  const original = { version: 1, batchId: "batch", aggregation: "equal-run-mean-v1", expectedRuns: 3, runs,
    summary: { "metrics.reachability": { count: 3, average: .9 } }, groupSummaries: [{ group: "A", summary }] };
  const view = B.selectPeerGroup(original, "A");
  assert.deepEqual(view.absentRunIds, ["legacy"]);
  assert.deepEqual(view.summary, summary);
  const charts = B.build(view, images.buildCharts);
  const delivered = charts.find(c => c.id === "message-activity").series[1].points[0];
  assert.equal(delivered.y, .5);
  assert.equal(delivered.n, 2);
  assert.ok(Math.abs(delivered.error - Math.SQRT1_2) < 1e-14);
  const ratio = charts.find(c => c.id === "summary-metrics-reachability").series[0].points[0];
  assert.equal(ratio.n, 1);
  assert.equal(ratio.y, .5);
  assert.match(B.summaryCSV(view.summary, view.peerGroup), /"peer_group".*"Group: A"/s);
  assert.equal(B.selectPeerGroup(original, "missing"), null);
  assert.equal(original.runs.length, 3);
});

test("changing the saved group reuses the displayed artifact, retains filters and replaces only image exports", async () => {
  const a = groupedResult();
  a.metrics.measurementIncomplete = true;
  a.metrics.peerGroups[0].metrics.measurementIncomplete = true;
  a.groupSeries.push({ group: 'unsafe/"><text>' });
  let requests = 0, lastSVG;
  const { ui, element } = fixture(async path => {
    requests++;
    return path.includes("/result?") ? a : job();
  }, async svg => { lastSVG = svg; return png; });
  await ui.open("run");
  const input = element("resultPeerGroup"), zip = element("downloadAllResultImages");
  assert.equal(element("resultPeerScope").hidden, false);
  const evidence = element("resultPeerCoverage");
  assert.match(evidence.textContent, /Incomplete evidence/);
  assert.ok(!input.innerHTML.includes("<text>"));
  const href = element("downloadResultAnalysis").href;
  element("resultMetricSearch").value = "latency";
  input.value = "g:A";
  input.listeners.change();
  await settle(() => !zip.hidden);
  assert.match(zip.download, /Group_ A.*-group-2-images.zip/);
  assert.match(lastSVG, /Group: A/);
  assert.match(evidence.textContent, /Incomplete evidence/);
  assert.equal(element("resultMetricSearch").value, "latency");
  assert.equal(element("downloadResultAnalysis").href, href);
  assert.equal(requests, 2);
  input.value = "g:B";
  input.listeners.change();
  assert.doesNotMatch(evidence.textContent, /Incomplete evidence/);
  input.value = "";
  input.listeners.change();
  await settle(() => !zip.hidden);
  assert.doesNotMatch(zip.download, /-group-/);
  assert.match(evidence.textContent, /Incomplete evidence/);
  assert.equal(requests, 2);
  ui.remove("run");
});

test("batch observation warnings count only included runs for the selected group", async () => {
  const runs = [groupedResult("one"), groupedResult("two"), sample("three")];
  for (const a of runs) a.result.batchId = "batch";
  runs[0].metrics.peerGroups[0].metrics.measurementIncomplete = true;
  runs[0].metrics.measurementIncomplete = runs[2].metrics.measurementIncomplete = true;
  const data = { version: 1, aggregation: "equal-run-mean-v1", analysisId: "id", batchId: "batch",
    expectedRuns: 3, missingRuns: 0, excluded: [], runs, summary: {},
    reliability: { attempts: 3, failed: 0, canceled: 0, interrupted: 0, retries: 0, failedAttemptRate: 0 } };
  const { ui, element } = fixture(async path => path.includes("/result?") ? data
    : { batchId: "batch", id: "id", analysisVersion: 12, state: "completed" }, async () => png);
  await ui.openBatch("batch");
  const input = element("resultPeerGroup"), evidence = element("resultPeerCoverage");
  assert.match(evidence.textContent, /Incomplete evidence in 2 of 3 runs/);
  input.value = "g:A";
  input.listeners.change();
  assert.match(evidence.textContent, /Incomplete evidence in 1 of 2 runs/);
  assert.match(element("batchAnalysisSummary").innerHTML, /Entire batch · 3 started attempts/);
  input.value = "g:B";
  input.listeners.change();
  assert.doesNotMatch(evidence.textContent, /Incomplete evidence/);
  ui.remove("batch");
});
