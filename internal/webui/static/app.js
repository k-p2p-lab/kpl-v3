const $ = (selector) => document.querySelector(selector);
const state = {
  snapshot: null, stream: null, streamSnapshot: null, streamPageHidden: false, reconnectTimer: null, snapshotRenderTimer: null,
  streamWatchdogTimer: null, streamAuthAbort: null, streamFailures: 0,
  metricRunID: "", metricGroup: null,
  savedResults: null, resultsLoading: false, resultsError: "",
  resultQuery: "", resultStatus: "all",
  agentSettingsID: null, agentSettingsSaving: false, agentsRefreshing: false,
  resultsRefreshTimer: null, resultsRefreshPending: false, runStates: null,
  resultsStorageRevision: null, resultsLoadedStorageRevision: null,
  scenarioQuery: "", scenarioActionScope: "editor",
  savedScenarios: null, scenariosLoading: false, scenariosError: "", scenarioActionError: "",
  selectedScenarioId: null, scenarioLoadingId: null, scenarioSaving: false, scenarioImporting: null, scenarioImportBatch: null,
  scenarioValidating: false, scenarioValidation: null, scenarioValidationVersion: 0,
  scenarioDeletingId: null, pendingScenarioDeleteId: null, scenarioLoadVersion: 0, scenarioSubmitting: false, scenarioEditorVersion: 0,
  agentNumbers: loadAgentNumbers(),
  pendingStops: new Set(), pendingResumes: new Set(), pendingAppends: new Set(), deletedResultIDs: new Set(),
  pendingDelete: null, deletingResultId: null, loginRedirecting: false,
  pendingResultBulk: null, resultBulkBusy: false,
  topology: {
    enabled: false, loading: false,
    layout: {},
    filters: { transport: false, kademlia: false, gossipsub: false, topic: "" },
    selected: null, hovered: null, graph: null,
    camera: { x: 0, y: 0, scale: 1 }, autoFit: true, drag: null,
    motion: { enabled: true, reduced: false, overridden: false, frame: null, lastFrame: 0 },
  },
};

const defaultScenario = `version: 1
name: gossip-smoke
seed: 42
phases:
  - name: boot nodes
    action: join
    group: boot
    role: boot
    count: 2
    interval:
      model: fixed
      value: 300ms
    node:
      topics: [kpl/default]

  - name: boot barrier
    action: wait-ready
    group: boot
    readyRatio: 1
    timeout: 45s

  - name: worker nodes
    action: join
    group: worker
    role: worker
    count: 12
    interval:
      model: exponential
      mean: 250ms
    lifetime:
      model: pareto
      xm: 45s
      alpha: 2.5
      max: 3m
    node:
      topics: [kpl/default]
      d: 6
      dLow: 4
      dHigh: 12
      dOut: 2
      dLazy: 6
      heartbeat: 1s

  - name: mesh barrier
    action: wait-ready
    group: worker
    readyRatio: 0.9
    timeout: 60s

  - name: publish sample
    action: publish
    group: worker
    count: 10
    payloadSize: 1024
    deliveryWindow: 10s
    interval:
      model: fixed
      value: 1s

  - name: settle
    action: wait
    duration: 15s

  - name: cleanup
    action: stop-all
`;

function escapeHTML(value) {
  return String(value ?? "").replace(/[&<>'"]/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "'": "&#39;", '"': "&quot;" })[char]);
}

// Preserve text selection, focus and layout when a snapshot has no visible changes.
const renderedHTML = new WeakMap();

function setText(element, value) {
  const text = String(value ?? "");
  if (element.textContent !== text) element.textContent = text;
}

function setHTML(element, markup) {
  if (renderedHTML.get(element) === markup) return;
  element.innerHTML = markup;
  renderedHTML.set(element, markup);
}

const measurementHelp = "Each publication uses its configured deliveryWindow. Only mature publications and sessions subscribed throughout that window enter the main ratio. Ranges are logical bounds from missing evidence, not confidence intervals. Starting delivery and coverage are conditional on the known starting cohort. Sessions with unproved publication-time availability are outside that cohort; see observation quality for counts. Publications without the required measurement evidence are excluded.";

function loadAgentNumbers() {
  const numbers = new Map();
  const used = new Set();
  try {
    const saved = JSON.parse(localStorage.getItem("kpl-agent-numbers-v1") || "[]");
    if (!Array.isArray(saved)) return numbers;
    for (const entry of saved) {
      if (!Array.isArray(entry) || entry.length !== 2) continue;
      const [id, number] = entry;
      if (typeof id !== "string" || !id || !Number.isSafeInteger(number) || number < 1 || number >= 1000000 || numbers.has(id) || used.has(number)) continue;
      numbers.set(id, number);
      used.add(number);
    }
  } catch { /* Keep numbers stable in memory when browser storage is unavailable. */ }
  return numbers;
}

function rememberAgents(ids) {
  let next = 1;
  for (const number of state.agentNumbers.values()) next = Math.max(next, number + 1);
  let changed = false;
  for (const id of [...new Set(ids.filter((id) => typeof id === "string" && id))].sort()) {
    if (state.agentNumbers.has(id)) continue;
    state.agentNumbers.set(id, next++);
    changed = true;
  }
  if (changed) {
    try { localStorage.setItem("kpl-agent-numbers-v1", JSON.stringify([...state.agentNumbers])); }
    catch { /* The current page retains its mapping without persistent storage. */ }
  }
}

function agentNumber(id) {
  return state.agentNumbers.get(id) || "?";
}

function agentLabel(id) {
  return `Agent ${agentNumber(id)}`;
}

function serviceAgentLabel(row) {
  if (!row.nodeId) return "";
  return (state.snapshot?.agents || [])
    .filter(agent => (agent.host?.nodeId || agent.labels?.swarmNodeId) === row.nodeId)
    .sort((a, b) => agentNumber(a.id) - agentNumber(b.id))
    .map(agent => agentLabel(agent.id)).join(", ");
}

function queueWorkerLabel(item) {
  return item.workerAgentId ? agentLabel(item.workerAgentId) : item.worker;
}

function isTopologyPeer(node) {
  return node.state !== "stopping" && node.state !== "stopped" && node.state !== "failed";
}

function peerPopulation(nodes) {
  const counts = { total: 0, ready: 0, starting: 0, other: 0 };
  for (const node of nodes) {
    if (!isTopologyPeer(node)) continue;
    counts.total++;
    if (node.state === "ready") counts.ready++;
    else if (node.state === "starting") counts.starting++;
    else counts.other++;
  }
  return counts;
}

function peerPopulationLabel(counts) {
  return `${formatNumber(counts.total)} Peers · ${formatNumber(counts.ready)} ready · ${formatNumber(counts.starting)} starting`
    + (counts.other ? ` · ${formatNumber(counts.other)} other` : "");
}

function topologyData(nodes, edges, agents = []) {
  const disabled = new Set(agents.filter(agent => agent.disabled).map(agent => agent.id));
  const visibleNodes = nodes.filter(node => isTopologyPeer(node) && !disabled.has(node.agentId));
  const ids = new Set(visibleNodes.map((node) => node.id));
  return { nodes: visibleNodes, edges: edges.filter((edge) => ids.has(edge.source) && ids.has(edge.target)) };
}

function topologyProtocol(edge) {
  return edge.protocol === "kademlia" || edge.protocol === "gossipsub" ? edge.protocol : "transport";
}

function filterTopologyEdges(nodes, edges, filters) {
  const visible = topologyData(nodes, edges);
  const merged = new Map();
  for (const edge of visible.edges) {
    const protocol = topologyProtocol(edge);
    if (!filters[protocol] || edge.source === edge.target) continue;
    if (protocol === "gossipsub" && filters.topic && edge.topic !== filters.topic) continue;
    const [source, target] = [edge.source, edge.target].sort();
    const key = JSON.stringify([protocol, source, target]);
    if (!merged.has(key)) merged.set(key, { source, target, protocol, topics: new Set(), reportedBy: new Set(), topicReports: new Map() });
    const connection = merged.get(key);
    if (edge.topic) {
      connection.topics.add(edge.topic);
      if (!connection.topicReports.has(edge.topic)) connection.topicReports.set(edge.topic, new Set());
      for (const id of edge.reportedBy || []) connection.topicReports.get(edge.topic).add(id);
    }
    for (const id of edge.reportedBy || []) connection.reportedBy.add(id);
  }
  return [...merged.values()].map((edge) => ({ ...edge, topics: [...edge.topics].sort(), reportedBy: [...edge.reportedBy].sort(), topicReports: Object.fromEntries([...edge.topicReports].map(([topic, ids]) => [topic, [...ids].sort()])) }));
}

function topologyReportSummary(edge, selectedID) {
  const describe = (ids) => ids.includes(edge.source) && ids.includes(edge.target) ? "Both endpoints reported"
    : ids.includes(selectedID) ? "Selected Peer reported" : ids.length ? "Remote Peer reported" : "Reporter not available";
  if (edge.protocol === "gossipsub" && edge.topics.length) {
    return edge.topics.map((topic) => `${topic}: ${describe(edge.topicReports?.[topic] || [])}`).join("; ");
  }
  return describe(edge.reportedBy);
}

function observedTopologyTopics(nodes, edges) {
  const topics = new Set();
  for (const node of nodes) for (const topic of Object.keys(node.meshPeers || {})) topics.add(topic);
  for (const edge of edges) if (edge.protocol === "gossipsub" && edge.topic) topics.add(edge.topic);
  return [...topics].sort();
}

function fitTopologyCamera(bounds, width, height) {
  const scale = Math.min(1.8, Math.max(0.01, Math.min((width - 48) / bounds.width, (height - 48) / bounds.height)));
  return { x: (width - bounds.width * scale) / 2, y: (height - bounds.height * scale) / 2, scale };
}

function formatNumber(value, digits = 0) {
  return new Intl.NumberFormat("en-US", { maximumFractionDigits: digits }).format(Number(value || 0));
}

function formatBytes(value) {
  let size = value;
  if (!Number.isFinite(size) || size <= 0) return "";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let unit = 0;
  while (size >= 1024 && unit < units.length - 1) {
    size /= 1024;
    unit++;
  }
  const digits = unit === 0 || size >= 100 ? 0 : size >= 10 ? 1 : 2;
  return `${formatNumber(size, digits)} ${units[unit]}`;
}

function ratioRange(available, lower, upper, unknown) {
  if (!available) return "N/A";
  const percentage = (value) => `${formatNumber(value * 100, 1)}%`;
  return unknown > 0 ? `${percentage(lower)}–${percentage(upper)}` : percentage(lower);
}

function formatBandwidthRate(value) {
  if (typeof value !== "number" || !Number.isFinite(value) || value < 0) return "N/A";
  const units = ["bit/s", "kbit/s", "Mbit/s", "Gbit/s", "Tbit/s", "Pbit/s"];
  let unit = 0;
  while (value >= 1000 && unit < units.length - 1) { value /= 1000; unit++; }
  return `${formatNumber(value, value >= 100 ? 0 : value >= 10 ? 1 : 2)} ${units[unit]}`;
}

function bandwidthMetricView(bandwidth) {
  const valid = value => typeof value === "number" && Number.isFinite(value) && value >= 0;
  const measured = valid(bandwidth?.sessions) && bandwidth.sessions > 0;
  const rates = bandwidth?.currentRates;
  const available = measured && rates?.available === true && valid(rates.sentBitsPerSecond) && valid(rates.receivedBitsPerSecond);
  const finalized = measured ? bandwidth.finalizedSessions || 0 : 0;
  const active = measured ? Math.max(0, bandwidth.sessions - finalized) : 0;
  const reporting = rates?.reportingSessions || 0, stale = rates?.staleSessions || 0;
  const at = measured ? new Date(bandwidth.latestAt) : null;
  const bytes = value => measured && valid(value) ? (value === 0 ? "0 B" : formatBytes(value)) : "N/A";
  return {
    send: available ? formatBandwidthRate(rates.sentBitsPerSecond) : "N/A",
    receive: available ? formatBandwidthRate(rates.receivedBitsPerSecond) : "N/A",
    sent: `Total sent: ${bytes(bandwidth?.sentBytes)}`,
    received: `Total received: ${bytes(bandwidth?.receivedBytes)}`,
    quality: !measured ? "N/A" : !available ? "Rate unavailable" : stale > 0 ? "Partial" : active === 0 ? "Finalized" : "Live",
    sessions: measured ? `${formatNumber(reporting)} / ${formatNumber(active)} active sessions fresh · ${formatNumber(finalized)} / ${formatNumber(bandwidth.sessions)} finalized${stale > 0 ? ` · ${formatNumber(stale)} stale / clock-skewed` : ""}` : "No bandwidth samples",
    sample: `Last sample: ${at && Number.isFinite(at.getTime()) ? at.toLocaleTimeString("en-US") : "N/A"}`,
    rejected: `Rejected samples: ${formatNumber(bandwidth?.rejectedSamples || 0)}`,
  };
}

function renderBandwidthMetrics(bandwidth, unavailable = false) {
  const view = bandwidthMetricView(bandwidth);
  if (unavailable) view.rejected = "Rejected samples: N/A";
  for (const [id, key] of Object.entries({bandwidthSendMetric:"send", bandwidthReceiveMetric:"receive", bandwidthSendTotal:"sent", bandwidthReceiveTotal:"received", bandwidthQualityMetric:"quality", bandwidthSessionsMetric:"sessions", bandwidthSampleMetric:"sample", bandwidthRejectedMetric:"rejected"})) {
    setText($(`#${id}`), view[key]);
  }
}

function sessionMetrics(metrics) {
  return metrics?.definition === "session-window-v1" ? metrics : {};
}

function deliveryMetricView(metrics, unavailable = false, grouped = false) {
  metrics = sessionMetrics(metrics);
  const n = (key) => unavailable ? "N/A" : formatNumber(metrics[key]);
  const compact = (key) => unavailable ? "N/A" : Number(metrics[key] || 0).toLocaleString("en-US", { notation: "compact", maximumFractionDigits: 1 });
  const windows = (metrics.deliveryWindows || []).join(", ") || (metrics.definition && !grouped ? "Awaiting publication" : "N/A");
  const coverageUpper = Number.isFinite(Number(metrics.stableCoverageUpperBound)) ? metrics.stableCoverageUpperBound : metrics.stableCoverage;
  return {
    label: "Continuous-session delivery",
    primary: ratioRange(metrics.deliveryRatioAvailable, metrics.reachability, metrics.deliveryRatioUpperBound, metrics.unknownDeliveries),
    primaryDetail: `On time: ${n("eligibleDeliveries")} / ${n("expectedDeliveries")} stable pairs`,
    progress: `Windows: ${windows}${grouped ? " · Published by this group" : ""} · Mature: ${n("finalizedPublications")} · Pending: ${n("pendingPublications")}`,
    initial: ratioRange(metrics.initialDeliveryRatioAvailable, metrics.initialDeliveryRatio, metrics.initialDeliveryRatioUpperBound, metrics.initialUnknownDeliveries),
    initialDetail: `On time: ${n("initialEligibleDeliveries")} / ${n("initialExpectedDeliveries")} known starting pairs`,
    coverage: ratioRange(metrics.stableCoverageAvailable, metrics.stableCoverage, coverageUpper, metrics.continuityUnknownPairs),
    coverageDetail: `Stable: ${n("expectedDeliveries")} / ${n("initialExpectedDeliveries")} known starting pairs · Departed: ${n("departedPairs")}`,
    observationSummary: `${compact("unknownDeliveries")} / ${compact("continuityUnknownPairs")} / ${compact("publicationAvailabilityUnknownPairs")}`,
    observation: `${metrics.measurementIncomplete ? "Incomplete evidence · " : ""}${n("unknownDeliveries")} receipt unknown · ${n("continuityUnknownPairs")} continuity unknown · ${n("publicationAvailabilityUnknownPairs")} start unknown`,
    outcomes: `Known missed: ${n("missedDeliveries")} · Observed late: ${n("lateDeliveries")}`,
    note: grouped ? "Windows include the group’s own publications and completed windows evaluated for its receivers. " + measurementHelp : measurementHelp,
  };
}

function relativeTime(value) {
  const time = new Date(value).getTime();
  const seconds = Math.max(0, Math.round((Date.now() - time) / 1000));
  if (seconds < 5) return "just now";
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  return new Date(value).toLocaleString("en-US", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit" });
}

function redirectToLogin(loginRequired = true) {
  if (state.loginRedirecting) return;
  state.loginRedirecting = true;
  state.stream?.close();
  clearTimeout(state.reconnectTimer);
  if (state.streamWatchdogTimer != null) clearTimeout(state.streamWatchdogTimer);
  state.streamAuthAbort?.abort();
  globalThis.location.replace(loginRequired ? "/login-required" : "/login");
}

async function logout() {
  const button = $("#logout");
  button.disabled = true;
  try {
    await api("/api/v1/auth/logout", { method: "POST" });
    redirectToLogin(false);
  } catch (error) {
    if (error.status !== 401) showToast(error.message);
  } finally {
    button.disabled = false;
  }
}

async function api(path, options = {}) {
  const {responseType, onDownloadProgress, ...fetchOptions} = options;
  const headers = new Headers(fetchOptions.headers || {});
  if (!["GET", "HEAD"].includes((options.method || "GET").toUpperCase())) headers.set("X-KPL-Request", "dashboard");
  const response = await fetch(path, { ...fetchOptions, headers, credentials: "same-origin" });
  if (response.status === 401) redirectToLogin();
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    const error = body && typeof body === "object" && !Array.isArray(body) ? body : {};
    const failure = new Error(error.error || response.statusText);
    failure.status = response.status;
    if (typeof error.code === "string") failure.code = error.code;
    if (typeof error.accepted === "boolean") failure.accepted = error.accepted;
    throw failure;
  }
  if (response.status === 204) return null;
  let body = response;
  if (onDownloadProgress && response.body) {
    // Fetch decodes compressed responses, so their wire length isn't a byte total here.
    const total = response.headers.has("Content-Encoding") ? 0 : Number(response.headers.get("Content-Length"));
    let received = 0;
    body = new Response(response.body.pipeThrough(new TransformStream({
      transform(chunk, stream) {
        if (chunk.byteLength) {
          received += chunk.byteLength;
          onDownloadProgress(received, total);
        }
        stream.enqueue(chunk);
      }
    })));
  }
  return responseType === "text" ? body.text() : body.json();
}

const scenarioRequestTimeoutMs = 30000;

function scenarioTimeoutError(kind) {
  const message = kind === "run"
    ? "Request timed out. The experiment may have been submitted. Check Experiment progress before trying again."
    : kind === "mutation"
      ? "Request timed out. The server may have completed this operation. Refresh the saved scenario list before trying again."
      : "Request timed out.";
  const error = new Error(message);
  error.name = "TimeoutError";
  return error;
}

async function scenarioRequest(path, options = {}, kind = "read") {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), scenarioRequestTimeoutMs);
  try {
    return await api(path, { ...options, signal: controller.signal });
  } catch (error) {
    if (error.name === "AbortError") throw scenarioTimeoutError(kind);
    throw error;
  } finally {
    clearTimeout(timeout);
  }
}

function setConnection(mode, label) {
  const element = $("#connectionState");
  const className = `connection-state ${mode}`;
  if (element.className !== className) element.className = className;
  setHTML(element, `<i></i>${escapeHTML(label)}`);
}

// Coalesce bursts of telemetry while keeping the latest snapshot available to controls.
function scheduleSnapshotRender(snapshot) {
  // Controls may optimistically edit runs; keep the stream's delta base intact.
  state.snapshot = { ...snapshot, experiments: (snapshot.experiments || []).map(run => ({ ...run })) };
  if (state.snapshotRenderTimer != null) return;
  state.snapshotRenderTimer = setTimeout(() => {
    state.snapshotRenderTimer = null;
    render(state.snapshot);
  }, 250);
}

function applySnapshotDelta(snapshot, patch) {
  if (!snapshot) throw new Error("Snapshot delta arrived before a full snapshot");
  const next = { ...snapshot };
  for (const key of ["generatedAt", "edges", "events", "metrics", "topology", "workQueue"]) {
    if (Object.hasOwn(patch, key)) next[key] = patch[key];
  }
  for (const key of ["agents", "nodes", "experiments"]) {
    if (!Object.hasOwn(patch, key)) continue;
    const change = patch[key];
    const items = new Map((snapshot[key] || []).map(item => [item.id, item]));
    for (const id of change.remove || []) items.delete(id);
    for (const item of change.upsert || []) items.set(item.id, item);
    if (change.order) {
      next[key] = change.order.map(id => {
        if (!items.has(id)) throw new Error("Incomplete snapshot delta");
        return items.get(id);
      });
    } else next[key] = [...items.values()];
  }
  return next;
}

function pauseStream() {
  const stream = state.stream;
  state.stream = null;
  state.streamSnapshot = null;
  stream?.close();
  clearTimeout(state.streamWatchdogTimer);
  state.streamWatchdogTimer = null;
  state.streamAuthAbort?.abort();
  state.streamAuthAbort = null;
  clearTimeout(state.reconnectTimer);
  state.reconnectTimer = null;
  clearTimeout(state.snapshotRenderTimer);
  state.snapshotRenderTimer = null;
}

const streamConnectTimeoutMs = 30000;
const streamIdleTimeoutMs = 45000;
const streamAuthTimeoutMs = 8000;

function connectStream() {
  if (state.loginRedirecting || state.streamPageHidden || document.hidden || state.stream) return;
  clearTimeout(state.reconnectTimer);
  state.reconnectTimer = null;
  state.streamSnapshot = null;
  const includeTopology = state.topology?.enabled === true;
  const stream = new EventSource(`/api/v1/stream?view=dashboard&topology=${includeTopology ? 1 : 0}`);
  state.stream = stream;
  let reconnecting = false;
  const reconnect = async () => {
    if (state.stream !== stream || reconnecting || state.loginRedirecting) return;
    if (document.hidden || state.streamPageHidden) { pauseStream(); return; }
    reconnecting = true;
    setConnection("offline", "Reconnecting");
    stream.close();
    clearTimeout(state.streamWatchdogTimer);
    state.streamWatchdogTimer = null;
    clearTimeout(state.reconnectTimer);
    // A slow/half-open session probe must not prevent the next SSE attempt.
    const controller = new AbortController();
    state.streamAuthAbort = controller;
    const timeout = setTimeout(() => controller.abort(), streamAuthTimeoutMs);
    try { await api("/api/v1/auth/session", { signal: controller.signal }); }
    catch (error) { if (error.status === 401) return; }
    finally {
      clearTimeout(timeout);
      if (state.streamAuthAbort === controller) state.streamAuthAbort = null;
    }
    if (state.stream === stream && !state.loginRedirecting) {
      state.stream = null;
      state.streamSnapshot = null;
      state.streamFailures = Math.min((state.streamFailures || 0) + 1, 5);
      const baseDelay = Math.min(30000, 2000 * 2 ** (state.streamFailures - 1));
      const delay = Math.min(30000, Math.round(baseDelay * (0.8 + Math.random() * 0.4)));
      if (!document.hidden && !state.streamPageHidden) state.reconnectTimer = setTimeout(connectStream, delay);
    }
  };
  const armWatchdog = (delay) => {
    clearTimeout(state.streamWatchdogTimer);
    state.streamWatchdogTimer = setTimeout(() => { void reconnect(); }, delay);
  };
  const markLive = () => {
    state.streamFailures = 0;
    armWatchdog(streamIdleTimeoutMs);
    setConnection("live", "Live");
  };
  const receive = (event, delta) => {
    if (state.stream !== stream || reconnecting) return;
    try {
      const data = JSON.parse(event.data);
      state.streamSnapshot = delta ? applySnapshotDelta(state.streamSnapshot, data) : data;
      if (includeTopology) {
        if (state.streamSnapshot.topology?.included === false) throw new Error("Topology baseline is missing");
        state.topology.loading = false;
      }
      scheduleSnapshotRender(state.streamSnapshot);
      markLive();
      if (!delta) globalThis.KPLRuntimeVersion?.refresh({force:true});
    } catch { void reconnect(); }
  };
  stream.addEventListener("snapshot", event => receive(event, false));
  stream.addEventListener("snapshot_delta", event => receive(event, true));
  stream.addEventListener("heartbeat", () => {
    if (state.stream !== stream || reconnecting) return;
    if (state.streamSnapshot) markLive();
    else armWatchdog(streamConnectTimeoutMs); // Server is preparing the first snapshot.
  });
  stream.onerror = reconnect;
  armWatchdog(streamConnectTimeoutMs);
}

function setupStreamLifecycle() {
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      pauseStream();
      setConnection("offline", "Paused");
    } else connectStream();
  });
  window.addEventListener("pagehide", () => {
    state.streamPageHidden = true;
    pauseStream();
  });
  window.addEventListener("pageshow", () => {
    state.streamPageHidden = false;
    connectStream();
  });
  window.addEventListener("online", () => {
    // Mobile network changes can leave a socket looking open but unusable.
    pauseStream();
    state.streamFailures = 0;
    connectStream();
  });
}

function isDashboardPanelHidden(id) {
  return $("#" + id)?.hidden === true;
}

function setupDashboardTabHandling() {
  document.addEventListener("dashboard:tab-change", (event) => {
    if (event.detail?.id !== "network") {
      state.topology.hovered = null;
      state.topology.drag = null;
      $("#topology")?.classList.remove("is-panning");
      stopTopologyMotion();
    } else if (state.snapshot) {
      renderTopology(state.snapshot.nodes || [], state.snapshot.edges || []);
    }
  });
}

// Use null for all Peers. The empty string is reserved for observations
// whose group is missing or conflicted, including in old partial logs.
function liveMetricScope(snapshot, nodes, all, graphIncluded) {
  const runID = all.runId || "";
  if (state.metricRunID !== runID) {
    state.metricRunID = runID;
    state.metricGroup = null;
  }
  const groups = (all.peerGroups || []).filter(row => typeof row.group === "string" && row.metrics?.runId === runID);
  const counts = (snapshot.topology?.peerGroups || []).filter(row => row.runId === runID);
  const names = new Set(groups.map(row => row.group));
  for (const row of counts) if (row.group) names.add(row.group);
  // While a new summary is in flight, retain the selection without replacing
  // its measurements with Run totals.
  const group = state.metricGroup;
  if (group !== null) names.add(group);
  const selector = $("#livePeerGroup");
  if (selector) {
    const options = [...names].sort().map(name =>
      `<option value="g:${escapeHTML(name)}">${escapeHTML(name || "Unknown group")}</option>`);
    setHTML(selector, '<option value="">All peers</option>' + options.join(""));
    const value = group === null ? "" : "g:" + group;
    if (selector.value !== value) selector.value = value;
    selector.disabled = names.size === 0;
    if (selector.parentElement) selector.parentElement.hidden = names.size === 0;
  }
  if (group === null) return {
    group, metrics: all, population: snapshot.topology || peerPopulation(nodes),
  };
  const members = nodes.filter(node => node.runId === runID && (node.group || "") === group);
  const population = counts.find(row => row.group === group) ||
    (graphIncluded || counts.length || snapshot.topology?.total === 0 ? peerPopulation(members) : null);
  return {
    group, metrics: groups.find(row => row.group === group)?.metrics, population,
    ids: new Set(members.map(node => node.id)),
  };
}

function selectLivePeerGroup(value) {
  state.metricGroup = value === "" ? null : value.slice(2);
  if (state.snapshot) render(state.snapshot);
}

function render(snapshot) {
  const agents = snapshot.agents || [];
  const graphIncluded = state.topology?.enabled !== false && !state.topology?.loading && snapshot.topology?.included !== false;
  const {nodes, edges} = graphIncluded ? topologyData(snapshot.nodes || [], snapshot.edges || [], agents) : {nodes: [], edges: []};
  const metricRun = (snapshot.experiments || []).find((run) => run.id === snapshot.metrics?.runId);
  // Snapshots retain final summaries; the carousel shows only a running run.
  const scope = liveMetricScope(snapshot, nodes, metricRun?.state === "running" ? snapshot.metrics : {}, graphIncluded);
  const metrics = scope.metrics || {};
  const unavailable = !scope.metrics;
  const count = value => unavailable ? "N/A" : formatNumber(value);
  const measurement = sessionMetrics(metrics);
  const metricIteration = metricRun?.repetitions > 1 ? ` · Run ${formatNumber(metricRun.iteration)} of ${formatNumber(metricRun.repetitions)}` : "";
  setText($("#messageMetricsScope"), state.metricRunID
    ? `Run metrics: ${metricRun?.name ? `${metricRun.name} · ` : ""}${state.metricRunID}${metricIteration}${scope.group === null ? "" : " · " + (scope.group || "Unknown group")}${unavailable ? " · No group measurements" : ""}`
    : "Run metrics: No run selected");
  rememberAgents([...agents.map((agent) => agent.id), ...nodes.map((node) => node.agentId), ...(snapshot.workQueue || []).map(item => item.workerAgentId)]);
  const online = agents.filter((agent) => agent.state === "online").length;
  const capacity = agents.filter((agent) => agent.state === "online" && !agent.disabled).reduce((sum, agent) => sum + Math.max(0, agent.capacity - agent.activeNodes), 0);
  const population = scope.population;
  const links = graphIncluded ? filterTopologyEdges(nodes, edges, {transport:true}) : [];
  // An internal link counts once. Each endpoint group sees a cross-group
  // link once, without changing the graph displayed in Network Overview.
  const linkCount = scope.ids ? links.filter(edge => scope.ids.has(edge.source) || scope.ids.has(edge.target)).length : links.length;
  const peerScope = $("#peerMetricScope");
  if (peerScope) setText(peerScope, scope.group === null ? "Cluster" : "Peer group");
  setText($("#agentMetric"), `${online} / ${agents.length}`);
  setText($("#capacityMetric"), `Available slots: ${formatNumber(capacity)}`);
  setText($("#peerMetric"), population ? formatNumber(population.ready) : "N/A");
  setText($("#peerPopulationMetric"), !population ? "Topology: N/A" : `Topology: ${formatNumber(population.total)} · Starting: ${formatNumber(population.starting)}`
    + (population.other ? ` · Other: ${formatNumber(population.other)}` : ""));
  setText($("#connectionMetric"), graphIncluded
    ? `Transport links: ${formatNumber(linkCount)}`
    : state.topology?.enabled === false ? "Transport links: N/A · Overview off" : "Transport links: N/A · Loading topology");
  setText($("#latencyMetric"), measurement.latencySamples > 0 ? `${formatNumber(measurement.p95LatencyMs, 1)} ms` : "N/A");
  setText($("#averageLatencyMetric"), measurement.latencySamples > 0 ? `Average: ${formatNumber(measurement.averageLatencyMs, 1)} ms · Samples: ${formatNumber(measurement.latencySamples)}` : "No eligible latency samples");
  const delivery = deliveryMetricView(metrics, unavailable, scope.group !== null);
  setText($("#reachLabel"), delivery.label);
  setText($("#reachMetric"), delivery.primary);
  setText($("#deliveryMetric"), delivery.primaryDetail);
  setText($("#measurementProgress"), delivery.progress);
  setText($("#initialReachMetric"), delivery.initial);
  setText($("#initialDeliveryMetric"), delivery.initialDetail);
  setText($("#coverageMetric"), delivery.coverage);
  setText($("#coverageDetail"), delivery.coverageDetail);
  setText($("#observationMetric"), delivery.observation);
  setText($("#observationSummaryMetric"), delivery.observationSummary);
  setText($("#outcomesMetric"), delivery.outcomes);
  setText($("#measurementNote"), delivery.note);
  setText($("#eventTotalsMetric"), `Published: ${count(metrics.published)} · Delivered: ${count(metrics.delivered)}`);
  setText($("#duplicateMetric"), measurement.duplicateSamples > 0 ? formatNumber(measurement.averageDuplicates, 2) : "N/A");
  setText($("#duplicateSamplesMetric"), `Eligible duplicates: ${count(measurement.eligibleDuplicates)} · Delivered pairs: ${count(measurement.duplicateSamples)}`);
  setText($("#duplicateTotalMetric"), `All duplicate events: ${count(metrics.duplicates)}`);
  renderBandwidthMetrics(metrics.bandwidth, unavailable);
  setText($("#updatedAt"), new Date(snapshot.generatedAt).toLocaleTimeString("en-US"));
  renderRuns(snapshot.experiments || []);
  renderAgents(agents);
  renderEvents(snapshot.events || []);
  renderTopology(nodes, edges);
}

function formatEstimateRemaining(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) return "Estimating…";
  if (seconds < 60) return "Less than 1 min remaining";
  const minutes = Math.ceil(seconds / 60);
  const days = Math.floor(minutes / 1440);
  const hours = Math.floor(minutes % 1440 / 60);
  const rest = minutes % 60;
  return `About ${[days ? `${days}d` : "", hours ? `${hours}h` : "", rest ? `${rest}m` : ""].filter(Boolean).join(" ")} remaining`;
}

function estimateFinishMarkup(value) {
  const formatted = formatResultTime(value);
  return formatted === "—" ? "Estimating…" : `<time datetime="${escapeHTML(value)}">${escapeHTML(formatted)}</time>`;
}

function estimateBasisLabel(timing) {
  return timing?.basis === "observed-runs"
    ? `Based on ${formatNumber(timing.observedRuns)} completed ${timing.observedRuns === 1 ? "run" : "runs"}`
    : "Scenario estimate";
}

function runTimingMarkup(run, stopping) {
  if (!isPendingRun(run)) return "";
  const timing = run.timing;
  const remaining = stopping ? "Stopping…" : timing?.overdue ? "Taking longer than estimated" : formatEstimateRemaining(timing?.remainingSeconds);
  return `<div class="run-timing${timing?.overdue ? " overdue" : ""}" title="Estimates include earlier queued tasks and update as phases finish. Analysis ahead can leave the finish time unavailable. Node startup, capacity and cleanup can also change the estimate.">
    <div><span>Est. finish</span><strong>${stopping ? "Stopping…" : estimateFinishMarkup(timing?.estimatedFinishAt)}</strong></div>
    <small>${escapeHTML(remaining)}${timing && !stopping ? ` · ${escapeHTML(estimateBasisLabel(timing))}` : ""}</small>
  </div>`;
}

function runStopKey(run) { const id=run.batchId || run.id; return run.executionId ? `${id}:${run.executionId}` : id; }

// Queue IDs are immutable FIFO slots. A batch's first run is an anchor, not
// necessarily the active iteration; append/retry slots can share a batch ID.
function queueExperimentDetails(item, canceling = false, runs = state.snapshot?.experiments || []) {
  const live = runs.filter(run => !state.deletedResultIDs?.has(run.id));
  const known = new Map((state.savedResults || []).filter(run => !state.deletedResultIDs?.has(run.id)).map(run => [run.id, run]));
  for (const run of live) known.set(run.id, run);
  const anchor = known.get(item.runId);
  if (!anchor) return {bodyHTML: '<p class="work-queue-detail-note">Experiment details will appear in the next update.</p>'};
  const sameExecution = run => anchor.batchId
    ? run.batchId === anchor.batchId && (run.executionId || "") === (anchor.executionId || "")
    : run.id === anchor.id;
  const members = currentBatchRuns(live.filter(sameExecution)).sort(batchIterationOrder);
  // A stop cancels later iterations before they ever start. Keep the final
  // running iteration's snapshot and diagnostics while its slot is retiring.
  const started = members.filter(member => member.startedAt && !String(member.startedAt).startsWith("0001-") && Number.isFinite(Date.parse(member.startedAt)));
  const run = members.find(member => member.state === "running") || members.find(isPendingRun) || started.at(-1) || members.at(-1) || anchor;
  const stopping = Boolean(canceling || run.stopRequested || state.pendingStops.has(runStopKey(run)));
  const progress = Math.max(0, Math.min(100, run.totalPhases ? Math.round((run.phase || 0) / run.totalPhases * 100) : 0));
  const phase = run.phaseName || (run.state === "queued" ? item.phase || "Waiting to start" : run.seed != null ? `seed ${run.seed}` : "");
  const batchMembers = currentBatchRuns([...known.values()].filter(member => anchor.batchId && member.batchId === anchor.batchId));
  const completed = batchMembers.filter(member => member.state === "completed").length;
  const timing = run.timing?.batchEstimatedFinishAt ? run.timing : batchMembers.find(member => isPendingRun(member) && member.timing?.batchEstimatedFinishAt)?.timing;
  const remaining = stopping ? "Stopping…" : timing?.batchOverdue ? "Delayed run · estimate may extend" : formatEstimateRemaining(timing?.batchRemainingSeconds);
  const repeated = run.repetitions > 1;
  const batchEstimate = repeated ? `<div class="run-timing${timing?.batchOverdue ? " overdue" : ""}" data-batch-estimate="${escapeHTML(anchor.batchId)}"><div><span>Group est. finish</span><strong>${stopping ? "Stopping…" : estimateFinishMarkup(timing?.batchEstimatedFinishAt)}</strong></div><small>${formatNumber(completed)} / ${formatNumber(run.repetitions)} completed · ${escapeHTML(remaining)}${timing && !stopping ? ` · ${escapeHTML(estimateBasisLabel(timing))}` : ""}</small></div>` : "";
  return {repeated, stopping, bodyHTML: `
    <div class="run-meta"><span>${repeated ? `Run ${formatNumber(run.iteration)} of ${formatNumber(run.repetitions)} · ` : ""}${escapeHTML(run.state)}${phase ? ` · ${escapeHTML(phase)}` : ""}</span></div>
    <div class="run-meta"><span>Jobs: ${formatNumber(run.activeJobs || 0)} active · ${formatNumber(run.completedJobs || 0)} completed · ${formatNumber(run.failedJobs || 0)} failed · ${formatNumber(run.canceledJobs || 0)} canceled</span></div>
    <div class="progress-track" role="progressbar" aria-label="Experiment phases" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${progress}"><i style="width:${progress}%"></i></div>
    ${runTimingMarkup(run, stopping)}${batchEstimate}${resultIntegrityMarkup(run)}
    ${run.error ? `<div class="run-meta run-error" role="alert"><span>${escapeHTML(run.error)}</span></div>` : ""}`,
    actionsHTML: resultDownloadLink(run) + runSourceSize(run)};
}

function renderRuns(runs) {
  runs = currentBatchRuns(runs.filter(run => !state.deletedResultIDs?.has(run.id)));
  const activeGroups = new Set(runs.filter(isPendingRun).map(runStopKey));
  for (const key of state.pendingStops) {
    if (!activeGroups.has(key)) state.pendingStops.delete(key);
  }
  const runStates = JSON.stringify(runs.map(run => [run.id, run.state]).sort((a, b) => String(a[0]).localeCompare(String(b[0]))));
  if (state.runStates !== null && state.runStates !== runStates) {
    clearTimeout(state.resultsRefreshTimer);
    state.resultsRefreshTimer = setTimeout(refreshSavedResults, 250);
  }
  state.runStates = runStates;
  const queue = state.snapshot?.workQueue || [];
  setText($("#runCount"), queue.length);
  globalThis.KPLWorkQueue?.update(queue, (item, canceling) => queueExperimentDetails(item, canceling, runs));
}

function isPendingRun(run) {
  return run.active || run.state === "running" || run.state === "queued";
}

async function requestRunStop(id) {
  const runs = state.snapshot?.experiments || [];
  const run = runs.find(item => item.id === id);
  if (!run) return;
  const key = runStopKey(run);
  if (state.pendingStops.has(key) || !runs.some(item => runStopKey(item) === key && isPendingRun(item))) return;
  state.pendingStops.add(key);
  renderRuns(runs);
  try {
    await api(`/api/v1/experiments/${encodeURIComponent(id)}/stop`, { method: "POST", headers: {"X-KPL-Execution": run.executionId || ""} });
    // Acceptance precedes job/container cleanup. Keep all batch controls
    // disabled until an authoritative snapshot has no active members left.
    showToast(run.repetitions > 1 ? "Batch stop requested. Remaining queued runs will be canceled." : "Stop requested. Cleaning up Peers…");
  } catch (error) {
    state.pendingStops.delete(key);
    showToast(error.message);
  } finally {
    if (state.snapshot) renderRuns(state.snapshot.experiments || []);
  }
}

function resultLocked(run) {
  if (state.resultBulkBusy) return true;
  if (run.batchId && (state.pendingResumes?.has(run.batchId) || state.pendingAppends?.has(run.batchId))) return true;
  if (isPendingRun(run)) return true;
  return Boolean(run.batchId && [...(state.savedResults || []), ...(state.snapshot?.experiments || [])].some((other) => other.batchId === run.batchId && isPendingRun(other)));
}

function resultImagesButton(run) {
  const job = run.analysis;
  const label = job?.state === "queued" ? "Images · Queued" : job?.state === "running" ? (job.phase === "checking-sources" ? "Images · Checking" : job.phase === "aggregating" ? "Images · Calculating" : job.phase === "saving" ? "Images · Saving" : `Images · ${Math.floor(job.progress || 0)}% read`) : job?.stale ? "Images · Check" : job?.state === "completed" ? "Images · Ready" : ["failed", "interrupted"].includes(job?.state) ? "Images · Retry" : "Images";
  const description = `View graph images: ${run.name || run.id}${label === "Images" ? "" : ` · ${label.slice("Images · ".length)}`}`;
  return `<button class="result-images-button" type="button" data-result-images="${escapeHTML(run.id)}" title="${escapeHTML(description)}" aria-label="${escapeHTML(description)}" ${run.state === "unreadable" ? "disabled" : ""}><span class="action-label-full">${label}</span><span class="action-label-compact" aria-hidden="true">Images</span></button>`;
}

function resultDownloadLink(run) {
  if (run.state === "unreadable") {
    return '<span class="download-unavailable" title="Saved metadata could not be read." aria-label="Download unavailable: saved metadata could not be read."><span class="action-label-full">Unavailable</span><span class="action-label-compact" aria-hidden="true">N/A</span></span>';
  }
  const active = isPendingRun(run);
  const label = active ? "Download snapshot" : "Download results";
  const path = `/api/v1/experiments/${encodeURIComponent(run.id)}/download`;
  const title = active ? "Download a ZIP snapshot of the scenario, metadata, notes, and events recorded so far."
    : "Download the saved scenario, metadata, notes, and events as a ZIP file.";
  return `<a class="download-link" data-result-download="${escapeHTML(run.id)}" href="${escapeHTML(path)}" download="${escapeHTML(`${run.id}.zip`)}" target="_blank" rel="noopener" title="${title}" aria-label="${escapeHTML(`${label}: ${run.name || run.id}`)}"><span class="action-label-full">${label}</span><span class="action-label-compact" aria-hidden="true">ZIP</span></a>`;
}

function resultSourceSize(run) {
  const bytes = run?.sourceBytes;
  const size = Number.isSafeInteger(bytes) && bytes >= 0 ? (bytes === 0 ? "0 B" : formatBytes(bytes)) : "";
  if (!size) return '<span class="download-size" title="Source file sizes could not be read at the last refresh.">Source · —</span>';
  const live = isPendingRun(run);
  return `<span class="download-size${live ? " live" : ""}" title="Uncompressed source files at the last refresh: scenario, experiment metadata, events, observations and notes. Excludes generated analysis files.${live ? " This run is still recording." : ""}">${live ? "Live source " : "Source "}${escapeHTML(size)}</span>`;
}

function runSourceSize(run) {
  const saved = (state.savedResults || []).find((result) => result.id === run.id);
  return saved ? resultSourceSize({...saved, state: run.state, active: isPendingRun(run)}) : "";
}

function renderResultViews() {
  renderSavedResults();
  if (state.snapshot) renderRuns(state.snapshot.experiments || []);
}

function formatResultTime(value) {
  if (!value || String(value).startsWith("0001-")) return "—";
  const date = new Date(value);
  if (!Number.isFinite(date.getTime())) return "—";
  return date.toLocaleString("en-US", { year: "numeric", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
}

function formatScenarioListDate(value) {
  if (!value || String(value).startsWith("0001-")) return "—";
  const date = new Date(value);
  return Number.isFinite(date.getTime()) ? date.toLocaleDateString("en-US", { year: "2-digit", month: "2-digit", day: "2-digit" }) : "—";
}

function validateSavedScenario(value, requireYAML = false) {
  if (!value || typeof value !== "object" || typeof value.id !== "string" || !value.id
      || typeof value.name !== "string" || (requireYAML && typeof value.yaml !== "string")) {
    throw new Error("Unexpected saved scenario response.");
  }
  return value;
}

function scenarioOperationBusy() {
  return state.libraryDeleting || state.resultBulkBusy || state.scenariosLoading || state.scenarioSaving || state.scenarioSubmitting
    || Boolean(state.scenarioLoadingId) || Boolean(state.scenarioDeletingId) || Boolean(state.scenarioImporting) || Boolean(state.scenarioImportBatch);
}

function renderScenarioValidation() {
  const result = state.scenarioValidation;
  const button = $("#validateScenario");
  button.disabled = scenarioOperationBusy() || state.scenarioValidating;
  button.textContent = state.scenarioValidating ? "Validating…" : "Validate";
  const panel = $("#scenarioValidation");
  panel.hidden = !result;
  panel.classList.toggle("success", result?.kind === "success");
  panel.classList.toggle("error", result?.kind === "invalid" || result?.kind === "error");
  panel.setAttribute("role", result?.kind === "invalid" || result?.kind === "error" ? "alert" : "status");
  panel.setAttribute("aria-busy", String(state.scenarioValidating));
  $("#scenarioValidationTitle").textContent = result?.title || "";
  $("#scenarioValidationMessage").textContent = result?.message || "";
  $("#scenarioText").setAttribute("aria-invalid", String(result?.kind === "invalid"));
}

function resetScenarioValidation() {
  ++state.scenarioValidationVersion;
  state.scenarioValidating = false;
  state.scenarioValidation = null;
  renderScenarioValidation();
}

async function validateEditedScenario() {
  if (scenarioOperationBusy() || state.scenarioValidating) return;
  const yaml = $("#scenarioText").value;
  const version = ++state.scenarioValidationVersion;
  if (!yaml.trim()) {
    state.scenarioValidation = { kind: "invalid", title: "Scenario is invalid", message: "Enter a YAML scenario to validate." };
    renderScenarioValidation();
    $("#scenarioText").focus();
    return;
  }
  state.scenarioValidating = true;
  state.scenarioValidation = { kind: "pending", title: "Validating scenario…", message: "Checking YAML syntax and scenario settings." };
  renderScenarioValidation();
  try {
    const result = await scenarioRequest("/api/v1/scenarios/validate", {
      method: "POST",
      headers: { "Content-Type": "application/yaml" },
      body: yaml,
    });
    if (version !== state.scenarioValidationVersion || yaml !== $("#scenarioText").value) return;
    if (result?.valid !== true || typeof result.name !== "string" || !Number.isInteger(result.phases) || result.phases < 1) {
      throw new Error("Unexpected scenario validation response.");
    }
    state.scenarioValidation = {
      kind: "success", title: "Scenario is valid",
      message: `${result.name} · ${result.phases} ${result.phases === 1 ? "phase" : "phases"}\nYAML syntax and scenario settings passed validation.`,
    };
  } catch (error) {
    if (version !== state.scenarioValidationVersion || yaml !== $("#scenarioText").value) return;
    const invalid = error.status === 400 || error.status === 413;
    state.scenarioValidation = {
      kind: invalid ? "invalid" : "error",
      title: invalid ? "Scenario is invalid" : "Could not validate scenario",
      message: error.message,
    };
  } finally {
    if (version === state.scenarioValidationVersion) {
      state.scenarioValidating = false;
      // Ignore results for editor contents replaced outside an input event too.
      if (yaml !== $("#scenarioText").value) state.scenarioValidation = null;
      renderScenarioValidation();
    }
  }
}

function filteredSavedScenarios() {
  const query = (state.scenarioQuery || "").trim().toLowerCase();
  return (state.savedScenarios || []).filter(item => (globalThis.KPLLibraryGroups?.matches(`scenario:${item.id}`) ?? true)
    && (!query || `${item.name} ${item.id}`.toLowerCase().includes(query)));
}

function resultLibraryKey(run) {
  return run.batchId ? `batch:${run.batchId}` : `run:${run.id}`;
}

function libraryGroupItems() {
  const items = (state.savedScenarios || []).map(item => ({ key: `scenario:${item.id}`, name: item.name || item.id, scope: "scenarios" }));
  const results = new Map();
  for (const run of state.savedResults || []) {
    const key = resultLibraryKey(run);
    if (!results.has(key)) results.set(key, { key, name: run.name || run.id, scope: "results" });
  }
  return [...items, ...results.values()];
}

function visibleLibraryGroupKeys(scope) {
  if (scope === "scenarios") return filteredSavedScenarios().map(item => `scenario:${item.id}`);
  return [...new Set(filterSavedResults(state.savedResults || [], state.resultQuery || "", state.resultStatus || "all")
    .filter(run => globalThis.KPLLibraryGroups?.matches(resultLibraryKey(run)) ?? true).map(resultLibraryKey))];
}

function setScenarioView(view) {
  if (view !== "library" && view !== "editor") return;
  $(".scenario-workspace").dataset.scenarioView = view;
  for (const button of document.querySelectorAll("button[data-scenario-view]")) {
    button.setAttribute("aria-pressed", String(button.dataset.scenarioView === view));
  }
}

function closeScenarioHelp(restoreFocus = false) {
  const help = $(".scenario-run-help");
  if (!help?.open) return false;
  help.open = false;
  if (restoreFocus) help.querySelector("summary")?.focus({ preventScroll: true });
  return true;
}

function searchSavedScenarios(query) {
  state.scenarioQuery = query;
  state.pendingScenarioDeleteId = null;
  renderSavedScenarios();
  $("#scenarioLibraryList").scrollTop = 0;
}

function renderScenarioRunControl() {
  const runSelection = globalThis.KPLLibraryGroups?.getSelection?.("scenarios");
  $("#runScenario").disabled = scenarioOperationBusy() || Boolean(globalThis.KPLLibraryGroups?.isBusy?.()) || runSelection?.length === 0;
  $("#runScenario").textContent = state.scenarioSubmitting
    ? state.scenarioRunProgress ? `${state.scenarioRunProgress.accepted + 1}/${state.scenarioRunProgress.total}…` : "Submitting…"
    : runSelection ? "Run selected" : "Run";
  $("#runScenario").setAttribute("aria-label", state.scenarioSubmitting && state.scenarioRunProgress
    ? `Submitting scenario ${state.scenarioRunProgress.accepted + 1} of ${state.scenarioRunProgress.total}`
    : runSelection ? `Run ${runSelection.length} selected scenarios` : "Run editor scenario");
}

function renderSavedScenarios() {
  const libraryList = $("#scenarioLibraryList");
  const libraryScroll = libraryList.scrollTop;
  renderScenarioValidation();
  renderScenarioImportReview();
  const scenarios = state.savedScenarios || [];
  const status = $("#scenarioLibraryStatus");
  const busy = scenarioOperationBusy();
  $(".scenario-library").setAttribute("aria-busy", String(busy));
  $("#refreshScenarios").disabled = busy;
  $("#refreshScenarios").setAttribute("aria-label", state.scenariosLoading ? "Refreshing saved scenarios" : "Refresh saved scenarios");
  $("#newScenario").disabled = busy;
  $("#chooseScenarioFile").disabled = busy;
  $("#chooseScenarioFile").textContent = state.scenarioImporting ? "Reading…" : "Choose files";
  $("#scenarioFile").disabled = busy;
  $("#saveScenario").disabled = busy;
  $("#saveScenario").textContent = state.scenarioSaving ? "Saving…"
    : state.selectedScenarioId ? "Save changes" : "Save scenario";
  $("#saveScenarioCopy").hidden = !state.selectedScenarioId;
  $("#saveScenarioCopy").disabled = busy;
  $("#scenarioName").disabled = busy;
  $("#scenarioText").disabled = busy;
  $("#runRepetitions").disabled = busy;
  renderScenarioRunControl();
  $("#scenarioLibraryError").textContent = state.scenarioActionScope === "library" ? "" : state.scenarioActionError;
  $("#scenarioListError").textContent = state.scenarioActionScope === "library" ? state.scenarioActionError : "";
  $("#scenarioListError").hidden = !$("#scenarioListError").textContent;
  const visible = filteredSavedScenarios();
  const query = (state.scenarioQuery || "").trim();
  $("#scenarioSearch").disabled = busy;
  $("#clearScenarioSearch").hidden = !state.scenarioQuery;
  $("#clearScenarioSearch").disabled = busy;
  $("#scenarioLibraryCount").textContent = scenarios.length;
  $("#scenarioLibrarySummary").textContent = query || globalThis.KPLLibraryGroups?.isFiltered() ? `${visible.length} of ${scenarios.length} scenarios` : `${scenarios.length} saved · Most recent first`;
  status.classList.toggle("error", Boolean(state.scenariosError));
  status.setAttribute("role", state.scenariosError ? "alert" : "status");
  status.textContent = state.scenariosLoading ? "Loading saved scenarios…"
    : state.scenariosError ? `Could not load saved scenarios: ${state.scenariosError}${scenarios.length ? " Showing the last loaded list." : ""}`
    : state.savedScenarios === null ? "Open the editor to load saved scenarios."
    : "";
  status.hidden = !status.textContent || !$("#scenarioListError").hidden;

  const selected = scenarios.find((item) => item.id === state.selectedScenarioId);
  $("#scenarioEditingStatus").textContent = state.selectedScenarioId
    ? `Editing saved scenario · ${selected?.name || state.selectedScenarioId}`
    : "New unsaved scenario";
  const empty = !visible.length && !state.scenariosLoading && !state.scenariosError && state.savedScenarios !== null
    ? `<li class="scenario-library-empty"><strong>${query || scenarios.length ? "No matching scenarios" : "Your scenario library is empty"}</strong><p>${query || scenarios.length ? "Choose another group or change your search." : "Choose New, edit your scenario, then save it here to use again."}</p></li>` : "";
  const focusedSelection = document.activeElement?.getAttribute?.("data-library-select-key");
  const rowContent = visible.map(item => [item.id, item.name, item.updatedAt,
    globalThis.KPLLibraryGroups?.badgeMarkup(`scenario:${item.id}`) || "",
    Boolean(globalThis.KPLLibraryGroups?.selectionMarkup(`scenario:${item.id}`, item.name || item.id))]);
  const contentKey = JSON.stringify([rowContent, empty, state.pendingScenarioDeleteId]);
  const rows = [...(libraryList.querySelectorAll?.("[data-scenario-row]") || [])];
  const keepRows = state.scenarioLibraryContentKey === contentKey && visible.length > 0
    && rows.length === visible.length && rows.every((row, index) => row.getAttribute("data-scenario-row") === visible[index].id);
  if (keepRows) {
    for (const row of rows) {
      const id = row.getAttribute("data-scenario-row");
      const selected = id === state.selectedScenarioId;
      row.classList.toggle("selected", selected);
      if (selected) row.setAttribute("aria-current", "true");
      else row.removeAttribute("aria-current");
      row.querySelector("[data-load-scenario]").disabled = busy;
      row.querySelector(".scenario-item-state").textContent = id === state.scenarioLoadingId ? "Loading…" : selected ? "Editing" : "Load →";
      row.querySelector("[data-delete-scenario]").disabled = busy || id === state.pendingScenarioDeleteId;
      const confirm = row.querySelector("[data-confirm-scenario-delete]");
      if (confirm) {
        confirm.disabled = busy;
        confirm.textContent = id === state.scenarioDeletingId ? "Deleting…" : "Confirm delete";
      }
      const cancel = row.querySelector("[data-cancel-scenario-delete]");
      if (cancel) cancel.disabled = busy;
    }
  } else setHTML(libraryList, empty || visible.map((item) => {
    const name = item.name || item.id;
    const isSelected = item.id === state.selectedScenarioId;
    const confirmingDelete = item.id === state.pendingScenarioDeleteId;
    const isDeleting = item.id === state.scenarioDeletingId;
    const isLoading = item.id === state.scenarioLoadingId;
    const updated = formatResultTime(item.updatedAt);
    const key = `scenario:${item.id}`;
    const selection = globalThis.KPLLibraryGroups?.selectionMarkup(key, name) || "";
    return `<li data-scenario-row="${escapeHTML(item.id)}" class="scenario-library-item${isSelected ? " selected" : ""}${selection ? " has-group-selection" : ""}"${isSelected ? ' aria-current="true"' : ""}>
      ${selection}
      <button class="load-scenario-button" type="button" data-load-scenario="${escapeHTML(item.id)}" aria-label="${escapeHTML(`Load saved scenario: ${name}`)}" ${busy ? "disabled" : ""}>
        <span class="scenario-item-heading"><strong title="${escapeHTML(name)}">${escapeHTML(name)}</strong></span>
        <span class="scenario-item-meta">${globalThis.KPLLibraryGroups?.badgeMarkup(key) || ""}<span class="scenario-item-updated" title="${escapeHTML(`Updated ${updated}`)}"><span class="scenario-updated-label">Updated </span>${escapeHTML(formatScenarioListDate(item.updatedAt))}</span><span class="scenario-item-state">${isLoading ? "Loading…" : isSelected ? "Editing" : "Load →"}</span><span class="scenario-item-id visually-hidden"><span>Scenario ID: ${escapeHTML(item.id)}</span></span></span>
      </button>
      <button class="icon-button delete-scenario-button" type="button" data-delete-scenario="${escapeHTML(item.id)}" aria-label="${escapeHTML(`Delete saved scenario: ${name}`)}" title="${escapeHTML(`Delete saved scenario: ${name}`)}" ${busy || confirmingDelete ? "disabled" : ""}><svg viewBox="0 0 20 20" aria-hidden="true"><path d="M3 5h14M7 5V3h6v2M5 5l1 12h8l1-12M8 8v6m4-6v6"/></svg></button>
      ${confirmingDelete ? `<div class="scenario-delete-confirmation"><p>Delete this saved scenario? This cannot be undone.</p><div class="scenario-item-actions"><button class="secondary-button" type="button" data-cancel-scenario-delete="${escapeHTML(item.id)}" ${busy ? "disabled" : ""}>Cancel</button><button class="danger-button confirm-delete-scenario" type="button" data-confirm-scenario-delete="${escapeHTML(item.id)}" aria-label="${escapeHTML(`Confirm deletion of saved scenario: ${name}`)}" ${busy ? "disabled" : ""}>${isDeleting ? "Deleting…" : "Confirm delete"}</button></div></div>` : ""}
    </li>`;
  }).join(""));
  state.scenarioLibraryContentKey = contentKey;
  if (focusedSelection?.startsWith("scenario:")) {
    [...$("#scenarioLibraryList").querySelectorAll("[data-library-select-key]")]
      .find(input => input.getAttribute("data-library-select-key") === focusedSelection)?.focus({ preventScroll: true });
  }
  globalThis.KPLLibraryGroups?.refreshUI();
  libraryList.scrollTop = libraryScroll;
}

async function refreshSavedScenarios() {
  if (scenarioOperationBusy()) return;
  void globalThis.KPLLibraryGroups?.refresh().catch(() => {});
  state.scenariosLoading = true;
  state.scenariosError = "";
  state.scenarioActionError = "";
  renderSavedScenarios();
  try {
    const response = await scenarioRequest("/api/v1/scenarios", { cache: "no-store" });
    if (!Array.isArray(response)) throw new Error("Unexpected saved scenarios response.");
    const scenarios = response.map((item) => validateSavedScenario(item));
    state.savedScenarios = scenarios;
    if (state.pendingScenarioDeleteId && !scenarios.some((item) => item.id === state.pendingScenarioDeleteId)) {
      state.pendingScenarioDeleteId = null;
    }
    if (state.selectedScenarioId && !scenarios.some((item) => item.id === state.selectedScenarioId)) {
      state.selectedScenarioId = null;
      state.scenarioActionError = "The selected saved scenario no longer exists. The editor was retained as a new scenario.";
    }
  } catch (error) {
    state.scenariosError = error.message;
  } finally {
    state.scenariosLoading = false;
    renderSavedScenarios();
  }
}

async function loadSavedScenario(id) {
  if (scenarioOperationBusy() || !(state.savedScenarios || []).some((item) => item.id === id)) return;
  const version = ++state.scenarioLoadVersion;
  let loaded = false;
  state.scenarioLoadingId = id;
  state.scenarioActionScope = "library";
  state.pendingScenarioDeleteId = null;
  state.scenarioActionError = "";
  renderSavedScenarios();
  try {
    const item = validateSavedScenario(await scenarioRequest(`/api/v1/scenarios/${encodeURIComponent(id)}`, { cache: "no-store" }), true);
    if (version !== state.scenarioLoadVersion) return;
    state.selectedScenarioId = item.id;
    $("#scenarioName").value = item.name;
    $("#scenarioText").value = item.yaml;
    resetScenarioValidation();
    loaded = true;
  } catch (error) {
    if (version === state.scenarioLoadVersion) state.scenarioActionError = `Could not load the saved scenario: ${error.message}`;
  } finally {
    if (version === state.scenarioLoadVersion) state.scenarioLoadingId = null;
    renderSavedScenarios();
    if (loaded && version === state.scenarioLoadVersion) {
      setScenarioView("editor");
      $(window.matchMedia("(max-width: 860px)").matches ? "#scenarioEditorHeading" : "#scenarioText").focus({ preventScroll: true });
    }
  }
}

function startNewScenario() {
  if (scenarioOperationBusy()) return;
  state.scenarioActionScope = "editor";
  setScenarioView("editor");
  ++state.scenarioLoadVersion;
  state.selectedScenarioId = null;
  state.pendingScenarioDeleteId = null;
  state.scenarioActionError = "";
  $("#scenarioName").value = "";
  const editor = $("#scenarioText");
  editor.value = defaultScenario;
  resetScenarioValidation();
  renderSavedScenarios();
  $("#scenarioName").focus();
}

function cancelScenarioFileImport() {
  const batch = state.scenarioImportBatch;
  if (batch?.saving) batch.stopRequested = true;
  if (batch?.reading) state.scenarioImportBatch = null;
  if (!state.scenarioImporting) return;
  state.scenarioImporting = null;
  renderSavedScenarios();
}

function scenarioImportName(file) {
  const extension = file.name.lastIndexOf(".");
  return extension > 0 ? file.name.slice(0, extension) : file.name;
}

async function readScenarioImportFile(file) {
  if (file.size > (1 << 20)) throw new Error("Scenario files must be 1 MiB or smaller.");
  const bytes = await file.arrayBuffer();
  if (bytes.byteLength > (1 << 20)) throw new Error("Scenario files must be 1 MiB or smaller.");
  let yaml;
  try {
    yaml = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    throw new Error("Use a UTF-8 YAML file.");
  }
  if (!yaml.trim()) throw new Error("The selected file is empty.");
  return yaml;
}

function scenarioImportRetryable(row) {
  return ["ready", "failed", "group-failed"].includes(row.status);
}

function renderScenarioImportReview() {
  const panel = $("#scenarioImportReview");
  if (!panel) return;
  const batch = state.scenarioImportBatch;
  panel.hidden = !batch;
  if (!batch) {
    setHTML($("#scenarioImportList"), "");
    return;
  }
  panel.setAttribute("aria-busy", String(batch.reading || batch.saving));
  const saved = batch.rows.filter(row => row.status === "saved").length;
  const selected = batch.rows.filter(row => row.selected && scenarioImportRetryable(row)).length;
  $("#scenarioImportSummary").textContent = batch.reading ? "Reading selected files…"
    : batch.saving ? "Importing files… " + saved + " of " + batch.rows.length + " saved."
    : saved + " saved · " + selected + " selected · " + batch.rows.length + " files";
  $("#scenarioImportDestination").textContent = batch.groupId ? "Group: " + batch.groupName : "Group: Ungrouped";
  $("#scenarioImportDestination").title = $("#scenarioImportDestination").textContent;
  $("#confirmScenarioImport").disabled = batch.reading || batch.saving || selected === 0;
  $("#confirmScenarioImport").textContent = batch.saving ? "Importing…" : "Import selected";
  $("#cancelScenarioImport").textContent = batch.saving
    ? batch.stopRequested ? "Stopping…" : "Stop after current"
    : saved ? "Done" : "Cancel";
  $("#cancelScenarioImport").disabled = batch.saving && batch.stopRequested;
  const focusedIndex = document.activeElement?.getAttribute("data-scenario-import-select");
  const labels = { reading: "Reading…", ready: "Ready", saving: "Saving…", saved: "Saved", failed: "Failed", invalid: "Cannot import", uncertain: "Status unknown", "group-failed": "Saved · Group pending" };
  setHTML($("#scenarioImportList"), batch.rows.map((row, index) => {
    const enabled = !batch.reading && !batch.saving && scenarioImportRetryable(row);
    return '<li class="scenario-import-row" data-status="' + row.status + '"><label><input type="checkbox" data-scenario-import-select="' + index
      + '" ' + (row.selected ? "checked " : "") + (enabled ? "" : "disabled ")
      + 'aria-label="' + escapeHTML("Import " + row.name) + '"><span><strong title="' + escapeHTML(row.filename) + '">' + escapeHTML(row.name)
      + '</strong><small>' + escapeHTML(row.filename) + '</small></span></label><span class="scenario-import-status">'
      + labels[row.status] + '</span>' + (row.error ? '<p role="' + (row.status === "uncertain" ? "alert" : "status") + '">' + escapeHTML(row.error) + "</p>" : "") + "</li>";
  }).join(""));
  if (focusedIndex != null) $('[data-scenario-import-select="' + focusedIndex + '"]')?.focus({preventScroll: true});
}

async function importScenarioFiles(files) {
  const selected = Array.from(files || []);
  if (!selected.length || scenarioOperationBusy() || !$("#scenarioDialog").open) return;
  if (selected.length === 1) return importScenarioFile(selected[0]);
  state.scenarioActionScope = "editor";
  state.scenarioActionError = "";
  setScenarioView("editor");
  if (selected.length > 100 || selected.reduce((total, file) => total + file.size, 0) > (16 << 20)) {
    state.scenarioActionError = "Choose up to 100 files totaling 16 MiB or less.";
    renderSavedScenarios();
    $("#scenarioLibraryError").focus();
    return;
  }
  const groupId = globalThis.KPLLibraryGroups?.getImportGroup() || "";
  const batch = {
    groupId, groupName: globalThis.KPLLibraryGroups?.getGroupName(groupId) || groupId,
    rows: selected.map(file => ({ name: scenarioImportName(file), filename: file.name, status: "reading", selected: true, yaml: "", error: "" })),
    reading: true, saving: false, stopRequested: false,
  };
  const pending = { editorVersion: state.scenarioEditorVersion };
  const current = () => state.scenarioImportBatch === batch && state.scenarioImporting === pending
    && state.scenarioEditorVersion === pending.editorVersion && $("#scenarioDialog").open;
  state.scenarioImportBatch = batch;
  state.scenarioImporting = pending;
  renderSavedScenarios();
  const names = new Set();
  try {
    for (let index = 0; index < selected.length; index++) {
      if (!current()) return;
      const row = batch.rows[index];
      try {
        if (!row.name.trim() || [...row.name.trim()].length > 128) throw new Error("The filename must provide a saved name of 1–128 characters.");
        if (names.has(row.name.trim())) throw new Error("Another selected file has the same saved name.");
        names.add(row.name.trim());
        row.yaml = await readScenarioImportFile(selected[index]);
        if (!current()) return;
        row.status = "ready";
      } catch (error) {
        if (!current()) return;
        row.status = "invalid";
        row.selected = false;
        row.error = error.message;
      }
      renderScenarioImportReview();
    }
  } finally {
    if (current()) {
      batch.reading = false;
      state.scenarioImporting = null;
      renderSavedScenarios();
      $("#scenarioImportHeading").focus();
    }
  }
}

function cancelScenarioBatchImport() {
  const batch = state.scenarioImportBatch;
  if (!batch) return;
  if (batch.saving) {
    batch.stopRequested = true;
    renderScenarioImportReview();
    return;
  }
  state.scenarioImportBatch = null;
  if (batch.reading) state.scenarioImporting = null;
  renderSavedScenarios();
  $("#chooseScenarioFile").focus();
}

async function saveScenarioImportBatch() {
  const batch = state.scenarioImportBatch;
  if (!batch || batch.reading || batch.saving || !$("#scenarioDialog").open) return;
  batch.saving = true;
  batch.stopRequested = false;
  renderSavedScenarios();
  try {
    for (const row of batch.rows) {
      if (batch.stopRequested || !$("#scenarioDialog").open) break;
      if (!row.selected || !scenarioImportRetryable(row)) continue;
      row.status = "saving";
      row.error = "";
      renderScenarioImportReview();
      if (!row.savedId) {
        try {
          const item = validateSavedScenario(await scenarioRequest("/api/v1/scenarios", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ name: row.name, yaml: row.yaml }),
          }, "mutation"), true);
          row.savedId = item.id;
          upsertSavedScenario(item);
        } catch (error) {
          const rejected = error.status >= 400 && error.status < 500 && error.status !== 408;
          row.status = rejected ? "failed" : "uncertain";
          row.error = rejected ? error.message
            : "The server may have saved this file. Check the saved scenario list before importing it again. " + error.message;
          if (!rejected || error.status === 401 || error.status === 403) batch.stopRequested = true;
          renderSavedScenarios();
          continue;
        }
      }
      if (batch.groupId) {
        try {
          if (!globalThis.KPLLibraryGroups?.assign) throw new Error("Group controls are unavailable.");
          await globalThis.KPLLibraryGroups.assign(["scenario:" + row.savedId], batch.groupId);
        } catch (error) {
          row.status = "group-failed";
          row.error = "Saved to the library; could not add to the group. Import selected retries only the group assignment. " + error.message;
          batch.stopRequested = true;
          renderSavedScenarios();
          continue;
        }
      }
      row.status = "saved";
      row.selected = false;
      row.yaml = "";
      renderSavedScenarios();
    }
  } finally {
    batch.saving = false;
    renderSavedScenarios();
  }
}

async function importScenarioFile(file) {
  if (!file || scenarioOperationBusy() || !$("#scenarioDialog").open) return;
  const pending = { editorVersion: state.scenarioEditorVersion };
  const current = () => state.scenarioImporting === pending
    && state.scenarioEditorVersion === pending.editorVersion && $("#scenarioDialog").open;
  state.scenarioImporting = pending;
  state.scenarioActionScope = "editor";
  state.scenarioActionError = "";
  renderSavedScenarios();
  let loaded = false;
  try {
    const yaml = await readScenarioImportFile(file);
    if (!current()) return;
    $("#scenarioName").value = scenarioImportName(file);
    $("#scenarioText").value = yaml;
    state.selectedScenarioId = null;
    state.pendingScenarioDeleteId = null;
    $("#scenarioError").textContent = "";
    resetScenarioValidation();
    setScenarioView("editor");
    loaded = true;
    showToast("File loaded. Review and save the scenario.");
  } catch (error) {
    if (current()) state.scenarioActionError = `Could not read the scenario file: ${error.message}`;
  } finally {
    if (state.scenarioImporting === pending) {
      state.scenarioImporting = null;
      renderSavedScenarios();
      if (loaded && $("#scenarioDialog").open) {
        $(window.matchMedia("(max-width: 860px)").matches ? "#scenarioEditorHeading" : "#scenarioName").focus();
      } else if (state.scenarioActionError && $("#scenarioDialog").open) {
        $("#scenarioLibraryError").focus();
      }
    }
  }
}

function upsertSavedScenario(item) {
  const summary = { id: item.id, name: item.name, createdAt: item.createdAt, updatedAt: item.updatedAt };
  state.savedScenarios = [summary, ...(state.savedScenarios || []).filter((saved) => saved.id !== item.id)];
}

function focusScenarioListAction(attribute, id) {
  if (!id) return false;
  const target = [...document.querySelectorAll(`[${attribute}]`)].find((button) => button.getAttribute(attribute) === id);
  target?.focus();
  return Boolean(target);
}

async function saveEditedScenario(asNew = false) {
  if (scenarioOperationBusy()) return;
  state.scenarioActionScope = "editor";
  const name = $("#scenarioName").value.trim();
  const yaml = $("#scenarioText").value;
  if (!name) {
    state.scenarioActionError = "Enter a name for the saved scenario.";
    renderSavedScenarios();
    $("#scenarioName").focus();
    return;
  }
  if (!yaml.trim()) {
    state.scenarioActionError = "Enter a YAML scenario to save.";
    renderSavedScenarios();
    $("#scenarioText").focus();
    return;
  }
  const updateID = !asNew && state.selectedScenarioId;
  const targetGroup = !updateID ? globalThis.KPLLibraryGroups?.getImportGroup() || "" : "";
  state.scenarioSaving = true;
  state.pendingScenarioDeleteId = null;
  state.scenarioActionError = "";
  renderSavedScenarios();
  try {
    const path = updateID ? `/api/v1/scenarios/${encodeURIComponent(updateID)}` : "/api/v1/scenarios";
    const item = validateSavedScenario(await scenarioRequest(path, {
      method: updateID ? "PUT" : "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name, yaml }),
    }, "mutation"), true);
    state.selectedScenarioId = item.id;
    $("#scenarioName").value = item.name;
    if ($("#scenarioText").value !== item.yaml) {
      $("#scenarioText").value = item.yaml;
      resetScenarioValidation();
    }
    upsertSavedScenario(item);
    showToast(`${updateID ? "Updated" : "Saved"} scenario: ${item.name}.`);
    if (targetGroup) {
      try {
        await globalThis.KPLLibraryGroups.assign([`scenario:${item.id}`], targetGroup);
      } catch (error) {
        state.scenarioActionError = `Scenario saved, but its group could not be updated: ${error.message} Use Groups and Select to move it.`;
      }
    }
  } catch (error) {
    state.scenarioActionError = `${updateID ? "Could not update" : "Could not save"} the scenario: ${error.message}`;
  } finally {
    state.scenarioSaving = false;
    renderSavedScenarios();
  }
}

function requestScenarioDeletion(id) {
  if (scenarioOperationBusy() || !(state.savedScenarios || []).some((item) => item.id === id)) return;
  state.pendingScenarioDeleteId = id;
  state.scenarioActionScope = "library";
  state.scenarioActionError = "";
  renderSavedScenarios();
  focusScenarioListAction("data-confirm-scenario-delete", id);
}

function cancelScenarioDeletion(id) {
  if (state.scenarioDeletingId || state.pendingScenarioDeleteId !== id) return;
  state.pendingScenarioDeleteId = null;
  renderSavedScenarios();
  focusScenarioListAction("data-delete-scenario", id);
}

async function confirmScenarioDeletion(id) {
  if (scenarioOperationBusy() || state.pendingScenarioDeleteId !== id) return;
  const item = (state.savedScenarios || []).find((saved) => saved.id === id);
  if (!item) return;
  const visible = filteredSavedScenarios();
  const index = visible.indexOf(item);
  const focusAfterDelete = visible[index + 1]?.id || visible[index - 1]?.id;
  let deleted = false;
  state.scenarioDeletingId = id;
  state.scenarioActionScope = "library";
  state.scenarioActionError = "";
  renderSavedScenarios();
  try {
    try {
      await scenarioRequest(`/api/v1/scenarios/${encodeURIComponent(id)}`, { method: "DELETE" }, "mutation");
    } catch (error) {
      if (error.status !== 404) throw error;
    }
    state.savedScenarios = (state.savedScenarios || []).filter((saved) => saved.id !== id);
    state.pendingScenarioDeleteId = null;
    if (state.selectedScenarioId === id) state.selectedScenarioId = null;
    deleted = true;
    showToast(`Deleted saved scenario: ${item.name || item.id}.`);
    void globalThis.KPLLibraryGroups?.refresh().catch(() => {});
  } catch (error) {
    state.scenarioActionError = `Could not delete the saved scenario: ${error.message}`;
  } finally {
    state.scenarioDeletingId = null;
    renderSavedScenarios();
    if (deleted) {
      if (!focusScenarioListAction("data-delete-scenario", focusAfterDelete)) $("#newScenario").focus();
    } else {
      focusScenarioListAction("data-confirm-scenario-delete", id);
    }
  }
}

function refreshResultsForStorage(status) {
  if (typeof status?.resultsRevision !== "string") return;
  state.resultsStorageRevision = status.resultsRevision;
  if (state.resultsLoadedStorageRevision !== state.resultsStorageRevision && !state.resultsLoading) {
    void refreshSavedResults();
  }
}

async function refreshSavedResults() {
  clearTimeout(state.resultsRefreshTimer);
  state.resultsRefreshTimer = null;
  if (state.resultsLoading) {
    state.resultsRefreshPending = true;
    return;
  }
  state.resultsLoading = true;
  const storageRevision = state.resultsStorageRevision;
  state.resultsError = "";
  renderSavedResults();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 30000);
  let refreshed = false;
  try {
    const results = await api("/api/v1/results", { cache: "no-store", signal: controller.signal });
    if (!Array.isArray(results)) throw new Error("Unexpected saved results response.");
    state.savedResults = results.filter((run) => !state.deletedResultIDs.has(run.id));
    state.resultsLoadedStorageRevision = storageRevision;
    refreshed = true;
  } catch (error) {
    state.resultsError = error.name === "AbortError" ? "Request timed out." : error.message;
  } finally {
    clearTimeout(timeout);
    state.resultsLoading = false;
    renderResultViews();
    if (state.resultsRefreshPending || (refreshed && state.resultsLoadedStorageRevision !== state.resultsStorageRevision)) {
      state.resultsRefreshPending = false;
      void refreshSavedResults();
    } else if (refreshed && (state.savedResults || []).some(run => ["queued", "running"].includes(run.analysis?.state) || ["queued", "running"].includes(run.batchAnalysis?.state))) {
      state.resultsRefreshTimer = setTimeout(refreshSavedResults, 3000);
    }
  }
}

function currentBatchRuns(runs) {
  const previous = new Set(runs.flatMap(run => run.previousRunIds || []));
  return runs.filter(run => !run.superseded && !previous.has(run.id));
}

function batchIterationOrder(a, b) {
  const first = Number.isInteger(a.iteration) && a.iteration > 0 ? a.iteration : Infinity;
  const second = Number.isInteger(b.iteration) && b.iteration > 0 ? b.iteration : Infinity;
  return first - second || String(a.id).localeCompare(String(b.id));
}

function savedResultBatches(results) {
  const groups = new Map();
  for (const run of results) {
    if (!run.batchId) continue;
    if (!groups.has(run.batchId)) groups.set(run.batchId, { id: run.batchId, name: run.name || run.batchId, runs: [], expected: 1 });
    const batch = groups.get(run.batchId);
    batch.runs.push(run);
    batch.expected = Math.max(batch.expected, run.repetitions || 1);
  }
  return [...groups.values()].map(batch => {
    const runs = currentBatchRuns(batch.runs).sort(batchIterationOrder), current = new Set(runs.map(run => run.id));
    return { ...batch, runs, previousRuns: batch.runs.filter(run => !current.has(run.id)).sort(batchIterationOrder),
      completed: runs.filter(run => run.state === "completed").length,
      active: batch.runs.some(isPendingRun),
      job: batch.runs.find(run => run.batchAnalysis)?.batchAnalysis,
      note: batch.runs.find(run => run.groupNote)?.groupNote,
    };
  });
}

function hasRunStarted(run) {
  return Boolean(run.startedAt && !String(run.startedAt).startsWith("0001-"));
}

function remainingBatchRuns(batch) {
  if (batch.active || !batch.runs.some(run => run.state === "failed" || run.state === "interrupted" && hasRunStarted(run))) return [];
  const lastAttempt = Math.max(0, ...batch.runs.filter(run => hasRunStarted(run) || ["completed", "failed"].includes(run.state)).map(run => run.iteration || 0));
  return batch.runs.filter(run => run.iteration > lastAttempt && !hasRunStarted(run) && ["canceled", "interrupted"].includes(run.state));
}

function retryBatchRuns(batch) {
  if (batch.active || batch.runs.some(run => !Number.isInteger(run.iteration) || run.iteration < 1 || run.iteration > batch.expected || run.state === "unreadable")) return [];
  if (new Set(batch.runs.map(run => run.iteration)).size !== batch.runs.length) return [];
  return batch.runs.filter(run => ["failed", "interrupted", "canceled", "missing"].includes(run.state)).sort((a, b) => a.iteration - b.iteration);
}

function canAppendBatch(batch) {
  return !batch.active && batch.expected >= 1 && batch.runs.length === batch.expected
    && batch.runs.every((run, index) => run.state === "completed" && run.iteration === index + 1 && run.repetitions === batch.expected);
}

function appendBatchButton(batch, locked = false) {
  if (!canAppendBatch(batch)) return "";
  const pending = state.pendingAppends?.has(batch.id);
  const analyzing = ["queued", "running"].includes(batch.job?.state)
    || [...batch.runs, ...(batch.previousRuns || [])].some(run => ["queued", "running"].includes(run.analysis?.state));
  const hint = batch.expected >= 100 ? "This batch has reached the 100-run limit."
    : "Append runs using this batch's saved scenario. Batch statistics will include all completed runs.";
  return `<button type="button" class="secondary-button batch-append-button" data-append-batch="${escapeHTML(batch.id)}" title="${escapeHTML(hint)}" aria-label="${escapeHTML(`Add runs to group: ${batch.name}`)}" ${locked || pending || analyzing || batch.expected >= 100 || state.deletingResultId ? "disabled" : ""}>${pending ? "Adding runs…" : "Add runs"}</button>`;
}

function retryBatchButton(batch, locked = false) {
  const runs = retryBatchRuns(batch);
  if (!runs.length) return "";
  const resuming = state.pendingResumes?.has(batch.id);
  const analyzing = ["queued", "running"].includes(batch.job?.state) || [...batch.runs, ...(batch.previousRuns || [])].some(run => ["queued", "running"].includes(run.analysis?.state));
  const label = batch.expected > 1 ? `Retry from run ${runs[0].iteration} (${runs.length})` : "Retry experiment";
  const unavailable = runs.find(run => run.retryUnavailable)?.retryUnavailable;
  const hint = unavailable || "Clean up previous Peers, then restart failed, canceled, interrupted or missing runs using saved inputs. Available completed results are kept. Missing result data is not restored.";
  return `<button type="button" class="secondary-button batch-resume-button" data-retry-batch="${escapeHTML(batch.id)}" title="${escapeHTML(hint)}" aria-label="${escapeHTML(`${label}: ${batch.name}`)}" ${locked || unavailable || analyzing || resuming || state.deletingResultId ? "disabled" : ""}>${resuming ? "Continuing…" : label}</button>`;
}

async function resumeSavedBatch(id, retry = false) {
  if (state.pendingResumes.has(id)) return;
  const batch = savedResultBatches(state.savedResults || []).find(batch => batch.id === id);
  const remaining = batch ? (retry ? retryBatchRuns(batch) : remainingBatchRuns(batch)) : [];
  if (!remaining.length) return;
  if (retry && remaining.some(run => run.retryUnavailable)) { showToast(remaining.find(run => run.retryUnavailable).retryUnavailable); return; }
  state.pendingResumes.add(id);
  renderSavedResults();
  try {
    const first = await api(`/api/v1/result-batches/${encodeURIComponent(id)}/${retry ? "retry" : "resume"}`, { method: "POST",
      ...(retry ? {headers: {"Content-Type": "application/json"}, body: JSON.stringify({expectedRunIds: remaining.map(run => run.id)})} : {}) });
    if (retry) {
      // The new ID belongs to the queued retry. Old attempts keep their state
      // and logs; do not optimistically turn those IDs back into running work.
      if (!first?.id || first.batchId !== id) throw new Error("Unexpected retry response. Refresh saved results to check the batch.");
      if (!(state.savedResults || []).some(run => run.id === first.id)) state.savedResults.push(first);
      if (state.snapshot) {
        state.snapshot.experiments ||= [];
        if (!state.snapshot.experiments.some(run => run.id === first.id)) state.snapshot.experiments.push(first);
      }
    } else {
      const ids = new Set(remaining.map(run => run.id));
      for (const run of [...(state.savedResults || []), ...(state.snapshot?.experiments || [])]) {
        if (ids.has(run.id)) {
          run.state = "queued";
          run.error = "";
          run.finishedAt = "";
          run.executionId = first.executionId;
          run.stopRequested = false;
          run.cleanupState = first.cleanupState;
          run.dataState = first.dataState;
          run.integrityError = "";
          run.cleanupError = "";
        }
      }
    }
    renderResultViews();
    globalThis.KPLDashboardTabs?.show("experiments");
    showToast(retry ? `Queued ${remaining.length} unfinished ${remaining.length === 1 ? "run" : "runs"} from run ${remaining[0].iteration}. Previous Peers are cleaned up before execution.` : `Continuing ${remaining.length} remaining ${remaining.length === 1 ? "run" : "runs"}. Previous attempted runs are preserved.`);
    await refreshSavedResults();
  } catch (error) {
    if (retry && (error.code === "batch-attempt-changed" || error.accepted === true || !Number.isInteger(error.status)
        || error.status === 408 || error.status >= 500 && error.accepted !== false)) {
      showToast(`Retry outcome unknown. Inspect the execution queue and refresh saved results before trying again. ${error.message}`);
      globalThis.KPLDashboardTabs?.show("experiments");
      void refreshSavedResults();
    } else showToast(error.message);
  } finally {
    state.pendingResumes.delete(id);
    renderSavedResults();
  }
}

function savedResultTable(runs, key, label = "Saved experiment results") {
  return `<div class="table-wrap" data-result-table="${escapeHTML(key)}"><table aria-label="${escapeHTML(label)}">
    <thead><tr><th scope="col">Experiment / ID</th><th scope="col">State</th><th scope="col">Started (local)</th><th scope="col">Finished (local)</th><th scope="col">Actions</th></tr></thead>
    <tbody>${runs.map(run => savedResultRow(run, key?.startsWith("batch:") || key?.startsWith("previous:"))).join("")}</tbody>
  </table></div>`;
}

function savedResultBatch(batch) {
  const job = batch.job;
  const savedOnly = batch.completed === 0 && !batch.active && Boolean(job?.savedAnalysisId || (job?.state === "completed" || job?.state === "idle" && job?.stale) && job?.id);
  const label = savedOnly ? "Batch mean · Saved" : ["queued", "running"].includes(job?.state) ? `Batch mean · ${job.state === "queued" ? "Queued" : job.phase?.includes("checking-sources") ? "Checking" : `${Math.floor(job.progress || 0)}%`}`
    : job?.stale ? "Batch mean · Check" : job?.state === "completed" ? "Batch mean · Ready" : ["failed", "interrupted"].includes(job?.state) ? "Batch mean · Retry" : "Analyze batch mean";
  const missing = batch.runs.filter(run => run.missing || run.state === "missing").length + Math.max(0, batch.expected - batch.runs.length);
  const available = batch.runs.filter(run => !run.missing && run.state !== "missing").length;
  const excluded = available - batch.completed;
  const canAnalyze = savedOnly || batch.completed > 0 || batch.active;
  const hint = savedOnly ? "View the last completed batch analysis. Missing result data is not reanalyzed." : batch.active ? "Queue analysis after all runs in this batch stop." : batch.completed === 0 ? "At least one completed run is required." : "Analyze completed runs with equal weight; expand this series for individual Images.";
  const resuming = state.pendingResumes?.has(batch.id);
  const remaining = remainingBatchRuns(batch);
  const analyzing = ["queued", "running"].includes(job?.state) || [...batch.runs, ...(batch.previousRuns || [])].some(run => ["queued", "running"].includes(run.analysis?.state));
  const locked = resuming || batch.runs.some(resultLocked);
  return `<details class="saved-batch" data-result-batch="${escapeHTML(batch.id)}">
    <summary data-result-batch-toggle="${escapeHTML(batch.id)}">
      <svg class="saved-batch-chevron" viewBox="0 0 20 20" aria-hidden="true"><path d="m7 5 5 5-5 5"/></svg>
      <span class="saved-batch-heading"><span class="result-item-heading">${globalThis.KPLLibraryGroups?.selectionMarkup(`batch:${batch.id}`, batch.name) || ""}<strong>${escapeHTML(batch.name)}</strong></span>${globalThis.KPLLibraryGroups?.badgeMarkup(`batch:${batch.id}`) || ""}<span class="result-id">Batch ${escapeHTML(batch.id)}</span><span class="result-id">${available} ${available === 1 ? "run" : "runs"} · ${batch.completed} / ${batch.expected} completed · ${batch.active ? "Batch still running" : `${excluded} excluded · ${missing} missing/unreadable`}</span>${resultNoteMarkup(batch, true)}</span>
      <span class="saved-batch-disclosure" aria-hidden="true"><span class="saved-batch-show">Show runs</span><span class="saved-batch-hide">Hide runs</span></span>
      <span class="saved-batch-actions">
        <button type="button" class="secondary-button batch-images-button" data-batch-images="${escapeHTML(batch.id)}" data-batch-analysis-saved-only="${savedOnly}" title="${escapeHTML(hint)}" aria-label="${escapeHTML(`${savedOnly ? "View saved" : "Analyze"} batch mean: ${batch.name}`)}" ${!canAnalyze || resuming || state.deletingResultId ? "disabled" : ""}>${label}</button>
        <span class="action-menu" data-action-menu="batch:${escapeHTML(batch.id)}">
          <button type="button" class="secondary-button" data-action-menu-toggle="batch:${escapeHTML(batch.id)}" aria-expanded="false">More<span class="visually-hidden"> actions for ${escapeHTML(batch.name)}</span></button>
          <span class="action-menu-items">
            ${appendBatchButton(batch, locked)}
            ${retryBatchButton(batch, locked)}
            ${[...batch.runs, ...(batch.previousRuns || [])].some(run => run.state === "failed") ? `<button type="button" data-delete-failed-batch="${escapeHTML(batch.id)}" title="Delete only failed runs in this batch; completed runs are kept." ${locked || state.deletingResultId ? "disabled" : ""}>Delete failed runs…</button>` : ""}
            ${remaining.length ? `<button type="button" class="secondary-button batch-resume-button" data-resume-batch="${escapeHTML(batch.id)}" title="Continue runs that never started. Previously attempted runs are preserved; failed runs are skipped." aria-label="${escapeHTML(`Continue ${remaining.length} remaining runs: ${batch.name}`)}" ${locked || analyzing || state.deletingResultId ? "disabled" : ""}>${resuming ? "Continuing…" : `Continue remaining (${remaining.length})`}</button>` : ""}
            <button type="button" class="secondary-button batch-delete-button" data-delete-batch="${escapeHTML(batch.id)}" title="${locked ? "Available after all runs in this batch stop." : "Delete every saved run and the mean analysis in this batch."}" aria-label="${escapeHTML(`Delete result batch: ${batch.name}`)}" ${locked || state.deletingResultId ? "disabled" : ""}>${state.pendingDelete?.isBatch && state.deletingResultId === batch.id ? "Deleting…" : "Delete batch"}</button>
          </span>
        </span>
      </span>
    </summary>
    ${savedResultTable(batch.runs, `batch:${batch.id}`, `Runs in ${batch.name} · ${batch.id}`)}
    ${batch.previousRuns?.length ? `<p class="results-help">Previous attempts · ${batch.previousRuns.length} saved ${batch.previousRuns.length === 1 ? "record" : "records"}, excluded from batch progress and mean.</p>${savedResultTable(batch.previousRuns, `previous:${batch.id}`, `Previous attempts in ${batch.name}`)}` : ""}
  </details>`;
}

function savedResultsMarkup(results) {
  const batches = new Map(savedResultBatches(results).map(batch => [batch.id, batch]));
  const shown = new Set(), sections = [];
  let individual = [], previousBatch = "";
  const flushIndividual = () => {
    if (!individual.length) return;
    sections.push(savedResultTable(individual, `individual:${previousBatch}`));
    individual = [];
  };
  // Keep the archive order; each batch occupies its first run's position.
  for (const run of results) {
    const batch = batches.get(run.batchId);
    if (!batch) { individual.push(run); continue; }
    if (shown.has(batch.id)) continue;
    flushIndividual();
    sections.push(savedResultBatch(batch));
    shown.add(batch.id);
    previousBatch = batch.id;
  }
  flushIndividual();
  return sections.join("");
}

function savedResultFocus(control) {
  const attribute = ["data-library-select-key", "data-action-menu-toggle", "data-result-batch-toggle", "data-append-batch", "data-retry-batch", "data-resume-batch", "data-batch-images", "data-delete-batch", "data-delete-failed-batch", "data-delete-failed-result", "data-result-images", "data-result-note", "data-group-note", "data-result-download", "data-delete-result"].find(name => control?.hasAttribute(name));
  return attribute ? { attribute, id: control.getAttribute(attribute), batch: control.closest("details[data-result-batch]")?.dataset.resultBatch,
    menu: control.closest(".action-menu[data-action-menu]")?.dataset.actionMenu } : null;
}

function restoreSavedResultFocus(focus) {
  if (!focus) return;
  const list = $("#savedResultsRows");
  const target = [...list.querySelectorAll(`[${focus.attribute}]`)].find(element => element.getAttribute(focus.attribute) === focus.id);
  const menu = [...list.querySelectorAll("[data-action-menu-toggle]")].find(element => element.dataset.actionMenuToggle === focus.menu);
  const summary = [...list.querySelectorAll("[data-result-batch-toggle]")].find(element => element.dataset.resultBatchToggle === focus.batch);
  const candidates = [target, menu, summary, $("#refreshResults"), $("#tab-results")];
  candidates.find(element => element && !element.disabled && element.getClientRects().length)?.focus({ preventScroll: true });
}

function rememberResultDialogFocus(dialog, control) {
  if (!$("#savedResultsRows").contains(control)) return;
  const focus = savedResultFocus(control);
  // A job update can replace the opener while its modal is displayed.
  $(dialog).addEventListener("close", () => restoreSavedResultFocus(focus), { once: true });
}

function updateSavedResultsList(markup) {
  const list = $("#savedResultsRows");
  if (renderedHTML.get(list) === markup) return;
  // Polling and analysis progress may change the markup while a series is open.
  // Restore its native disclosure, keyboard focus and horizontal table position
  // synchronously, before the browser paints the updated list.
  const open = new Set([...list.querySelectorAll("details[data-result-batch][open]")].map(details => details.dataset.resultBatch));
  const openMenus = new Set([...list.querySelectorAll(".action-menu.is-open, details.action-menu[open]")].map(menu => menu.dataset.actionMenu));
  const scroll = new Map([...list.querySelectorAll("[data-result-table]")].map(table => [table.dataset.resultTable, table.scrollLeft]));
  const focused = list.contains(document.activeElement) ? document.activeElement : null;
  const focus = savedResultFocus(focused);
  setHTML(list, markup);
  for (const details of list.querySelectorAll("details[data-result-batch]")) details.open = open.has(details.dataset.resultBatch);
  for (const menu of list.querySelectorAll(".action-menu[data-action-menu]")) {
    menu.classList.toggle("is-open", openMenus.has(menu.dataset.actionMenu));
  }
  for (const table of list.querySelectorAll("[data-result-table]")) table.scrollLeft = scroll.get(table.dataset.resultTable) || 0;
  globalThis.KPLActionMenus?.refresh();
  restoreSavedResultFocus(focus);
}

function filterSavedResults(results, query = "", status = "all") {
  query = query.trim().toLowerCase();
  if (!query && status === "all") return results;
  const key = run => run.batchId ? `batch:${run.batchId}` : `run:${run.id}`;
  const groups = new Map();
  for (const run of results) {
    const id = key(run);
    if (!groups.has(id)) groups.set(id, []);
    groups.get(id).push(run);
  }
  const matches = new Set();
  for (const [id, runs] of groups) {
    const current = currentBatchRuns(runs);
    const textMatches = !query || runs.some(run => [run.name, run.id, run.batchId].some(value => String(value || "").toLowerCase().includes(query)));
    const statusMatches = status === "all"
      || status === "active" && current.some(isPendingRun)
      || status === "completed" && current.length > 0 && current.every(run => run.state === "completed")
      || status === "attention" && current.some(run => ["failed", "interrupted", "canceled", "missing", "unreadable"].includes(run.state));
    if (textMatches && statusMatches) matches.add(id);
  }
  // Keep complete batch membership for progress, retry, delete, and analysis.
  return results.filter(run => matches.has(key(run)));
}

function setResultStatus(status) {
  if (!["all", "active", "completed", "attention"].includes(status)) return;
  state.resultStatus = status;
  renderSavedResults();
}

function clearResultSearch() {
  state.resultQuery = "";
  $("#resultSearch").value = "";
  renderSavedResults();
  $("#resultSearch").focus();
}

function renderSavedResults() {
  const results = state.savedResults || [];
  const visible = filterSavedResults(results, state.resultQuery || "", state.resultStatus || "all")
    .filter(run => globalThis.KPLLibraryGroups?.matches(resultLibraryKey(run)) ?? true);
  const filtered = Boolean((state.resultQuery || "").trim()) || (state.resultStatus || "all") !== "all" || globalThis.KPLLibraryGroups?.isFiltered();
  $("#clearResultSearch").hidden = !state.resultQuery;
  for (const value of ["all", "active", "completed", "attention"]) {
    $(`#resultStatus-${value}`).checked = value === (state.resultStatus || "all");
  }
  setText($("#resultFilterSummary"), state.savedResults === null ? "" : filtered
    ? `${formatNumber(visible.length)} of ${formatNumber(results.length)} saved runs`
    : `${formatNumber(results.length)} saved runs`);
  const status = $("#savedResultsStatus");
  for (const selector of ["#refreshResults", "#refreshExperiments"]) {
    const refresh = $(selector);
    refresh.disabled = state.resultsLoading;
    setText(refresh, "Refresh");
    refresh.setAttribute("aria-busy", String(state.resultsLoading));
  }
  $("#savedResultsTable").setAttribute("aria-busy", String(state.resultsLoading));
  status.classList.toggle("error", Boolean(state.resultsError));
  status.setAttribute("role", state.resultsError ? "alert" : "status");
  setText(status, state.resultsLoading && state.savedResults === null ? "Loading saved results…"
    : state.resultsError ? `Could not load saved results: ${state.resultsError} Use Refresh to try again.${results.length ? " Showing the last loaded list." : ""}`
    : results.length && !visible.length ? "No matching results. Change your search or clear the filters."
    : results.length ? "" : "No saved results yet.");
  status.hidden = !status.textContent;
  $("#savedResultsTable").hidden = visible.length === 0;
  updateSavedResultsList(savedResultsMarkup(visible));
  globalThis.KPLLibraryGroups?.refreshUI();
}

function resultStorageMarkup(run) {
  const labels = {local: "Local", pending: "Archive pending", archiving: "Archiving", archived: "Archived", unavailable: "Archive missing"};
  const status = run.storage?.state;
  if (!labels[status]) return "";
  const help = status === "unavailable" ? run.storage.error || "Archived objects are missing. Restore the original objects; other results can still be archived."
    : status === "archived" ? "Source logs are stored in the archive; a small local index keeps results available."
    : status === "local" ? "Recording locally. Results are archived after recording stops."
    : "Local data is retained until the archive copy is verified. Transfers pause between chunks while an experiment runs.";
  return `<span class="result-storage ${escapeHTML(status)}" title="${escapeHTML(help)}">${labels[status]}</span>`;
}

function resultNoteMarkup(run, group = false) {
  const label = `${run.note ? "Edit" : "Add"} ${group ? "batch note" : "note"}`;
  const tag = group ? "span" : "div";
  return `<${tag} class="result-note"><button class="result-note-button secondary-button" type="button" ${group ? "data-group-note" : "data-result-note"}="${escapeHTML(run.id)}" aria-label="${escapeHTML(`${label}: ${run.name || run.id}`)}">${label}</button>${run.note ? `<span class="result-note-preview">${escapeHTML(run.note.preview)}</span>` : ""}</${tag}>`;
}

function resultIntegrityMarkup(run) {
  const active = run.active || run.state === "running" || run.state === "queued";
  const warnings = [];
  if (run.cleanupState === "failed") warnings.push("Peer cleanup failed.");
  else if (!active && ["pending", "running"].includes(run.cleanupState)) warnings.push("Peer cleanup has not been confirmed.");
  if (run.telemetryPending) warnings.push("Final logs are pending; queued work waits for delivery.");
  if (run.dataState === "incomplete") warnings.push("Experiment data may be incomplete.");
  else if (run.dataState === "unverified" || (!active && run.dataState === "collecting" && run.cleanupState !== "retained")) warnings.push("Data completeness has not been verified.");
  if (run.cleanupError) warnings.push(run.cleanupError);
  if (run.integrityError) warnings.push(run.integrityError);
  if (warnings.length) return `<span class="result-integrity">${warnings.map(escapeHTML).join(" ")}</span>`;

  let activity = "";
  if (run.cleanupState === "running") activity = "Cleaning up Peers and collecting final logs…";
  else if (run.cleanupState === "retained") activity = run.dataState === "collecting" ? "Peers retained · Recording experiment data…" : "Peers retained.";
  else if (run.state === "running" && run.dataState === "collecting") activity = "Recording experiment data…";
  return activity ? `<span class="result-activity">${escapeHTML(activity)}</span>` : "";
}

function savedResultRow(run, inBatch = false) {
  const singleBatch = !inBatch && run.batchId && run.repetitions === 1 ? savedResultBatches(state.savedResults || []).find(batch => batch.id === run.batchId) : null;
  const retry = singleBatch && !singleBatch.previousRuns.length ? appendBatchButton(singleBatch, resultLocked(run)) + retryBatchButton(singleBatch, resultLocked(run)) : "";
  if (run.missing || run.state === "missing") {
    const hint = run.retryUnavailable || "The saved result is unavailable. Retry uses the saved scenario and seed to create a new run; it does not restore the missing data.";
    return `<tr><td class="result-name" data-label="Experiment"><span class="result-item-heading">${inBatch ? "" : globalThis.KPLLibraryGroups?.selectionMarkup(resultLibraryKey(run), run.name || run.id) || ""}<strong>${escapeHTML(run.name || run.id)}</strong></span><span class="result-id">${escapeHTML(run.id)}</span><span class="result-id">Run ${formatNumber(run.iteration)} of ${formatNumber(run.repetitions)} · Result data unavailable</span></td><td data-label="State"><span class="status-pill" title="${escapeHTML(hint)}">missing</span><span class="result-integrity">${escapeHTML(hint)}</span></td><td data-label="Started">—</td><td data-label="Finished">—</td><td data-label="Actions"><div class="result-actions">${retry}${!inBatch && singleBatch ? `<button type="button" class="secondary-button" data-delete-batch="${escapeHTML(singleBatch.id)}" ${resultLocked(run) || state.deletingResultId ? "disabled" : ""}>Delete batch</button>` : ""}</div></td></tr>`;
  }
  const stateHint = run.state === "interrupted" ? "Saved by a previous Controller; this run was not resumed."
    : run.state === "unreadable" ? "Saved metadata could not be read." : run.state;
  return `<tr>
    <td class="result-name" data-label="Experiment"><span class="result-item-heading">${inBatch ? "" : globalThis.KPLLibraryGroups?.selectionMarkup(resultLibraryKey(run), run.name || run.id) || ""}<strong>${escapeHTML(run.name || run.id)}</strong></span>${inBatch ? "" : globalThis.KPLLibraryGroups?.badgeMarkup(resultLibraryKey(run)) || ""}<span class="result-id">${escapeHTML(run.id)}</span><span class="result-id result-meta">${run.repetitions > 1 || inBatch && run.iteration === 1 && run.repetitions === 1 ? `<span>Run ${formatNumber(run.iteration)} of ${formatNumber(run.repetitions)}</span>` : ""} · ${resultSourceSize(run)}${resultStorageMarkup(run)}</span>${resultNoteMarkup(run)}</td>
    <td data-label="State"><span class="status-pill ${escapeHTML(run.state)}" title="${escapeHTML(stateHint)}">${escapeHTML(run.state)}</span>${resultIntegrityMarkup(run)}</td>
    <td data-label="Started">${escapeHTML(formatResultTime(run.startedAt))}</td>
    <td data-label="Finished">${escapeHTML(formatResultTime(run.finishedAt))}</td>
    <td data-label="Actions"><div class="result-actions">${resultImagesButton(run)}${resultDownloadLink(run)}<span class="action-menu" data-action-menu="result:${escapeHTML(run.id)}"><button type="button" class="secondary-button" data-action-menu-toggle="result:${escapeHTML(run.id)}" aria-expanded="false">More<span class="visually-hidden"> actions for ${escapeHTML(run.name || run.id)}</span></button><span class="action-menu-items">${retry}<button class="delete-result-button" type="button" ${run.state === "failed" ? "data-delete-failed-result" : "data-delete-result"}="${escapeHTML(run.id)}" aria-label="${escapeHTML(`Delete saved result: ${run.name || run.id}`)}" title="${resultLocked(run) ? "Available after this run and its batch have stopped." : "Delete this run's saved result."}" ${resultLocked(run) || state.deletingResultId ? "disabled" : ""}>${state.deletingResultId === run.id ? "Deleting…" : run.state === "failed" ? "Delete failed run…" : "Delete"}</button></span></span></div></td>
  </tr>`;
}

function requestResultDeletion(id, isBatch = false) {
  if (state.deletingResultId) return;
  const run = isBatch ? savedResultBatches(state.savedResults || []).find(batch => batch.id === id)
    : (state.savedResults || []).find((result) => result.id === id);
  if (!run || (isBatch ? run.runs.some(resultLocked) : resultLocked(run))) return;
  state.pendingDelete = isBatch ? { ...run, isBatch: true } : run;
  $("#deleteResultHeading").textContent = isBatch ? "Delete result batch?" : "Delete saved result?";
  $("#deleteResultName").textContent = run.name || run.id;
  $("#deleteResultID").textContent = isBatch ? `Batch ${run.id} · ${run.runs.length} saved runs` : run.id;
  $("#deleteResultHelp").textContent = isBatch
    ? `Delete all ${run.runs.length} saved runs in this batch, including their scenarios, metadata, logs, individual analyses, and the batch mean analysis. This cannot be undone. Previously collected Prometheus and Grafana time series remain.`
    : "Delete this run's saved scenario, metadata, and event log. This cannot be undone. Previously collected Prometheus and Grafana time series remain.";
  $("#deleteResultError").textContent = "";
  $("#confirmDeleteResult").disabled = false;
  $("#confirmDeleteResult").textContent = isBatch ? "Delete batch" : "Delete result";
  $("#cancelDeleteResult").disabled = false;
  $("#deleteResultDialog").showModal();
}

async function confirmResultDeletion() {
  const run = state.pendingDelete;
  if (!run || state.deletingResultId) return;
  const latest = run.isBatch ? (state.savedResults || []).filter(result => result.batchId === run.id)
    : [(state.savedResults || []).find((result) => result.id === run.id) || run];
  if (latest.some(resultLocked) || (run.isBatch && run.runs.some(resultLocked))) {
    $("#deleteResultError").textContent = "This run or its batch is active. Stop it before deleting its saved result.";
    return;
  }
  state.deletingResultId = run.id;
  $("#deleteResultError").textContent = "";
  $("#confirmDeleteResult").disabled = true;
  $("#confirmDeleteResult").textContent = "Deleting…";
  $("#cancelDeleteResult").disabled = true;
  renderSavedResults();
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 30000);
  try {
    let deletedIDs = run.isBatch ? [] : [run.id];
    try {
      const response = await api(`/api/v1/${run.isBatch ? "result-batches" : "results"}/${encodeURIComponent(run.id)}`, { method: "DELETE", signal: controller.signal });
      if (run.isBatch) {
        if (!Array.isArray(response?.deletedIds) || response.deletedIds.some(id => typeof id !== "string" || !id)) throw new Error("Unexpected batch deletion response. Refresh the list to check.");
        deletedIDs = response.deletedIds;
      }
    } catch (error) {
      if (error.status !== 404) throw error;
    }
    for (const id of deletedIDs) {
      state.deletedResultIDs.add(id);
      globalThis.KPLResultImages?.remove(id);
    }
    if (run.isBatch) {
      globalThis.KPLResultImages?.remove(run.id);
      for (const result of state.savedResults || []) { if (result.batchId === run.id && (result.missing || result.state === "missing")) state.deletedResultIDs.add(result.id); }
    }
    state.savedResults = (state.savedResults || []).filter((result) => !state.deletedResultIDs.has(result.id));
    state.pendingDelete = null;
    $("#deleteResultDialog").close();
    showToast(`Deleted ${run.isBatch ? "result batch" : "saved result"}: ${run.name || run.id}.`);
  } catch (error) {
    $("#deleteResultError").textContent = error.name === "AbortError"
      ? "Deletion timed out; it may still finish on the Controller. Refresh the list to check, or retry the deletion."
      : error.status === 409
      ? "This result is active, belongs to an active batch, or is being downloaded. Wait for it to finish, then try again."
      : `Could not delete the ${run.isBatch ? "result batch" : "saved result"}: ${error.message}`;
  } finally {
    clearTimeout(timeout);
    state.deletingResultId = null;
    $("#confirmDeleteResult").disabled = false;
    $("#confirmDeleteResult").textContent = run.isBatch ? "Delete batch" : "Delete result";
    $("#cancelDeleteResult").disabled = false;
    renderResultViews();
    // A slow list refresh must not keep the deletion dialog locked.
    void globalThis.KPLLibraryGroups?.refresh().catch(() => {});
    void refreshSavedResults();
  }
}

function resultBulkSummary(plan, report) {
  if (!report) return "No work submitted.";
  const count = report.accepted.length;
  const label = plan.action === "analysis" ? `per-Run analysis job${count === 1 ? "" : "s"}` : `retry batch${count === 1 ? "" : "es"}`;
  const reused = report.accepted.filter(item => item.reused).length;
  return `Confirmed ${report.accepted.length} ${label}${reused ? ` (${reused} reused)` : ""}. `
    + `${report.skipped.length} skipped · ${report.failed.length} failed · ${report.unknown.length} unknown · ${report.remaining.length} not submitted.`;
}

async function requestResultBulkAction(action, keys) {
  if (state.pendingResultBulk || state.deletingResultId || state.libraryDeleting || state.scenarioSubmitting
      || state.pendingResumes?.size || state.pendingAppends?.size) throw new Error("Wait for the current result operation to finish.");
  const plan = globalThis.KPLResultBulkActions.prepare(action, [...keys], state.savedResults || []);
  const previewRuns = plan.entries.reduce((count, entry) => count + entry.runCount, 0);
  const label = action === "analysis" ? "Start selected analyses" : "Retry selected unfinished runs";
  $("#resultBulkHeading").textContent = label;
  $("#resultBulkDescription").textContent = action === "analysis"
    ? `${plan.entries.length} per-Run ${plan.entries.length === 1 ? "analysis" : "analyses"} can be submitted; ${plan.skipped.length} skipped. Analyses wait behind running experiments. Completed analyses are reused and failed analyses are retried. Batch means are separate.`
    : `${plan.entries.length} batch${plan.entries.length === 1 ? "" : "es"} with ${previewRuns} failed, canceled, interrupted or missing run${previewRuns === 1 ? "" : "s"} in this preview; ${plan.skipped.length} skipped. The server rechecks each batch. Available completed runs and previous attempts remain saved; missing data is not restored.`;
  $("#resultBulkNames").textContent = plan.entries.slice(0, 12).map(entry => `${entry.name} · ${entry.id}${action === "retry" ? ` · ${entry.runCount} unfinished` : ""}`).join("\n")
    + (plan.entries.length > 12 ? `\n…and ${plan.entries.length - 12} more.` : "")
    + (plan.skipped.length ? "\nSkipped:\n" + plan.skipped.slice(0, 6).map(entry => `${entry.name}: ${entry.reason}`).join("\n") : "");
  $("#resultBulkProgress").textContent = "Review the selection before queueing. Items are submitted in order; accepted work continues on the server.";
  $("#resultBulkReport").textContent = "";
  $("#resultBulkReport").hidden = true;
  $("#resultBulkError").textContent = "";
  $("#confirmResultBulk").disabled = !plan.entries.length;
  $("#confirmResultBulk").textContent = action === "analysis" ? "Queue analyses" : "Queue retries";
  $("#cancelResultBulk").textContent = "Cancel";
  $("#viewResultBulkQueue").hidden = true;
  return new Promise(resolve => {
    state.pendingResultBulk = {plan, resolve};
    $("#resultBulkDialog").showModal();
    $("#cancelResultBulk").focus();
  });
}

function resultBulkUpdatedAt(value) {
  const milliseconds = Date.parse(value);
  if (!Number.isFinite(milliseconds)) return null;
  const fraction = typeof value === "string" ? /\.(\d{1,9})(?:Z|[+-]\d{2}:\d{2})$/.exec(value)?.[1] || "" : "";
  return BigInt(milliseconds) * 1000000n + BigInt(fraction.padEnd(9, "0").slice(3, 9));
}

function applyResultBulkAccepted(action, accepted) {
  const value = accepted.response;
  if (action === "analysis") {
    for (const run of state.savedResults || []) if (run.id === accepted.entry.id) {
      const previous = resultBulkUpdatedAt(run.analysis?.updatedAt), received = resultBulkUpdatedAt(value.updatedAt);
      if (previous === null || received !== null && (received > previous || received === previous && run.analysis?.id === value.id)) run.analysis = value;
    }
  } else {
    state.savedResults ||= [];
    if (!state.savedResults.some(run => run.id === value.id)) state.savedResults.push(value);
    if (state.snapshot) {
      state.snapshot.experiments ||= [];
      if (!state.snapshot.experiments.some(run => run.id === value.id)) state.snapshot.experiments.push(value);
    }
  }
}

async function confirmResultBulkAction() {
  const pending = state.pendingResultBulk;
  if (!pending || state.resultBulkBusy || pending.report?.unknown.length) return;
  state.resultBulkBusy = true;
  pending.controller = new AbortController();
  $("#confirmResultBulk").disabled = true;
  $("#cancelResultBulk").textContent = "Stop submitting";
  $("#resultBulkError").textContent = "";
  renderSavedScenarios();
  renderSavedResults();
  try {
    state.resultBulkAdmissions ||= globalThis.KPLResultBulkActions.createAdmissions({api});
    const report = await state.resultBulkAdmissions.execute(pending.plan, {
      signal: pending.controller.signal,
      onProgress: progress => {
        $("#resultBulkProgress").textContent = `Submitting ${progress.index + 1}/${progress.total}: ${progress.name}`;
      },
      onAccepted: accepted => applyResultBulkAccepted(pending.plan.action, accepted),
    });
    pending.report = report;
    pending.summary = resultBulkSummary(pending.plan, report);
    $("#resultBulkProgress").textContent = pending.summary;
    const details = [
      ...report.skipped.map(item => `Skipped · ${item.name}: ${item.reason}`),
      ...report.failed.map(item => `Failed · ${item.entry.name}: ${item.message}`),
      ...report.unknown.map(item => `Unknown · ${item.entry.name}: ${item.message}`),
    ];
    $("#resultBulkReport").textContent = details.slice(0, 25).join("\n") + (details.length > 25 ? `\n…and ${details.length - 25} more.` : "");
    $("#resultBulkReport").hidden = !details.length;
    $("#resultBulkError").textContent = report.unknown.length
      ? "Outcome unknown. Inspect the execution queue and refresh results before making a new selection. No automatic retry was sent."
      : report.failed.length || report.remaining.length ? "Some work was not submitted. Retry remaining sends only items without a confirmed outcome; confirmed jobs are kept." : "";
    $("#viewResultBulkQueue").hidden = !report.accepted.length && !report.unknown.length;
  } catch (error) {
    $("#resultBulkError").textContent = error.message;
  } finally {
    state.resultBulkBusy = false;
    $("#cancelResultBulk").textContent = "Close";
    $("#confirmResultBulk").textContent = "Retry remaining";
    $("#confirmResultBulk").disabled = !pending.report || Boolean(pending.report.unknown.length)
      || !(pending.report.failed.length || pending.report.remaining.length);
    renderSavedScenarios();
    renderResultViews();
    void refreshSavedResults();
  }
}

function closeResultBulkAction() {
  if (state.resultBulkBusy) { state.pendingResultBulk?.controller?.abort(); return; }
  $("#resultBulkDialog").close();
}

function renderLibraryDeletionPlan(plan) {
  const count = plan.entries.length;
  $("#libraryDeleteHeading").textContent = plan.mode === "failed" ? `Delete ${count} failed run${count === 1 ? "" : "s"}?` : `Delete ${count} selected ${plan.scope === "scenarios" ? "scenario" : "result item"}${count === 1 ? "" : "s"}?`;
  $("#libraryDeleteDescription").textContent = plan.mode === "failed"
    ? "Delete only the failed runs listed below. Completed and other runs are kept. The Controller checks each run is still failed. Deleted run data cannot be recovered, and retrying a deleted iteration may no longer be possible. Archived copies are removed in the background. This cannot be undone."
    : plan.scope === "scenarios"
    ? "Saved scenarios will be deleted. Experiment results and your current editor draft are retained. This cannot be undone."
    : "Selected batches include all current and previous runs, batch analyses and notes. Local results are deleted now; archived copies are removed by the background worker. This cannot be undone.";
  $("#libraryDeleteNames").textContent = plan.entries.slice(0, 10).map(item => `${item.kind === "batch" ? "Batch: " : ""}${item.name} · ${item.id}`).join("\n")
    + (count > 10 ? `\n…and ${count - 10} more.` : "");
}

function focusLibrarySelectionTools(scope) {
  const tools = scope === "scenarios" ? "#scenarioGroupTools" : "#resultGroupTools";
  const targets = [document.querySelector(tools + ' [data-action-menu-toggle="library-download:' + scope + '"]'),
    document.querySelector(tools + ' [data-library-select-visible]'),
    $(scope === "scenarios" ? "#newScenario" : "#resultSearch")];
  targets.find(target => target && !target.disabled)?.focus({preventScroll: true});
}

function requestLibraryDeletion(scope, keys, failedOnly = false) {
  if (scenarioOperationBusy() || state.deletingResultId || globalThis.KPLLibraryGroups?.isBusy?.()) {
    showToast("Wait for the current library operation to finish.");
    return;
  }
  const plan = failedOnly
    ? globalThis.KPLLibraryDeletions.prepareFailedDeletion(keys, libraryGroupItems(), state.savedResults || [])
    : globalThis.KPLLibraryDeletions.prepareDeletion(scope, keys, libraryGroupItems(), state.savedResults || []);
  if (!plan.entries.length) {
    showToast("No failed runs in the selected results. Other runs are kept.");
    return false;
  }
  state.libraryDeleteScope = scope;
  state.pendingLibraryDeletion = plan;
  renderLibraryDeletionPlan(plan);
  $("#libraryDeleteError").textContent = "";
  $("#confirmLibraryDelete").textContent = failedOnly ? "Delete runs" : "Delete selected";
  $("#libraryDeleteDialog").showModal();
  $("#cancelLibraryDelete").focus();
  return true;
}

function applyLibraryDeletion(entry, runIDs) {
  if (entry.kind === "scenario") {
    state.savedScenarios = (state.savedScenarios || []).filter(item => item.id !== entry.id);
    if (state.selectedScenarioId === entry.id) state.selectedScenarioId = null;
    if (state.pendingScenarioDeleteId === entry.id) state.pendingScenarioDeleteId = null;
    return;
  }
  state.deletedResultIDs ||= new Set();
  for (const id of runIDs) {
    state.deletedResultIDs.add(id);
    globalThis.KPLResultImages?.remove?.(id);
  }
  if (entry.kind === "batch") {
    globalThis.KPLResultImages?.remove?.(entry.id);
    for (const run of state.savedResults || []) { if (run.batchId === entry.id && (run.missing || run.state === "missing")) state.deletedResultIDs.add(run.id); }
  }
}

async function confirmLibraryDeletion() {
  const plan = state.pendingLibraryDeletion;
  if (!plan || state.libraryDeleting || state.deletingResultId) return;
  state.libraryDeleting = true;
  state.deletingResultId = "library-selection";
  $("#libraryDeleteError").textContent = "";
  $("#confirmLibraryDelete").disabled = true;
  $("#cancelLibraryDelete").disabled = true;
  renderSavedScenarios();
  renderSavedResults();
  let complete = false;
  try {
    state.libraryDeletions ||= globalThis.KPLLibraryDeletions.createDeletions({api});
    const report = await state.libraryDeletions.execute(plan, {onProgress: progress => {
      $("#confirmLibraryDelete").textContent = `${progress.index + 1}/${progress.total}…`;
      $("#confirmLibraryDelete").setAttribute("aria-label", `Deleting item ${progress.index + 1} of ${progress.total}`);
    }});
    for (const {entry, runIDs} of report.deletedItems) applyLibraryDeletion(entry, runIDs);
    if (plan.scope === "results") state.savedResults = (state.savedResults || []).filter(run => !state.deletedResultIDs?.has(run.id));
    globalThis.KPLLibraryGroups?.forgetSelection?.(report.deleted);
    if (!report.failed.length && !report.remaining.length) {
      state.pendingLibraryDeletion = null;
      complete = true;
      showToast(plan.mode === "failed" ? `Deleted ${report.deleted.length} failed run${report.deleted.length === 1 ? "" : "s"}. Other runs were kept.` : `Deleted ${report.deleted.length} selected item${report.deleted.length === 1 ? "" : "s"}.`);
    } else {
      const completed = new Set(report.deleted);
      state.pendingLibraryDeletion = {...plan, entries: plan.entries.filter(entry => !completed.has(entry.key))};
      renderLibraryDeletionPlan(state.pendingLibraryDeletion);
      $("#libraryDeleteError").textContent = `${report.deleted.length} deletion${report.deleted.length === 1 ? "" : "s"} confirmed. ${report.failed.length} failed; ${report.remaining.length} not attempted.\n`
        + report.failed.slice(0, 3).map(failure => `${failure.entry.name}: ${failure.message}`).join("\n")
        + (report.failed.length > 3 ? `\n…and ${report.failed.length - 3} more failures.` : "");
      $("#libraryDeleteError").focus();
    }
  } catch (error) {
    $("#libraryDeleteError").textContent = error.message;
  } finally {
    state.libraryDeleting = false;
    state.deletingResultId = null;
    $("#confirmLibraryDelete").disabled = false;
    $("#confirmLibraryDelete").textContent = state.pendingLibraryDeletion ? "Retry delete" : "Delete selected";
    $("#confirmLibraryDelete").removeAttribute("aria-label");
    $("#cancelLibraryDelete").disabled = false;
    if (complete) $("#libraryDeleteDialog").close();
    renderSavedScenarios();
    renderResultViews();
    void Promise.resolve().then(() => globalThis.KPLLibraryGroups?.refresh({fresh: true})).catch(() => {});
    if (plan.scope === "results") void refreshSavedResults();
    else if (!state.pendingLibraryDeletion) void refreshSavedScenarios();
  }
}

async function refreshAgents(discover = false) {
  if (state.agentsRefreshing) return;
  state.agentsRefreshing = true;
  const button = $(discover ? "#discoverAgents" : "#refreshAgents"), status = $("#agentRefreshStatus");
  const buttons = [$("#refreshAgents"), $("#discoverAgents")];
  const initialIDs = new Set((state.snapshot?.agents || []).map(agent => agent.id));
  buttons.forEach(item => { item.disabled = true; });
  button.setAttribute("aria-busy", "true");
  setText(button, discover ? "Discovering…" : "Refreshing…");
  status.hidden = false;
  status.dataset.error = "false";
  setText(status, discover ? "Discovering Swarm Agents and checking registration…" : "Checking registered Agents, including offline Agents…");
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 20000);
  try {
    const result = await api(`/api/v1/agents/refresh${discover ? "?discover=true" : ""}`, { method: "POST", signal: controller.signal });
    if (!Array.isArray(result?.agents) || !Array.isArray(result?.failures)
      || !Number.isInteger(result.requested) || !Number.isInteger(result.refreshed)) throw new Error("Unexpected Agent refresh response.");
    // A heartbeat delivered over SSE while the request was in flight may be newer.
    const agents = new Map(result.agents.map(agent => [agent.id, agent]));
    for (const current of state.snapshot?.agents || []) {
      const refreshed = agents.get(current.id);
      if ((!refreshed && !initialIDs.has(current.id))
        || (refreshed && Date.parse(current.lastSeen) > Date.parse(refreshed.lastSeen))) agents.set(current.id, current);
    }
    state.snapshot = { ...(state.snapshot || {}), agents: [...agents.values()] };
    rememberAgents([...agents.keys(), ...result.failures.map(agent => agent.id)]);
    render(state.snapshot);
    status.dataset.error = String(result.failures.length > 0 || Boolean(result.discovery?.error));
    const failed = result.failures.map(agent => `${agentLabel(agent.id)}${agent.error ? ` (${agent.error})` : ""}`);
    const summary = result.requested === 0 ? "No Agents are registered. Waiting for Agents to connect."
      : `Refreshed ${result.refreshed} of ${result.requested} Agents.`;
    const discovery = result.discovery
      ? ` Discovered ${result.discovery.added} new Agents.` + (result.discovery.error ? ` ${result.discovery.error}` : "") : "";
    setText(status, summary + discovery
      + (failed.length ? ` Could not refresh: ${failed.slice(0, 3).join(", ")}${failed.length > 3 ? ` and ${failed.length - 3} more` : ""}.` : ""));
  } catch (error) {
    status.dataset.error = "true";
    setText(status, `${error.name === "AbortError" ? "Agent refresh timed out." : `Could not refresh Agents: ${error.message}`} Showing the last known status.`);
  } finally {
    clearTimeout(timeout);
    state.agentsRefreshing = false;
    buttons.forEach(item => { item.disabled = false; });
    button.setAttribute("aria-busy", "false");
    setText(button, discover ? "Discover Agents" : "Refresh");
  }
}

function renderAgents(agents) {
  globalThis.KPLAgentHosts?.beforeRender();
  globalThis.KPLAgentHosts?.update(agents);
  const resourceNow = Date.parse(state.snapshot?.generatedAt) || Date.now();
  globalThis.KPLAgentResources?.update(agents, resourceNow);
  rememberAgents(agents.map((agent) => agent.id));
  const totalRow = globalThis.KPLAgentResources?.totalRow(agents, resourceNow) || "";
  if (!agents.length) {
    setHTML($("#agentRows"), totalRow + '<tr><td colspan="10" class="empty-cell">No Agents registered.</td></tr>');
    globalThis.KPLAgentHosts?.afterRender();
    return;
  }
  setHTML($("#agentRows"), totalRow + [...agents].sort((a, b) => agentNumber(a.id) - agentNumber(b.id)).map((agent) => {
    const usage = agent.capacity ? Math.min(100, Math.round((agent.activeNodes / agent.capacity) * 100)) : 0;
    const resourceNotice = globalThis.KPLAgentResources?.notice(agent, resourceNow) || "";
    return `<tr${resourceNotice ? ' class="resource-has-notice"' : ""}>
      <td data-label="No." class="agent-number"><span class="agent-host-number">${globalThis.KPLAgentHosts?.checkbox(agent) || ""}<span>${agentNumber(agent.id)}</span></span></td>
      <td data-label="Agent"><span class="agent-name">${agentLabel(agent.id)}</span><span class="agent-id">${escapeHTML(agent.id)}</span><span class="agent-id agent-hostname" title="${escapeHTML(agent.host?.nodeId ? `Host · Docker Swarm node ID: ${agent.host.nodeId}` : "Host")}">${escapeHTML(agent.host?.hostname || agent.hostname || "—")}</span></td>
      <td data-label="State"><span class="state-dot ${escapeHTML(agent.state)}">${escapeHTML(agent.state)}</span>${agent.disabled ? '<span class="agent-capacity-note">Disabled</span>' : ""}</td>
      <td data-label="Peers">${formatNumber(agent.activeNodes)} / ${formatNumber(agent.capacity)}
        <span class="agent-capacity-note">${agent.capacityOverride > 0 ? `Override ${formatNumber(agent.capacityOverride)}` : `CLI default${agent.defaultCapacity > 0 ? ` ${formatNumber(agent.defaultCapacity)}` : ""}`}${agent.capacityPending ? " · Applying…" : ""}</span>
      </td>
      <td data-label="Capacity used"><div class="usage"><div class="usage-track"><i style="width:${usage}%"></i></div><span>${usage}%</span></div></td>
      <td data-label="KPL CPU" class="agent-resource-cell">${globalThis.KPLAgentResources?.cell(agent, "cpu", resourceNow) || "N/A"}</td>
      <td data-label="KPL Memory" class="agent-resource-cell">${globalThis.KPLAgentResources?.cell(agent, "memory", resourceNow) || "N/A"}</td>
      <td data-label="Last seen">${escapeHTML(relativeTime(agent.lastSeen))}</td>
      <td data-label="Metrics">${agentMetricsLink(agent)}</td>
      <td data-label="Settings" class="agent-settings-cell"><button class="agent-capacity-button" type="button" data-agent-capacity="${escapeHTML(agent.id)}" aria-label="${escapeHTML(`Configure ${agentLabel(agent.id)}`)}" title="${escapeHTML(`Configure ${agentLabel(agent.id)}`)}"><span aria-hidden="true">⚙️</span></button></td>
    </tr>${resourceNotice}`;
  }).join(""));
  globalThis.KPLAgentHosts?.afterRender();
}

function openAgentCapacity(id) {
  if (state.agentSettingsSaving) return;
  const agent = (state.snapshot?.agents || []).find(agent => agent.id === id);
  if (!agent) return;
  rememberAgents([id]);
  state.agentSettingsID = id;
  renderAgentAvailability(agent);
  setText($("#agentCapacityIdentity"), `${agentLabel(id)} · ${id}${agent.host?.hostname || agent.hostname ? ` · ${agent.host?.hostname || agent.hostname}` : ""}`);
  setText($("#agentCapacityCurrent"), `${formatNumber(agent.activeNodes)} occupied · ${formatNumber(agent.capacity)} current capacity${agent.state !== "online" ? " · Offline" : ""}`);
  setText($("#agentCapacityDefault"), `CLI default (${formatNumber(agent.defaultCapacity)} Peers)`);
  $("#agentCapacityMode").value = agent.capacityOverride > 0 ? "custom" : "default";
  $("#agentCapacityValue").value = agent.capacityOverride || agent.defaultCapacity;
  setText($("#agentCapacityError"), "");
  updateAgentCapacityMode();
  $("#agentCapacityDialog").showModal();
}

function updateAgentCapacityMode() {
  const agent = (state.snapshot?.agents || []).find(a => a.id === state.agentSettingsID);
  const unavailable = state.agentSettingsSaving || !(agent?.defaultCapacity > 0);
  $("#agentCapacityMode").disabled = unavailable;
  $("#saveAgentCapacity").disabled = unavailable;
  $("#agentCapacityValue").disabled = unavailable || $("#agentCapacityMode").value !== "custom";
  $("#toggleAgentEnabled").disabled = state.agentSettingsSaving;
}

function renderAgentAvailability(agent) {
  setText($("#agentAvailabilityState"), agent.disabled ? "Disabled" : "Enabled");
  setText($("#toggleAgentEnabled"), agent.disabled ? "Enable Agent" : "Disable Agent");
}

async function toggleAgentEnabled() {
  if (state.agentSettingsSaving || !state.agentSettingsID) return;
  const current = (state.snapshot?.agents || []).find(a => a.id === state.agentSettingsID);
  if (!current) return;
  state.agentSettingsSaving = true;
  setText($("#agentCapacityError"), "");
  updateAgentCapacityMode();
  for (const button of document.querySelectorAll("[data-agent-capacity-close]")) button.disabled = true;
  try {
    const agent = await api(`/api/v1/agents/${encodeURIComponent(current.id)}/enabled`, {method:"PUT", body:JSON.stringify({enabled:!!current.disabled})});
    state.snapshot = {...state.snapshot, agents:state.snapshot.agents.map(a => a.id === agent.id ? agent : a)};
    render(state.snapshot); renderAgentAvailability(agent);
    showToast(agent.disabled ? "Agent disabled. Existing Peers keep running." : "Agent enabled for placement and monitoring.");
  } catch (error) { setText($("#agentCapacityError"), error.message); }
  finally {
    state.agentSettingsSaving = false; updateAgentCapacityMode();
    for (const button of document.querySelectorAll("[data-agent-capacity-close]")) button.disabled = false;
  }
}

function closeAgentCapacity() {
  if (state.agentSettingsSaving) return;
  const id = state.agentSettingsID;
  $("#agentCapacityDialog").close();
  state.agentSettingsID = null;
  [...document.querySelectorAll("[data-agent-capacity]")].find(button => button.dataset.agentCapacity === id)?.focus();
}

async function saveAgentCapacity() {
  if (state.agentSettingsSaving || !state.agentSettingsID) return;
  const custom = $("#agentCapacityMode").value === "custom";
  const capacity = custom ? Number($("#agentCapacityValue").value) : null;
  if (custom && (!Number.isSafeInteger(capacity) || capacity < 1)) {
    setText($("#agentCapacityError"), "Enter a positive whole number of Peers.");
    $("#agentCapacityValue").focus();
    return;
  }
  const id = state.agentSettingsID;
  state.agentSettingsSaving = true;
  setText($("#agentCapacityError"), "");
  $("#agentCapacityMode").disabled = true;
  $("#saveAgentCapacity").disabled = true;
  setText($("#saveAgentCapacity"), "Saving…");
  for (const button of document.querySelectorAll("[data-agent-capacity-close]")) button.disabled = true;
  updateAgentCapacityMode();
  let saved = false;
  try {
    const agent = await api(`/api/v1/agents/${encodeURIComponent(id)}/capacity`, { method: "PUT", body: JSON.stringify({capacity}) });
    if (state.snapshot) {
      state.snapshot = { ...state.snapshot, agents: (state.snapshot.agents || []).map(current => current.id === id ? agent : current) };
      render(state.snapshot);
    }
    saved = true;
    showToast(agent.state !== "online" ? "Capacity saved. Applies when this Agent reconnects."
      : agent.capacityPending ? "Capacity saved. Applying to the Agent…" : "Agent capacity saved.");
  } catch (error) {
    setText($("#agentCapacityError"), error.message);
  } finally {
    state.agentSettingsSaving = false;
    $("#agentCapacityMode").disabled = false;
    $("#saveAgentCapacity").disabled = false;
    setText($("#saveAgentCapacity"), "Save capacity");
    for (const button of document.querySelectorAll("[data-agent-capacity-close]")) button.disabled = false;
    updateAgentCapacityMode();
    if (saved) closeAgentCapacity();
  }
}

function safeAgentMetricsURL(value) {
  if (typeof value !== "string" || !value || value.trim() !== value) return "";
  try {
    const url = new URL(value);
    const port = url.port ? Number(url.port) : (url.protocol === "https:" ? 443 : 80);
    const host = url.hostname.replace(/^\[|\]$/g, "").replace(/\.$/, "").toLowerCase();
    const localHost = host === "localhost" || host === "localhost.localdomain" || host.endsWith(".localhost") || host === "0.0.0.0" || host === "::" || host === "::1" || host.startsWith("127.") || host.startsWith("::ffff:7f");
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || !url.hostname || localHost || url.pathname !== "/metrics" || url.search || url.hash || value.includes("#") || !Number.isInteger(port) || port < 1 || port > 65535) return "";
    return url.href;
  } catch {
    return "";
  }
}

function agentMetricsLink(agent) {
  const href = safeAgentMetricsURL(agent?.metricsUrl);
  if (!href) return "";
  const name = agentLabel(agent.id);
  return `<a class="agent-metrics-link" href="${escapeHTML(href)}" target="_blank" rel="noopener noreferrer" title="${escapeHTML(`Open ${name} metrics in a new tab`)}">Metrics<span class="visually-hidden"> for ${escapeHTML(name)} (opens in a new tab)</span></a>`;
}

function renderEvents(events) {
  const recent = events.slice(-40).reverse();
  if (!recent.length) {
    setHTML($("#eventList"), '<li class="empty-copy">No events collected.</li>');
    return;
  }
  setHTML($("#eventList"), recent.map((event) => {
    const latency = event.fields?.latencyAvailable === false ? "latency unavailable" : event.latencyMs > 0 ? `${formatNumber(event.latencyMs, 1)} ms` : "";
    const nodePrefix = event.runId ? `${event.runId}-` : "";
    const nodeLabel = nodePrefix && event.nodeId?.startsWith(nodePrefix) ? event.nodeId.slice(nodePrefix.length) : event.nodeId;
    const direction = event.fields?.direction;
    const peerArrow = direction === "send" ? "→" : direction === "drop" ? "⇢" : "←";
    const controlEntries = Number(event.fields?.controlEntries);
    const messageIDs = Number(event.fields?.messageIdCount);
    const peerExchange = Number(event.fields?.peerExchangeCount);
    const control = event.fields?.controlType ? [
      Number.isFinite(controlEntries) ? `${controlEntries} ${controlEntries === 1 ? "entry" : "entries"}` : "",
      Number.isFinite(messageIDs) && messageIDs > 0 ? `${messageIDs} message IDs` : "",
      Number.isFinite(peerExchange) && peerExchange > 0 ? `${peerExchange} PX records` : "",
    ].filter(Boolean).join(" · ") : "";
    const detail = [nodeLabel, event.remotePeerId ? `${peerArrow} ${event.remotePeerId.slice(0, 10)}` : "", control, latency].filter(Boolean).join(" · ");
    const runID = event.runId ? `<small class="event-run-id" title="${escapeHTML(`Experiment ID: ${event.runId}`)}">Experiment · ${escapeHTML(event.runId)}</small>` : "";
    return `<li class="event-item"><time datetime="${escapeHTML(event.timestamp)}">${new Date(event.timestamp).toLocaleTimeString("en-US", { hour12: false })}</time><span class="event-type" title="${escapeHTML(event.type)}">${escapeHTML(event.type)}</span><span class="event-summary" title="${escapeHTML(detail)}">${escapeHTML(detail)}</span>${runID}</li>`;
  }).join(""));
}

function svgElement(tag, attributes = {}, text) {
  const element = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attributes)) element.setAttribute(key, value);
  if (text !== undefined) element.textContent = text;
  return element;
}

function setTopologyEnabled(enabled) {
  const topology = state.topology;
  if (topology.enabled === enabled) return;
  topology.enabled = enabled;
  topology.loading = enabled;
  $("#topologyEnabled").checked = enabled;
  setText($("#topologyEnabledState"), enabled ? "On" : "Off");
  pauseStream();
  stopTopologyMotion();
  if (!enabled) {
    topology.graph = null;
    topology.layout = {};
    topology.signature = topology.domSignature = null;
    topology.selected = topology.hovered = topology.drag = null;
    topology.autoFit = true;
    $("#topology").replaceChildren();
    $("#topology").classList.remove("is-panning");
    setHTML($("#topologyDetails"), '<p class="topology-detail-hint">Hover over or select a Peer to inspect its relationships.</p>');
    $("#clearTopologySelection").disabled = true;
    if (state.snapshot) {
      const population = state.snapshot.topology || peerPopulation(state.snapshot.nodes || []);
      state.snapshot = { ...state.snapshot, nodes: [], edges: [], topology: { ...population, included: false } };
    }
  }
  setText($("#connectionMetric"), enabled ? "Transport links: N/A · Loading topology" : "Transport links: N/A · Overview off");
  renderTopology(state.snapshot?.nodes || [], state.snapshot?.edges || []);
  connectStream();
}

function renderTopology(nodes, edges) {
  const topology = state.topology;
  stopTopologyMotion();
  const waiting = topology.loading || state.snapshot?.topology?.included === false;
  const visible = topology.enabled !== false && !waiting;
  $("#topologyContent").hidden = !visible;
  $("#topologyNotice").hidden = visible;
  if (!visible) {
    const population = state.snapshot?.topology;
    setText($("#topologyNotice"), topology.enabled === false
      ? "Overview is off. Turn it on to load the live topology."
      : "Loading topology…");
    setText($("#topologyLinkCount"), (population ? peerPopulationLabel(population) + " · " : "")
      + (topology.enabled === false ? "Overview off" : "Loading topology…"));
    return;
  }
  ({ nodes, edges } = topologyData(nodes, edges, state.snapshot?.agents || []));
  const populationLabel = peerPopulationLabel(peerPopulation(nodes));
  if (isDashboardPanelHidden("network")) {
    const links = filterTopologyEdges(nodes, edges, topology.filters).length;
    setText($("#topologyLinkCount"), `${populationLabel} · ${formatNumber(links)} visible links`);
    return;
  }
  rememberAgents(nodes.map((node) => node.agentId));
  if (!nodes.some((node) => node.id === topology.selected)) topology.selected = null;
  if (!nodes.some((node) => node.id === topology.hovered)) topology.hovered = null;
  const topicSelect = $("#topologyTopic");
  const topics = observedTopologyTopics(nodes, edges);
  if (topology.filters.topic && !topics.includes(topology.filters.topic)) topics.push(topology.filters.topic);
  const topicOptions = ["", ...topics];
  if (JSON.stringify([...topicSelect.options].map((option) => option.value)) !== JSON.stringify(topicOptions)) {
    topicSelect.replaceChildren(...topicOptions.map((topic) => {
      const option = document.createElement("option");
      option.value = topic;
      option.textContent = topic || "All topics";
      return option;
    }));
  }
  topicSelect.value = topology.filters.topic;
  const connections = filterTopologyEdges(nodes, edges, topology.filters);
  const agents = (state.snapshot?.agents || []).filter(agent => !agent.disabled).sort((a, b) => agentNumber(a.id) - agentNumber(b.id));
  const svg = $("#topology");
  const focusedNodeID = document.activeElement?.closest?.("[data-node-id]")?.dataset.nodeId;
  const width = svg.clientWidth || 1000, height = svg.clientHeight || 560;
  const layout = layoutTopology(nodes, agents, topology.layout, width);
  const signature = JSON.stringify([
    nodes.map((node) => [node.id, node.agentId]).sort(),
    connections.map((edge) => [edge.source, edge.target, edge.protocol, edge.topics]).sort(),
    layout.groups.map((group) => group.id), layout.bounds,
  ]);
  const changed = topology.signature !== signature;
  topology.signature = signature;
  const domSignature = JSON.stringify([
    signature, width, height,
    nodes.map((node) => [node.id, node.role, node.state, layout.positions.get(node.id).slot]).sort(),
    connections.map((edge) => [edge.source, edge.target, edge.protocol, edge.topics, edge.reportedBy, Object.entries(edge.topicReports).sort()]).sort(),
    layout.groups.map((group) => [group.id, group.count]),
  ]);
  const reuseElements = topology.domSignature === domSignature;
  topology.domSignature = domSignature;
  const previous = topology.graph;
  const graph = { nodes, edges: connections, ...layout, width, height,
    peerElements: reuseElements ? previous.peerElements : [],
    edgeElements: reuseElements ? previous.edgeElements : [] };
  topology.graph = graph;
  if (changed) {
    reheatTopologyLayout(graph);
    // Respect reduced motion without sacrificing a readable initial layout.
    // User-paused layouts retain their existing positions instead.
    if (topology.motion.reduced && !topology.motion.overridden) {
      for (let i = 0; i < 36; i++) stepTopologyLayout(graph, connections, { pinnedID: topology.selected });
    }
  }
  $("#topologyEmpty").hidden = nodes.length > 0;
  setText($("#topologyLinkCount"), `${populationLabel} · ${formatNumber(connections.length)} visible links`);
  const observed = nodes.filter((node) => node.overlayObservedAt && !node.overlayObservedAt.startsWith("0001-")).length;
  setText($("#topologyReportStatus"), nodes.length && observed < nodes.length
    ? `Overlay reports: ${observed}/${nodes.length} Peers. Waiting for reports from the remaining Peers; older Peers may report transport only.`
    : "Each slice is an Agent. Peers arrange around their visible connections; lines show relationships, not packet traffic.");
  if (!reuseElements) {
    svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
    const world = svgElement("g", { id: "topologyWorld" });
    svg.replaceChildren(world);
    for (const [index, group] of layout.groups.entries()) {
      const background = svgElement("g", { class: "topology-agent", style: `--sector-hue: ${200 + (index % 4) * 17}` });
      background.append(svgElement("path", { d: topologySectorPath(group), class: "topology-agent-background" }));
      const label = svgElement("g", { class: "topology-agent-heading", transform: `translate(${group.labelX} ${group.labelY})` });
      label.append(svgElement("rect", { x: -21, y: -18, width: 42, height: 32, rx: 11, class: "topology-agent-badge" }));
      label.append(svgElement("text", { x: 0, y: 5, "text-anchor": "middle", class: "topology-label", "aria-label": `Agent ${agentNumber(group.id)}` }, agentNumber(group.id)));
      label.append(svgElement("text", { x: 0, y: 31, "text-anchor": "middle", class: "topology-agent-count" }, `${group.count} Peers`));
      label.append(svgElement("title", {}, `Agent ${agentNumber(group.id)} · ${group.id}`));
      background.append(label);
      world.append(background);
    }
    // Paint low-emphasis transport/routing relations below the GossipSub mesh.
    const order = { transport: 0, kademlia: 1, gossipsub: 2 };
    for (const edge of [...connections].sort((a, b) => order[a.protocol] - order[b.protocol])) {
      const path = svgElement("path", {
        class: `topology-edge ${edge.protocol}`, "data-source": edge.source, "data-target": edge.target,
      });
      const layer = edge.protocol === "gossipsub" ? "GossipSub mesh" : edge.protocol === "kademlia" ? "Kademlia routing" : "Transport";
      const reports = edge.protocol === "gossipsub" && edge.topics.length
        ? edge.topics.map((topic) => `${topic}: ${(edge.topicReports[topic] || []).join(", ") || "reporter not available"}`).join("\n")
        : edge.reportedBy.join(", ") || "reporter not available";
      path.append(svgElement("title", {}, `${layer}: ${edge.source} — ${edge.target}\nReported by: ${reports}`));
      world.append(path);
      graph.edgeElements.push({ element: path, edge });
    }
    if (layout.groups.length) {
      const { cx, cy } = layout.groups[0];
      const hub = svgElement("g", { class: "topology-hub", transform: `translate(${cx} ${cy})` });
      hub.append(svgElement("title", {}, populationLabel));
      hub.append(svgElement("circle", { r: 32 }));
      hub.append(svgElement("text", { "text-anchor": "middle", y: 2, class: "topology-hub-count" }, formatNumber(nodes.length)));
      hub.append(svgElement("text", { "text-anchor": "middle", y: 17, class: "topology-hub-label" }, "TOTAL"));
      world.append(hub);
    }
    for (const node of nodes) {
      const point = layout.positions.get(node.id);
      const mode = node.state === "starting" ? "starting" : node.state !== "ready" ? "issue" : node.role === "boot" ? "boot" : "worker";
      const peer = svgElement("g", {
        class: "topology-peer", "data-node-id": node.id, tabindex: 0, role: "button",
        "aria-label": `Peer ${point.slot}, Agent ${agentNumber(node.agentId)}: ${node.id}, ${node.state}`,
        "aria-pressed": String(topology.selected === node.id),
      });
      peer.append(svgElement("circle", { r: 17, class: "topology-hit-area" }));
      peer.append(svgElement("circle", { r: node.role === "boot" ? 8 : 6.5, class: `topology-node ${mode}` }));
      peer.append(svgElement("text", { x: 0, y: 20, "text-anchor": "middle", class: "topology-slot" }, point.slot));
      peer.append(svgElement("title", {}, `${node.id}\nAgent ${agentNumber(node.agentId)} · ${node.role} · ${node.state}\nSelect to inspect relationships and Peer details.`));
      world.append(peer);
      graph.peerElements.push({ element: peer, id: node.id });
    }
  }
  paintTopologyPositions();
  if (topology.autoFit) topology.camera = fitTopologyCamera(layout.bounds, width, height);
  applyTopologyCamera();
  highlightTopology();
  if (!reuseElements && focusedNodeID) {
    [...svg.querySelectorAll("[data-node-id]")].find((peer) => peer.dataset.nodeId === focusedNodeID)?.focus({ preventScroll: true });
  }
  updateTopologyMotionControl();
  startTopologyMotion();
}

function paintTopologyPositions() {
  const graph = state.topology.graph;
  if (!graph) return;
  for (const { element, id } of graph.peerElements) {
    const point = graph.positions.get(id);
    element.setAttribute("transform", `translate(${point.x} ${point.y})`);
  }
  for (const { element, edge } of graph.edgeElements) {
    const a = graph.positions.get(edge.source), b = graph.positions.get(edge.target);
    const dx = b.x - a.x, dy = b.y - a.y, distance = Math.max(1, Math.hypot(dx, dy));
    const bend = edge.protocol === "kademlia" ? -12 : edge.protocol === "gossipsub" ? 12 : 0;
    element.setAttribute("d", `M ${a.x} ${a.y} Q ${(a.x + b.x) / 2 - dy / distance * bend} ${(a.y + b.y) / 2 + dx / distance * bend} ${b.x} ${b.y}`);
  }
}

function stopTopologyMotion() {
  const motion = state.topology.motion;
  if (motion.frame !== null) cancelAnimationFrame(motion.frame);
  motion.frame = null;
}

function startTopologyMotion() {
  const topology = state.topology, motion = topology.motion;
  if (topology.enabled === false || topology.loading || !motion.enabled || document.hidden || isDashboardPanelHidden("network") || !topology.graph?.nodes.length || motion.frame !== null) return;
  motion.frame = requestAnimationFrame(animateTopology);
}

function animateTopology(timestamp) {
  const topology = state.topology, motion = topology.motion;
  motion.frame = null;
  if (topology.enabled === false || topology.loading || !motion.enabled || document.hidden || isDashboardPanelHidden("network") || !topology.graph) return;
  // Cap work at 30 frames/s and avoid a jump after a background-tab pause.
  if (topology.drag || timestamp - motion.lastFrame < 1000 / 30) { startTopologyMotion(); return; }
  motion.lastFrame = timestamp;
  const moving = stepTopologyLayout(topology.graph, topology.graph.edges, { pinnedID: topology.hovered || topology.selected });
  paintTopologyPositions();
  if (moving) startTopologyMotion();
}

function updateTopologyMotionControl() {
  const button = $("#topologyMotion"), motion = state.topology.motion;
  setText(button, motion.enabled ? "Pause motion" : "Resume motion");
  button.setAttribute("aria-pressed", String(!motion.enabled));
}

function applyTopologyCamera() {
  const { x, y, scale } = state.topology.camera;
  $("#topologyWorld")?.setAttribute("transform", `translate(${x} ${y}) scale(${scale})`);
  $("#topologyZoomLevel").textContent = `${Math.round(scale * 100)}%`;
}

function fitTopology() {
  const graph = state.topology.graph;
  if (!graph) return;
  state.topology.autoFit = true;
  state.topology.camera = fitTopologyCamera(graph.bounds, graph.width, graph.height);
  applyTopologyCamera();
}

function zoomTopology(factor, point) {
  const topology = state.topology, graph = topology.graph;
  if (!graph) return;
  const anchor = point || { x: graph.width / 2, y: graph.height / 2 };
  const camera = topology.camera;
  const scale = Math.max(0.01, Math.min(8, camera.scale * factor));
  const ratio = scale / camera.scale;
  topology.camera = { x: anchor.x - (anchor.x - camera.x) * ratio, y: anchor.y - (anchor.y - camera.y) * ratio, scale };
  topology.autoFit = false;
  applyTopologyCamera();
}

function highlightTopology() {
  const topology = state.topology, graph = topology.graph;
  if (!graph) return;
  const focused = topology.hovered || topology.selected;
  const neighbors = new Set([focused]);
  for (const edge of graph.edges) {
    if (edge.source === focused) neighbors.add(edge.target);
    if (edge.target === focused) neighbors.add(edge.source);
  }
  for (const edge of document.querySelectorAll(".topology-edge")) {
    const connected = edge.dataset.source === focused || edge.dataset.target === focused;
    edge.classList.toggle("is-active", Boolean(focused && connected));
    edge.classList.toggle("is-muted", Boolean(focused && !connected));
  }
  for (const peer of document.querySelectorAll(".topology-peer")) {
    peer.classList.toggle("is-selected", peer.dataset.nodeId === focused);
    peer.classList.toggle("is-muted", Boolean(focused && !neighbors.has(peer.dataset.nodeId)));
    peer.setAttribute("aria-pressed", String(peer.dataset.nodeId === topology.selected));
  }
  $("#clearTopologySelection").disabled = !topology.selected;
  renderTopologyDetails(graph.nodes.find((node) => node.id === focused));
}

function renderTopologyDetails(node) {
  const details = $("#topologyDetails");
  if (!node) {
    setHTML(details, '<p class="topology-detail-hint">Hover over a Peer to highlight its visible neighbors. Select it to keep the details open. Drag the background to pan; use + / − or Ctrl + scroll to zoom.</p>');
    return;
  }
  const graph = state.topology.graph;
  const edges = graph.edges.filter((edge) => edge.source === node.id || edge.target === node.id);
  const layers = { kademlia: "Kademlia routing", gossipsub: "GossipSub mesh", transport: "Transport" };
  const metadata = node.metadata || {};
  const scores = Object.values(node.peerScores || {}).filter(Number.isFinite);
  const scoreSummary = metadata.scoreEnabled === "false" ? "Disabled" : scores.length
    ? `${formatNumber(scores.length)} scores · Average: ${(scores.reduce((sum, score) => sum + score, 0) / scores.length).toFixed(2)}`
    : "0 scores · Average: N/A";
  const pubsub = metadata.pubsubEnabled === "false" ? "Off" : `${metadata.pubsubRouter || "pubsub"} / ${metadata.topicMode || "subscribe"}`;
  const dht = metadata.dhtEnabled === "false" ? "Off" : metadata.dhtMode || "server";
  const entries = [
    ["Node ID", node.id], ["Peer ID", node.peerId || "Not reported"],
    ["Placement", `Agent ${agentNumber(node.agentId)} · Peer ${graph.positions.get(node.id).slot} · ${node.group || node.role || "—"}`],
    ["State / profile", `${node.state} · ${node.type || node.role || "—"}${node.profile ? ` · ${node.profile}` : ""}`],
    ["Overlay observed", formatResultTime(node.overlayObservedAt)],
    ["Reported peers", `${(node.routingPeers || []).length} routing · ${Object.values(node.meshPeers || {}).reduce((sum, peers) => sum + (peers || []).length, 0)} mesh memberships · ${(node.connectedPeers || []).length} transport`],
    ["Peer scores", scoreSummary], ["PubSub router / topic mode", pubsub], ["DHT mode", dht],
    ["Topics", metadata.topics || "No topics reported"], ["Runtime", metadata.runtime || "Not reported"],
  ];
  if (metadata.containerId) entries.push(["Container ID", metadata.containerId]);
  let network = {};
  try { network = JSON.parse(metadata.network || "{}"); } catch { /* Legacy metadata can omit network settings. */ }
  if (!network || typeof network !== "object") network = {};
  const shaping = [network.delay && `delay ${network.delay}`, network.jitter && `jitter ${network.jitter}`, network.lossPercent != null && `loss ${network.lossPercent}%`, network.rateMbps > 0 && `${network.rateMbps} Mbps`].filter(Boolean).join(" · ");
  if (shaping) entries.push(["Configured network", shaping]);
  if (node.error) entries.push(["Error", node.error]);
  const relations = edges.map((edge) => {
    const other = graph.nodes.find((candidate) => candidate.id === (edge.source === node.id ? edge.target : edge.source));
    const slot = graph.positions.get(other.id).slot;
    const reports = topologyReportSummary(edge, node.id);
    return `<li><i class="link-key ${edge.protocol}" aria-hidden="true"></i><span><strong>${escapeHTML(layers[edge.protocol])}</strong> · Agent ${agentNumber(other.agentId)} / Peer ${slot}<small>${escapeHTML(other.id)} · ${escapeHTML(reports)}</small></span></li>`;
  }).join("");
  setHTML(details, `<dl class="topology-detail-grid">${entries.map(([label, value]) => `<div><dt>${escapeHTML(label)}</dt><dd>${escapeHTML(value)}</dd></div>`).join("")}</dl><div class="topology-neighbors"><h3>Visible relationships (${edges.length})</h3>${relations ? `<ul>${relations}</ul>` : '<p class="topology-detail-hint">No relationships match the current layer and topic filters.</p>'}</div>`);
}

function setupTopologyControls() {
  $("#topologyEnabled").addEventListener("change", event => setTopologyEnabled(event.target.checked));
  const motion = state.topology.motion;
  const preference = window.matchMedia?.("(prefers-reduced-motion: reduce)");
  const applyPreference = () => {
    motion.reduced = Boolean(preference?.matches);
    if (!motion.overridden) motion.enabled = !motion.reduced;
    updateTopologyMotionControl();
    if (!motion.enabled) stopTopologyMotion();
    else startTopologyMotion();
  };
  applyPreference();
  preference?.addEventListener("change", applyPreference);
  $("#topologyMotion").addEventListener("click", () => {
    motion.overridden = true;
    motion.enabled = !motion.enabled;
    updateTopologyMotionControl();
    if (!motion.enabled) stopTopologyMotion();
    else {
      if (state.topology.graph) reheatTopologyLayout(state.topology.graph, 0.3);
      startTopologyMotion();
    }
  });
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) stopTopologyMotion();
    else startTopologyMotion();
  });
  window.addEventListener("pagehide", stopTopologyMotion);
  for (const protocol of ["transport", "kademlia", "gossipsub"]) {
    $(`#show${protocol}`).addEventListener("change", (event) => {
      state.topology.filters[protocol] = event.target.checked;
      if (state.snapshot) renderTopology(state.snapshot.nodes || [], state.snapshot.edges || []);
    });
  }
  $("#topologyTopic").addEventListener("change", (event) => {
    state.topology.filters.topic = event.target.value;
    if (state.snapshot) renderTopology(state.snapshot.nodes || [], state.snapshot.edges || []);
  });
  $("#topologyZoomIn").addEventListener("click", () => zoomTopology(1.25));
  $("#topologyZoomOut").addEventListener("click", () => zoomTopology(0.8));
  $("#topologyFit").addEventListener("click", fitTopology);
  $("#clearTopologySelection").addEventListener("click", () => { state.topology.selected = null; state.topology.hovered = null; highlightTopology(); });
  const svg = $("#topology");
  const focusPeer = (event) => event.target.closest("[data-node-id]")?.dataset.nodeId || null;
  svg.addEventListener("pointerover", (event) => { state.topology.hovered = focusPeer(event); highlightTopology(); });
  svg.addEventListener("pointerleave", () => { state.topology.hovered = null; highlightTopology(); });
  svg.addEventListener("focusin", (event) => { state.topology.hovered = focusPeer(event); highlightTopology(); });
  svg.addEventListener("focusout", () => { state.topology.hovered = null; highlightTopology(); });
  const selectPeer = (id) => { state.topology.selected = state.topology.selected === id ? null : id; highlightTopology(); };
  svg.addEventListener("click", (event) => {
    if (state.topology.suppressClick) { state.topology.suppressClick = false; return; }
    const id = focusPeer(event);
    if (id) selectPeer(id);
  });
  svg.addEventListener("keydown", (event) => {
    const id = focusPeer(event);
    if (id && (event.key === "Enter" || event.key === " ")) { event.preventDefault(); selectPeer(id); }
    if (event.key === "Escape") { state.topology.selected = null; state.topology.hovered = null; highlightTopology(); }
  });
  svg.addEventListener("pointerdown", (event) => {
    state.topology.suppressClick = false;
    if (event.button !== 0 || focusPeer(event)) return;
    state.topology.drag = { id: event.pointerId, x: event.clientX, y: event.clientY, camera: { ...state.topology.camera } };
    svg.setPointerCapture(event.pointerId);
    svg.classList.add("is-panning");
  });
  svg.addEventListener("pointermove", (event) => {
    const drag = state.topology.drag;
    if (!drag || drag.id !== event.pointerId) return;
    const dx = event.clientX - drag.x, dy = event.clientY - drag.y;
    if (Math.hypot(dx, dy) > 3) state.topology.suppressClick = true;
    state.topology.camera = { ...drag.camera, x: drag.camera.x + dx, y: drag.camera.y + dy };
    state.topology.autoFit = false;
    applyTopologyCamera();
  });
  const finishPan = () => { state.topology.drag = null; svg.classList.remove("is-panning"); };
  svg.addEventListener("pointerup", finishPan);
  svg.addEventListener("pointercancel", finishPan);
  svg.addEventListener("lostpointercapture", finishPan);
  svg.addEventListener("wheel", (event) => {
    if (!event.ctrlKey && !event.metaKey) return;
    event.preventDefault();
    const rect = svg.getBoundingClientRect();
    zoomTopology(Math.exp(-event.deltaY * 0.005), { x: event.clientX - rect.left, y: event.clientY - rect.top });
  }, { passive: false });
}

function scenarioSubmissionKey(payload) {
 // Restore once per page; null records a receipt already confirmed here.
 let previous=state.scenarioSubmissionReceipt;
 if(previous===undefined)try {previous=JSON.parse(sessionStorage.getItem("kpl.pending-submission"))} catch {}
 if(previous?.payload===payload&&previous.key){state.scenarioSubmissionReceipt=previous;return previous.key;}
 const key=globalThis.crypto?.randomUUID?.() || `request-${Date.now()}-${Math.random().toString(36).slice(2)}`;
 state.scenarioSubmissionReceipt={payload,key};
 try {sessionStorage.setItem("kpl.pending-submission",JSON.stringify(state.scenarioSubmissionReceipt))} catch {}
 return key;
}

async function submitScenarioRun() {
  if (scenarioOperationBusy() || globalThis.KPLLibraryGroups?.isBusy?.()) return;
  const error = $("#scenarioError");
  const repetitions = Number($("#runRepetitions").value);
  if (!Number.isInteger(repetitions) || repetitions < 1 || repetitions > 100) {
    error.textContent = "Enter a whole number of runs from 1 to 100.";
    $("#runRepetitions").focus();
    return;
  }
  const selectedKeys = globalThis.KPLLibraryGroups?.getSelection?.("scenarios");
  if (selectedKeys) {
    if (!selectedKeys.length) return;
    const selected = new Set(selectedKeys);
    const scenarios = (state.savedScenarios || []).filter(item => selected.has(`scenario:${item.id}`));
    if (scenarios.length !== selected.size) {
      error.textContent = "Refresh the saved scenario list and select the scenarios again.";
      return;
    }
    await submitSelectedScenarioRuns(scenarios, repetitions);
    return;
  }
  const editorVersion = state.scenarioEditorVersion;
  state.scenarioSubmitting = true;
  state.pendingScenarioDeleteId = null;
  state.scenarioActionError = "";
  error.textContent = "";
  renderSavedScenarios();
  try {
    const scenarioId = state.selectedScenarioId;
    const payload=JSON.stringify({scenario: $("#scenarioText").value,repetitions,...(scenarioId ? {scenarioId} : {})});
    const submissionKey=scenarioSubmissionKey(payload);
    const run = await scenarioRequest("/api/v1/experiments", {
      method: "POST",
      headers: { "Content-Type": "application/json", "Idempotency-Key": submissionKey },
      body: payload,
    }, "run");
    if (typeof run?.id !== "string" || !run.id) {
      throw new Error("Unexpected experiment response. Keep the scenario and Runs unchanged and choose Run again to confirm the submission.");
    }
    state.scenarioSubmissionReceipt=null;
    try {sessionStorage.removeItem("kpl.pending-submission")} catch {}
    if (state.scenarioEditorVersion === editorVersion && $("#scenarioDialog").open) {
      $("#scenarioDialog").close();
      globalThis.KPLDashboardTabs?.show("experiments");
    }
    showToast(run.state === "queued"
      ? `Queued ${repetitions > 1 ? `${repetitions} runs` : "experiment"}: ${run.name}. ${run.queuePosition > 0 ? `${run.queuePosition} task${run.queuePosition === 1 ? "" : "s"} ahead.` : "Waiting to start."}`
      : repetitions > 1 ? `Queued ${repetitions} runs: ${run.name}.` : `Submitted experiment: ${run.name}.`);
    if (scenarioId) {
      // Submission already succeeded. Refresh the server-assigned membership
      // without making a slow or failed group read look like a failed run.
      void Promise.resolve().then(() => globalThis.KPLLibraryGroups?.refresh({fresh: true})).catch(() => {});
    }
  } catch (caught) {
    error.textContent = caught.message;
  } finally {
    state.scenarioSubmitting = false;
    renderSavedScenarios();
  }
}

async function submitSelectedScenarioRuns(scenarios, repetitions) {
  const error = $("#scenarioError"), editorVersion = state.scenarioEditorVersion;
  state.scenarioSubmitting = true;
  state.pendingScenarioDeleteId = null;
  state.scenarioActionError = "";
  error.textContent = "";
  renderSavedScenarios();
  try {
    if (!state.scenarioRunQueue) {
      let storage;
      try { storage = globalThis.sessionStorage; } catch {}
      state.scenarioRunQueue = globalThis.KPLScenarioRunQueue.createQueue({request: scenarioRequest, storage});
    }
    const result = await state.scenarioRunQueue.submit(scenarios, repetitions, progress => {
      state.scenarioRunProgress = progress;
      $("#runScenario").textContent = `${progress.accepted + 1}/${progress.total}…`;
      $("#runScenario").setAttribute("aria-label", `Submitting scenario ${progress.accepted + 1} of ${progress.total}`);
    });
    if (state.scenarioEditorVersion === editorVersion && $("#scenarioDialog").open) {
      $("#scenarioDialog").close();
      globalThis.KPLDashboardTabs?.show("experiments");
    }
    showToast(`Queued ${result.runs} runs from ${result.scenarios} selected scenario${result.scenarios === 1 ? "" : "s"}. Submissions run in order.`);
  } catch (caught) {
    error.textContent = caught.message;
  } finally {
    state.scenarioSubmitting = false;
    state.scenarioRunProgress = null;
    renderSavedScenarios();
    // A partial submission can also have inherited saved scenario groups.
    void Promise.resolve().then(() => globalThis.KPLLibraryGroups?.refresh({fresh: true})).catch(() => {});
  }
}

function openScenarioEditor() {
  cancelScenarioFileImport();
  state.scenarioEditorVersion++;
  $("#scenarioDialog").showModal();
  renderSavedScenarios();
  refreshSavedScenarios();
}

function closeScenarioEditor() {
  cancelScenarioFileImport();
  $("#scenarioDialog").close("cancel");
}

function handleScenarioNameKeydown(event) {
  if (event.key !== "Enter" || event.isComposing) return;
  event.preventDefault();
  if (!scenarioOperationBusy()) saveEditedScenario(false);
}

function showToast(message) {
  const toast = $("#toast");
  toast.textContent = message;
  toast.classList.add("show");
  setTimeout(() => toast.classList.remove("show"), 2600);
}

$("#scenarioText").value = defaultScenario;
$("#livePeerGroup")?.addEventListener("change", event => selectLivePeerGroup(event.target.value));
try { localStorage.removeItem("kpl-api-token"); } catch { /* Legacy credential cleanup. */ }
$("#logout").addEventListener("click", logout);
window.addEventListener("pageshow", event => {
  if (event.persisted) void api("/api/v1/auth/session").catch(() => {});
});
$("#agentCapacityForm").addEventListener("submit", event => { event.preventDefault(); void saveAgentCapacity(); });
$("#agentCapacityMode").addEventListener("change", updateAgentCapacityMode);
$("#toggleAgentEnabled").addEventListener("click", () => void toggleAgentEnabled());
$("#agentCapacityDialog").addEventListener("cancel", event => { event.preventDefault(); closeAgentCapacity(); });
for (const button of document.querySelectorAll("[data-agent-capacity-close]")) button.addEventListener("click", closeAgentCapacity);
for (const id of ["#refreshResults", "#refreshExperiments"]) $(id).addEventListener("click", () => {
  void globalThis.KPLLibraryGroups?.refresh().catch(() => {});
  void refreshSavedResults();
});
$("#refreshAgents").addEventListener("click", () => refreshAgents());
$("#discoverAgents").addEventListener("click", () => refreshAgents(true));
globalThis.KPLAgentResources?.init({api});
globalThis.KPLServiceResources?.init({api, hostLabel: serviceAgentLabel});
$("#resultSearch").addEventListener("input", (event) => {
  state.resultQuery = event.target.value;
  renderSavedResults();
});
$("#resultStatusFilter").addEventListener("change", (event) => {
  if (event.target.matches('input[name="resultStatus"]')) setResultStatus(event.target.value);
});
$("#clearResultSearch").addEventListener("click", clearResultSearch);
$("#openScenario").addEventListener("click", openScenarioEditor);
$("#refreshScenarios").addEventListener("click", refreshSavedScenarios);
$("#newScenario").addEventListener("click", startNewScenario);
$("#chooseScenarioFile").addEventListener("click", () => {
  if (!scenarioOperationBusy()) $("#scenarioFile").click();
});
$("#scenarioFile").addEventListener("change", event => {
  const files = Array.from(event.target.files || []);
  event.target.value = "";
  void importScenarioFiles(files);
});
$("#confirmScenarioImport").addEventListener("click", () => void saveScenarioImportBatch());
$("#cancelScenarioImport").addEventListener("click", cancelScenarioBatchImport);
$("#scenarioImportList").addEventListener("change", event => {
  const index = Number(event.target.dataset.scenarioImportSelect);
  const batch = state.scenarioImportBatch;
  const row = batch?.rows[index];
  if (!row || batch.reading || batch.saving || !scenarioImportRetryable(row)) return;
  row.selected = event.target.checked;
  renderScenarioImportReview();
});
$("#scenarioDialog").addEventListener("close", cancelScenarioFileImport);
$("#scenarioDialog").addEventListener("close", () => closeScenarioHelp());
$("#scenarioDialog").addEventListener("cancel", event => {
  if (closeScenarioHelp(true)) event.preventDefault();
});
document.addEventListener("click", event => {
  const help = $(".scenario-run-help");
  if (help?.open && !help.contains(event.target)) closeScenarioHelp();
});
for (const button of document.querySelectorAll("button[data-scenario-view]")) button.addEventListener("click", () => setScenarioView(button.dataset.scenarioView));
$("#scenarioEditor").addEventListener("focusin", () => setScenarioView("editor"));
$("#scenarioLibrary").addEventListener("focusin", () => setScenarioView("library"));
$("#scenarioSearch").addEventListener("input", event => searchSavedScenarios(event.target.value));
$("#clearScenarioSearch").addEventListener("click", () => {
  $("#scenarioSearch").value = "";
  searchSavedScenarios("");
  $("#scenarioSearch").focus();
});
$("#saveScenario").addEventListener("click", () => saveEditedScenario(false));
$("#saveScenarioCopy").addEventListener("click", () => saveEditedScenario(true));
$("#runScenario").addEventListener("click", submitScenarioRun);
$("#validateScenario").addEventListener("click", validateEditedScenario);
$("#scenarioText").addEventListener("input", resetScenarioValidation);
$("#scenarioName").addEventListener("keydown", handleScenarioNameKeydown);
$("#scenarioForm").addEventListener("submit", (event) => event.preventDefault());
for (const close of document.querySelectorAll("[data-scenario-close]")) close.addEventListener("click", closeScenarioEditor);

document.addEventListener("click", async (event) => {
  const capacityButton = event.target.closest("[data-agent-capacity]");
  if (capacityButton) {
    if (!capacityButton.disabled) openAgentCapacity(capacityButton.dataset.agentCapacity);
    return;
  }
  const appendButton = event.target.closest("[data-append-batch]");
  if (appendButton) {
    event.preventDefault();
    const batch = savedResultBatches(state.savedResults || []).find(batch => batch.id === appendButton.dataset.appendBatch);
    if (!appendButton.disabled && batch && canAppendBatch(batch)) {
      rememberResultDialogFocus("#appendBatchDialog", appendButton);
      globalThis.KPLBatchAppend?.open(batch);
    }
    return;
  }
  const retryButton = event.target.closest("[data-retry-batch]");
  if (retryButton) {
    event.preventDefault();
    if (!retryButton.disabled) await resumeSavedBatch(retryButton.dataset.retryBatch, true);
    return;
  }
  const resumeButton = event.target.closest("[data-resume-batch]");
  if (resumeButton) {
    event.preventDefault();
    if (!resumeButton.disabled) await resumeSavedBatch(resumeButton.dataset.resumeBatch);
    return;
  }
  const deleteFailedButton = event.target.closest("[data-delete-failed-batch], [data-delete-failed-result]");
  if (deleteFailedButton) {
    event.preventDefault();
    if (!deleteFailedButton.disabled) {
      const batchID = deleteFailedButton.dataset.deleteFailedBatch;
      const key = batchID ? `batch:${batchID}` : `run:${deleteFailedButton.dataset.deleteFailedResult}`;
      try {
        if (requestLibraryDeletion("results", [key], true)) rememberResultDialogFocus("#libraryDeleteDialog", deleteFailedButton);
      } catch (error) { showToast(error.message); }
    }
    return;
  }
  const deleteBatchButton = event.target.closest("[data-delete-batch]");
  if (deleteBatchButton) {
    event.preventDefault();
    if (!deleteBatchButton.disabled) {
      rememberResultDialogFocus("#deleteResultDialog", deleteBatchButton);
      requestResultDeletion(deleteBatchButton.dataset.deleteBatch, true);
    }
    return;
  }
  const batchImagesButton = event.target.closest("[data-batch-images]");
  if (batchImagesButton) {
    event.preventDefault(); // Analyze without toggling the surrounding summary.
    if (!batchImagesButton.disabled) {
      rememberResultDialogFocus("#resultImagesDialog", batchImagesButton);
      globalThis.KPLResultImages?.openBatch(batchImagesButton.dataset.batchImages, {savedOnly: batchImagesButton.dataset.batchAnalysisSavedOnly === "true"});
    }
    return;
  }
  const loadScenarioButton = event.target.closest("[data-load-scenario]");
  if (loadScenarioButton) {
    if (!loadScenarioButton.disabled) loadSavedScenario(loadScenarioButton.dataset.loadScenario);
    return;
  }
  const deleteScenarioButton = event.target.closest("[data-delete-scenario]");
  if (deleteScenarioButton) {
    if (!deleteScenarioButton.disabled) requestScenarioDeletion(deleteScenarioButton.dataset.deleteScenario);
    return;
  }
  const cancelScenarioDeleteButton = event.target.closest("[data-cancel-scenario-delete]");
  if (cancelScenarioDeleteButton) {
    if (!cancelScenarioDeleteButton.disabled) cancelScenarioDeletion(cancelScenarioDeleteButton.dataset.cancelScenarioDelete);
    return;
  }
  const confirmScenarioDeleteButton = event.target.closest("[data-confirm-scenario-delete]");
  if (confirmScenarioDeleteButton) {
    if (!confirmScenarioDeleteButton.disabled) confirmScenarioDeletion(confirmScenarioDeleteButton.dataset.confirmScenarioDelete);
    return;
  }
  const groupNoteButton = event.target.closest("[data-group-note]");
  if (groupNoteButton) {
    event.preventDefault();
    if (!groupNoteButton.disabled) {
      const group = savedResultBatches(state.savedResults || []).find(batch => batch.id === groupNoteButton.dataset.groupNote);
      if (group) {
        rememberResultDialogFocus("#resultNoteDialog", groupNoteButton);
        void globalThis.KPLResultNotes?.open({id: group.id, name: group.name, isBatch: true});
      }
    }
    return;
  }
  const noteButton = event.target.closest("[data-result-note]");
  if (noteButton) {
    if (!noteButton.disabled) {
      rememberResultDialogFocus("#resultNoteDialog", noteButton);
      void globalThis.KPLResultNotes?.open((state.savedResults || []).find(run => run.id === noteButton.dataset.resultNote));
    }
    return;
  }
  const imagesButton = event.target.closest("[data-result-images]");
  if (imagesButton) {
    if (!imagesButton.disabled) {
      rememberResultDialogFocus("#resultImagesDialog", imagesButton);
      void globalThis.KPLResultImages?.open(imagesButton.dataset.resultImages);
    }
    return;
  }
  const deleteButton = event.target.closest("[data-delete-result]");
  if (deleteButton) {
    if (!deleteButton.disabled) {
      rememberResultDialogFocus("#deleteResultDialog", deleteButton);
      requestResultDeletion(deleteButton.dataset.deleteResult);
    }
    return;
  }
  const button = event.target.closest("[data-stop-run]");
  if (!button || button.disabled) return;
  await requestRunStop(button.dataset.stopRun);
});

$("#confirmDeleteResult").addEventListener("click", confirmResultDeletion);
$("#scenarioDialog").addEventListener("close", () => {
  if (!state.scenarioDeletingId) state.pendingScenarioDeleteId = null;
});
$("#deleteResultDialog").addEventListener("cancel", (event) => {
  if (state.deletingResultId) event.preventDefault();
});
$("#deleteResultDialog").addEventListener("close", () => {
  if (!$("#deleteResultDialog").open && !state.deletingResultId) {
    state.pendingDelete = null;
  }
});

$("#confirmLibraryDelete").addEventListener("click", confirmLibraryDeletion);
$("#cancelLibraryDelete").addEventListener("click", () => { if (!state.libraryDeleting) $("#libraryDeleteDialog").close(); });
$("#libraryDeleteDialog").addEventListener("cancel", event => { if (state.libraryDeleting) event.preventDefault(); });
$("#libraryDeleteDialog").addEventListener("close", () => {
  if ($("#libraryDeleteDialog").open || state.libraryDeleting) return;
  const scope = state.pendingLibraryDeletion?.scope || state.libraryDeleteScope;
  state.pendingLibraryDeletion = null;
  focusLibrarySelectionTools(scope);
});

$("#confirmResultBulk").addEventListener("click", () => { void confirmResultBulkAction(); });
$("#cancelResultBulk").addEventListener("click", closeResultBulkAction);
$("#viewResultBulkQueue").addEventListener("click", () => {
  closeResultBulkAction();
  globalThis.KPLDashboardTabs?.show("experiments");
});
$("#resultBulkDialog").addEventListener("cancel", event => {
  if (state.resultBulkBusy) { event.preventDefault(); state.pendingResultBulk?.controller?.abort(); }
});
$("#resultBulkDialog").addEventListener("close", () => {
  if (state.resultBulkBusy) return;
  const pending = state.pendingResultBulk;
  state.pendingResultBulk = null;
  pending?.resolve(pending.summary || "No work submitted.");
});

globalThis.KPLLibraryGroups?.init({ api, getItems: libraryGroupItems, getVisibleKeys: visibleLibraryGroupKeys,
  isExternallyBusy: () => state.scenarioSubmitting || state.libraryDeleting || state.resultBulkBusy,
  onAnalyzeSelected: keys => requestResultBulkAction("analysis", keys),
  onRetrySelected: keys => requestResultBulkAction("retry", keys),
  onDeleteSelected: (scope, keys) => { state.libraryDeleteScope = scope; requestLibraryDeletion(scope, keys); },
  onDeleteFailedSelected: keys => requestLibraryDeletion("results", keys, true),
  onSelectionChanged: renderScenarioRunControl,
  download: globalThis.KPLLibraryDownloads?.createDownloads({api,
    getScenarios: () => state.savedScenarios || [], getResults: () => state.savedResults || []}),
  downloadManifest: globalThis.KPLLibraryDownloads?.createDownloads({api, manifest:true,
    getResults: () => state.savedResults || []}),
  downloadCSV: globalThis.KPLResultAnalysisDownloads?.createDownloads({api,
    getResults: () => state.savedResults || []}),
  downloadJSON: globalThis.KPLResultAnalysisDownloads?.createDownloads({api, format:"json",
    getResults: () => state.savedResults || []}),
  onChanged: () => { renderSavedScenarios(); renderSavedResults(); } });
globalThis.KPLResultStorage?.init({ api, onStatus: refreshResultsForStorage });
globalThis.KPLBatchAppend?.init({api, onBusy: (id, busy) => {
  if (busy) state.pendingAppends.add(id); else state.pendingAppends.delete(id);
  renderResultViews();
}, onAdded: (run, count) => {
  for (const member of [...(state.savedResults || []), ...(state.snapshot?.experiments || [])]) {
    if (member.batchId === run.batchId) { member.repetitions = run.repetitions; member.batchAnalysis = null; }
  }
  if (state.savedResults && !state.savedResults.some(member => member.id === run.id)) state.savedResults.push(run);
  if (state.snapshot) {
    state.snapshot.experiments ||= [];
    if (!state.snapshot.experiments.some(member => member.id === run.id)) state.snapshot.experiments.push(run);
  }
  if (state.resultStatus === "completed") state.resultStatus = "all";
  showToast(`Added ${count} runs. This batch now has ${run.repetitions} total runs.`);
  renderResultViews();
  void refreshSavedResults();
}, onError: () => { void refreshSavedResults(); }});
globalThis.KPLResultNotes?.init({ api, formatTime: formatResultTime, onSaved: () => {
  showToast("Note saved.");
  void refreshSavedResults();
} });
globalThis.KPLResultImages?.init({ api, onJob: job => {
  const run = (state.savedResults || []).find(run => run.id === job.runId);
  if (job.batchId) {
    for (const member of state.savedResults || []) if (member.batchId === job.batchId) member.batchAnalysis = job;
    renderSavedResults();
  } else if (run) { run.analysis = job; renderSavedResults(); }
  if (!state.resultsRefreshTimer && !state.resultsLoading) state.resultsRefreshTimer = setTimeout(refreshSavedResults, 3000);
} });
setupTopologyControls();
globalThis.KPLRuntimeVersion?.init({api});
globalThis.KPLAgentHosts?.init({api, agentLabel});
globalThis.KPLWorkQueue?.init({api, workerLabel: queueWorkerLabel, onOpen: item => item.kind === "host-reboot"
  ? globalThis.KPLAgentHosts?.openJob(item.operationId) : item.kind === "batch-analysis"
    ? globalThis.KPLResultImages?.openBatch(item.batchId) : globalThis.KPLResultImages?.open(item.runId)});
setupDashboardTabHandling();
renderSavedScenarios();
window.addEventListener("resize", () => {
  if (state.snapshot) renderTopology(state.snapshot.nodes || [], state.snapshot.edges || []);
});
refreshSavedResults();
setupStreamLifecycle();
connectStream();
