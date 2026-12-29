/* Per-result PNG previews and downloads; charts use the existing result metrics. */
(function (root) {
  "use strict";
  const research =
    typeof module !== "undefined" && module.exports
      ? require("./research-charts.js")
      : root.KPLResearch;
  const files =
    typeof module !== "undefined" && module.exports
      ? require("./research-files.js")
      : root.KPLResearchFiles;
  const batch = typeof module !== "undefined" && module.exports ? require("./batch-analysis.js") : root.KPLBatchAnalysis;
  const colors = [
    "#2563eb",
    "#c45c10",
    "#7c3aed",
    "#0f766e",
    "#dc2626",
    "#7c5b18",
    "#be185d",
    "#0369a1",
    "#4d7c0f",
    "#a21caf",
    "#475569",
    "#0e7490",
    "#b45309",
    "#4338ca",
    "#047857",
    "#9f1239",
    "#6b21a8",
    "#3f6212",
    "#1e3a8a",
    "#9d4b66",
  ];
  function seriesColor(index) {
    if (index < colors.length) return colors[index];
    const extra = index - colors.length;
    const hue = (23 + extra * 137.508) % 360;
    const lightness = [36, 30, 38][extra % 3];
    return `hsl(${hue.toFixed(3)},65%,${lightness}%)`;
  }
  const finite = (value) => typeof value === "number" && Number.isFinite(value);
  const escape = (value) =>
    String(value ?? "").replace(
      /[&<>"']/g,
      (c) =>
        ({
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        })[c],
    );
  const number = (value) =>
    finite(value)
      ? new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 }).format(
          value,
        )
      : "N/A";
  const pointOK = (point) => point && finite(point.x) && finite(point.y);
  // Keep the English UI and exported chart labels independent of browser
  // language, while retaining the viewer's local time zone.
  const timeFormatter = new Intl.DateTimeFormat("en-US", {
    year: "numeric",
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: true,
  });
  const timeLabel = (value) =>
    value &&
    !String(value).startsWith("0001-") &&
    Number.isFinite(Date.parse(value))
      ? timeFormatter.format(new Date(value))
      : "N/A";

  function metricValue(metrics, key) {
    const m = metrics || {};
    if (
      ["averageLatencyMs", "p95LatencyMs"].includes(key) &&
      !(m.latencySamples > 0)
    )
      return null;
    if (key === "averageDuplicates" && !(m.duplicateSamples > 0)) return null;
    if (
      ["reachability", "deliveryRatioUpperBound"].includes(key) &&
      !m.deliveryRatioAvailable
    )
      return null;
    if (
      ["initialDeliveryRatio", "initialDeliveryRatioUpperBound"].includes(
        key,
      ) &&
      !m.initialDeliveryRatioAvailable
    )
      return null;
    if (
      ["stableCoverage", "stableCoverageUpperBound"].includes(key) &&
      !m.stableCoverageAvailable
    )
      return null;
    // Legacy cohort metrics do not define an uncertainty upper bound.
    if (
      key === "deliveryRatioUpperBound" &&
      m.definition !== "session-window-v1"
    )
      return null;
    return finite(m[key]) ? m[key] : null;
  }

  function trafficPoints(analysis, key) {
    const width = analysis.binSeconds;
    if (!(width > 0)) return [];
    const bins = (analysis.timeline || [])
      .filter((bin) => Number.isFinite(Date.parse(bin.at)))
      .sort((a, b) => Date.parse(a.at) - Date.parse(b.at));
    if (!bins.length) return [];
    const origin = Date.parse(analysis.timeOrigin || bins[0].at);
    const points = [];
    let end = 0;
    for (const bin of bins) {
      const elapsedMs = Date.parse(bin.at) - origin;
      const x = elapsedMs / 1000;
      if (x > end) points.push({ x: end, y: 0 }, { x, y: 0 });
      points.push({ x, y: finite(bin[key]) ? bin[key] / width : null });
      end = (elapsedMs + width * 1000) / 1000;
    }
    const last = points[points.length - 1];
    points.push({ x: end, y: last.y });
    return points;
  }

  // The API allocates bytes uniformly over each measured interval. Divide by
  // the display bin width only for throughput; cumulative totals retain bytes.
  function bandwidthPoints(analysis, protocol, direction, cumulative = false) {
    const width = analysis.bandwidthBinSeconds;
    const bins = analysis.bandwidthTimeline || [];
    if (!(width > 0) || !bins.length) return [];
    const origin = Date.parse(analysis.timeOrigin || bins[0].at),
      key = direction === "send" ? "sentBytes" : "receivedBytes";
    let total = 0,
      end = null;
    const points = [];
    for (const bin of bins) {
      const elapsedMs = Date.parse(bin.at) - origin;
      if (!Number.isFinite(elapsedMs)) continue;
      const x = elapsedMs / 1000;
      const entry =
        protocol === "*"
          ? bin
          : bin.protocols?.find((p) => p.protocol === protocol);
      const bytes = entry?.[key] ?? 0;
      const start = { x, y: cumulative ? total / 1024 : (bytes * 8) / width / 1000 };
      // A null point at the previous endpoint is lost when the batch
      // groups equal timestamps. Mark the next measured interval instead.
      if (end !== null && x > end) start.breakBefore = true;
      end = (elapsedMs + width * 1000) / 1000;
      if (cumulative) total += bytes;
      points.push(start, { x: end, y: cumulative ? total / 1024 : start.y });
    }
    return points;
  }

  function observationPoints(analysis, group, read) {
    const observations = analysis.observations || [];
    if (!observations.length) return [];
    const origin = Date.parse(analysis.timeOrigin || observations[0].at);
    return observations.map((observation) => {
      const value = observation.groups?.find((item) => item.group === group);
      return {
        x: (Date.parse(observation.at) - origin) / 1000,
        y: value ? read(value) : null,
      };
    });
  }

  // Normalize before subtracting: two finite endpoints can have an infinite
  // difference. Keep constant axes and padding within the finite number range.
  function chartAxis(low, high, padding = 0) {
    if (low === high) {
      const step = Math.max(1, Math.abs(low) * 0.1);
      if (finite(high + step)) high += step;
      else low -= step;
    }
    const scale = Math.max(Math.abs(low), Math.abs(high));
    const min = low / scale;
    let max = high / scale;
    const padded = max + (max - min) * padding;
    if (finite(padded * scale)) max = padded;
    return {
      position: (value) => (value / scale - min) / (max - min),
      value: (fraction) => (min * (1 - fraction) + max * fraction) * scale,
    };
  }

  function chartSVG(chart) {
    const {
      title,
      xLabel,
      yLabel,
      series,
      mode = "line",
      yMax,
      zeroX = true,
      xTicks,
      source = "",
      note = "",
      logX = false,
    } = chart;
    if (chart.tree) return treeSVG(chart);
    if (chart.panels) {
      const panels = chart.panels.map((p) =>
        chartSVG({ ...p, source: chart.source }),
      );
      let offset = 0;
      const nested = panels
        .map((svg) => {
          const height = Number(svg.match(/height="(\d+)"/)[1]);
          const result = svg.replace("<svg ", `<svg x="0" y="${offset}" `);
          offset += height;
          return result;
        })
        .join("");
      return `<svg xmlns="http://www.w3.org/2000/svg" width="640" height="${offset}" viewBox="0 0 640 ${offset}">${nested}</svg>`;
    }
    const eligible = (p) => pointOK(p) && (!logX || p.x > 0);
    const palette = series.map((_, index) => seriesColor(index));
    const valid = series.flatMap((s) => s.points.filter(eligible));
    const footer =
      (source + " · " + note).match(/.{1,90}(?:\s|$)|.{1,90}/g) || [];
    const height = 362 + series.length * 20 + footer.length * 15;
    const label = `<title>${escape(title)}</title>`;
    const begin = `<svg xmlns="http://www.w3.org/2000/svg" width="640" height="${height}" viewBox="0 0 640 ${height}" role="img" aria-label="${escape(title)}" style="background:#ffffff;font:12px system-ui,sans-serif">${label}<rect width="640" height="${height}" fill="#ffffff"/><text x="68" y="17" fill="#142638">${escape(title)}</text>`;
    const foot = footer
      .map(
        (line, i) =>
          `<text x="28" y="${355 + series.length * 20 + i * 15}" fill="#536575" font-size="10">${escape(line)}</text>`,
      )
      .join("");
    if (!valid.length)
      return (
        begin +
        `<text x="320" y="160" text-anchor="middle" fill="#536575">${escape(chart.emptyMessage || "No eligible observations available")}</text>` +
        foot +
        "</svg>"
      );
    let xmin = zeroX && !logX ? 0 : valid[0].x,
      xmax = valid[0].x,
      ymin = 0,
      ymax = 0;
    for (const point of valid) {
      xmin = Math.min(xmin, point.x);
      xmax = Math.max(xmax, point.x);
      const error = finite(point.error) ? Math.abs(point.error) : 0;
      const lo = point.y - error,
        hi = point.y + error;
      ymin = Math.min(ymin, finite(lo) ? lo : point.y);
      ymax = Math.max(ymax, finite(hi) ? hi : point.y);
      if (finite(point.xError)) {
        const lo = point.x - Math.abs(point.xError),
          hi = point.x + Math.abs(point.xError);
        if (finite(lo) && (!logX || lo > 0)) xmin = Math.min(xmin, lo);
        if (finite(hi)) xmax = Math.max(xmax, hi);
      }
      if (point.from && eligible(point.from)) {
        xmin = Math.min(xmin, point.from.x);
        xmax = Math.max(xmax, point.from.x);
        ymin = Math.min(ymin, point.from.y);
        ymax = Math.max(ymax, point.from.y);
      }
    }
    if (xTicks) {
      xmin = -0.5;
      xmax = xTicks.length - 0.5;
    }
    const xAxis = chartAxis(
      logX ? Math.log10(xmin) : xmin,
      logX ? Math.log10(xmax) : xmax,
    );
    const yAxis = chartAxis(
      ymin,
      finite(yMax) ? yMax : ymax,
      finite(yMax) ? 0 : 0.08,
    );
    const grouped = chart.groupedBars && mode === "bar" && series.length > 1;
    const x = (v) => (grouped ? 84 : 68) + xAxis.position(logX ? Math.log10(v) : v) * (grouped ? 516 : 548);
    const y = (v) => 266 - yAxis.position(v) * 238;
    const tick = (value) =>
      value !== 0 && (Math.abs(value) >= 1e9 || Math.abs(value) < 0.01)
        ? value.toExponential(2)
        : number(value);
    const f = (value) => value.toFixed(2);
    let svg = begin;
    for (let i = 0; i <= 4; i++) {
      const xv = logX ? 10 ** xAxis.value(i / 4) : xAxis.value(i / 4),
        yv = yAxis.value(i / 4);
      svg += `<path d="M68 ${f(266 - (238 * i) / 4)}H616" stroke="#dce4eb"/><text x="60" y="${f(270 - (238 * i) / 4)}" fill="#536575" text-anchor="end">${escape(tick(yv))}</text>`;
      if (!xTicks)
        svg += `<text x="${f(x(xv))}" y="286" fill="#536575" text-anchor="middle">${escape(tick(xv))}</text>`;
    }
    if (xTicks)
      xTicks.forEach((label, i) => {
        if (i % Math.max(1, Math.ceil(xTicks.length / 10)) !== 0) return;
        svg += `<text x="${f(x(i))}" y="286" fill="#536575" text-anchor="middle">${escape(String(label).length > 18 ? String(label).slice(0, 16) + "…" : label)}</text>`;
      });
    svg += `<text x="342" y="310" fill="#34485b" text-anchor="middle">${escape(xLabel)}</text><text transform="translate(16 150) rotate(-90)" fill="#34485b" text-anchor="middle">${escape(yLabel)}</text>`;
    let uncertainty = "", data = "";
    series.forEach((s, index) => {
      const color = palette[index];
      let d = "",
        previous = null;
      const width = Math.max(
        2,
        Math.min(xTicks ? 18 : 32, 480 / Math.max(grouped ? Math.max(...series.map(s => s.points.length)) : s.points.length, 1)),
      );
      const barWidth = grouped ? width / series.length : width;
      const plotX = value => x(value) + (grouped ? (index - (series.length - 1) / 2) * barWidth : 0);
      let shade = "", band = [];
      const rectangle = (left, top, right, bottom) => {
        const width = right - left, height = bottom - top;
        if (![left, top, width, height].every(finite) || width <= 0 || height <= 0) return "";
        return `<rect x="${f(left)}" y="${f(top)}" width="${f(width)}" height="${f(height)}"/>`;
      };
      const flushBand = () => {
        if (band.length === 1) {
          const p = band[0];
          shade += rectangle(p.x - 4, p.top, p.x + 4, p.bottom);
        } else if (band.length > 1) {
          let path = `M${f(band[0].x)} ${f(band[0].top)}`;
          for (let i = 1; i < band.length; i++) {
            const p = band[i];
            path += mode === "step" ? `H${f(p.x)}V${f(p.top)}` : `L${f(p.x)} ${f(p.top)}`;
          }
          path += `L${f(band.at(-1).x)} ${f(band.at(-1).bottom)}`;
          // Reverse the step corners along the lower edge to match the mean.
          for (let i = band.length - 2; i >= 0; i--) {
            const p = band[i];
            path += mode === "step" ? `V${f(p.bottom)}H${f(p.x)}` : `L${f(p.x)} ${f(p.bottom)}`;
          }
          shade += `<path d="${path}Z"/>`;
        }
        band = [];
      };
      for (const p of s.points) {
        if (!eligible(p)) {
          previous = null;
          flushBand();
          continue;
        }
        if (p.breakBefore) {
          previous = null;
          flushBand();
        }
        const description = `${p.label || s.name}: ${number(p.x)} ${xLabel}, ${number(p.y)} ${yLabel}`;
        const pointColor = finite(p.colorValue)
          ? `hsl(${Math.max(0, Math.min(1, p.colorValue)) * 120},65%,35%)`
          : color;
        const error = finite(p.error) ? Math.abs(p.error) : null;
        const vertical = error !== null && finite(p.y - error) && finite(p.y + error);
        const xError = finite(p.xError) ? Math.abs(p.xError) : null;
        const horizontal = xError !== null && xError > 0 &&
          eligible({ x: p.x - xError, y: p.y }) && eligible({ x: p.x + xError, y: p.y });
        if (mode !== "bar" && mode !== "scatter") {
          const range = vertical ? { x: plotX(p.x), top: y(p.y + error), bottom: y(p.y - error) } : null;
          if (range && Object.values(range).every(finite)) band.push(range);
          else flushBand();
          if (horizontal) shade += rectangle(plotX(p.x - xError), y(p.y) - 3, plotX(p.x + xError), y(p.y) + 3);
        } else if ((vertical && error > 0) || horizontal) {
          const halfWidth = mode === "bar" ? barWidth / 2 : 5;
          shade += rectangle(
            horizontal ? plotX(p.x - xError) : plotX(p.x) - halfWidth,
            vertical && error > 0 ? y(p.y + error) : y(p.y) - 3,
            horizontal ? plotX(p.x + xError) : plotX(p.x) + halfWidth,
            vertical && error > 0 ? y(p.y - error) : y(p.y) + 3,
          );
        }
        if (p.from && eligible(p.from)) {
          const ax = x(p.from.x),
            ay = y(p.from.y),
            bx = plotX(p.x),
            by = y(p.y),
            angle = Math.atan2(by - ay, bx - ax);
          data += `<path d="M${f(ax)} ${f(ay)}L${f(bx)} ${f(by)}M${f(bx - 8 * Math.cos(angle - 0.4))} ${f(by - 8 * Math.sin(angle - 0.4))}L${f(bx)} ${f(by)}L${f(bx - 8 * Math.cos(angle + 0.4))} ${f(by - 8 * Math.sin(angle + 0.4))}" fill="none" stroke="${color}" opacity=".5"/>`;
        }
        if (mode === "bar") {
          data += `<rect x="${f(plotX(p.x) - barWidth / 2)}" y="${f(Math.min(y(0), y(p.y)))}" width="${f(barWidth)}" height="${f(Math.abs(y(0) - y(p.y)))}" fill="${color}"><title>${escape(description)}</title></rect>`;
        } else if (mode !== "scatter") {
          d += previous
            ? mode === "step"
              ? `H${f(plotX(p.x))}V${f(y(p.y))}`
              : `L${f(plotX(p.x))} ${f(y(p.y))}`
            : `M${f(plotX(p.x))} ${f(y(p.y))}`;
        }
        // Tiny marks disappear into the line stroke while keeping isolated
        // observations visible. Independent scatter cases keep their own marks.
        data += `<circle cx="${f(plotX(p.x))}" cy="${f(y(p.y))}" r="0.6" fill="${pointColor}"${mode === "scatter" ? ` tabindex="0" aria-label="${escape(description)}"` : ""}><title>${escape(description)}</title></circle>`;
        previous = p;
      }
      flushBand();
      // Apply opacity once per series so dense, overlapping ranges within a
      // series do not build back up into an opaque block.
      if (shade) uncertainty += `<g fill="${color}" opacity="0.14" stroke="none">${shade}</g>`;
      if (d)
        data += `<path d="${d}" fill="none" stroke="${color}" stroke-width="2"/>`;
    });
    // Clip uncertainty to the plot and place ALL of it behind ALL data series.
    // A nested viewport avoids clip-path ID collisions in multi-panel exports.
    svg += `<svg class="chart-uncertainty" x="68" y="28" width="548" height="238" viewBox="68 28 548 238" overflow="hidden" pointer-events="none" aria-hidden="true">${uncertainty}</svg><g class="chart-data">${data}</g>`;
    series.forEach((s, i) => {
      svg += `<rect x="68" y="${326 + i * 20}" width="9" height="9" fill="${palette[i]}"/><text x="84" y="${335 + i * 20}" fill="#34485b"><title>${escape(s.name)}</title>${escape(s.name.length > 76 ? s.name.slice(0, 73) + "…" : s.name)}</text>`;
    });
    return svg + foot + "</svg>";
  }

  function buildCharts(a) {
    validateResponse(a, a?.result?.id);
    a = { ...a, timeOrigin: a.timeOrigin || a.result.startedAt };
    const m = a.metrics;
    const groupLabel = a.peerGroup == null ? "" : research.receiverGroupLabel({ group: a.peerGroup });
    const source = `${groupLabel ? groupLabel + " · " : ""}${a.result.name || a.result.id} · ${a.result.id} · ${timeLabel(a.asOf)}`;
    const latencyNote = `${number(m.latencySamples)} eligible first receipts; mean ${number(metricValue(m, "averageLatencyMs"))} ms, P95 ${number(metricValue(m, "p95LatencyMs"))} ms. ${m.definition || "Unknown definition"}. Windows: ${(m.deliveryWindows || []).join(", ") || "N/A"}. ${m.measurementIncomplete ? "Incomplete evidence." : ""}`;
    const charts = [
      {
        id: "latency-cdf",
        title: "First-delivery latency",
        xLabel: "Latency (ms)",
        yLabel: "Eligible samples (%)",
        mode: "step",
        yMax: 100,
        series: [
          {
            name: "Cumulative distribution",
            points: a.latencyCDF.length
              ? [
                  { x: 0, y: 0 },
                  ...a.latencyCDF.map((p) => ({ x: p.x, y: p.y * 100 })),
                ]
              : [],
          },
        ],
        note: latencyNote + " This is a latency CDF, not network reachability.",
      },
      {
        id: "latency-distribution",
        title: "Latency distribution",
        xLabel: "Latency (ms)",
        yLabel: "Sample count",
        mode: "bar",
        series: [
          { name: "First-delivery samples", points: a.latencyHistogram },
        ],
        note: latencyNote,
      },
      {
        id: "message-activity",
        title: "Message activity",
        xLabel: "Elapsed time (s)",
        yLabel: "Observed events / s",
        mode: "step",
        series: [
          ["publish", "Published"],
          ["deliver", "Delivered"],
          ["duplicate", "Duplicate copies"],
        ].map(([key, name]) => ({ name, points: trafficPoints(a, key) })),
        note: `Recorded event counts, including local and late receipts; ${a.binSeconds}-second bins. These counts are not delivery ratios.`,
      },
    ];
    for (const [id, field] of [["latency-cdf", "latencyCDF"], ["latency-distribution", "latencyHistogram"]]) {
      const chart = charts.find(chart => chart.id === id);
      chart.series[0].name = groupLabel || "All Peers";
      for (const group of a.research?.receiverGroups || []) {
        const points = group[field] || [];
        chart.series.push({ name: research.receiverGroupLabel(group), points: field === "latencyCDF" && points.length ? [{ x: 0, y: 0 }, ...points.map(p => ({ x: p.x, y: p.y * 100 }))] : points });
      }
      chart.groupedBars = chart.mode === "bar" && chart.series.length > 1;
      if (chart.series.length > 1) chart.note += " Receiver groups use the same eligibility and latency definition as All Peers; each CDF is normalized to its own available samples.";
    }
    const controls = m.gossipsubControl || [];
    if (controls.length) {
      const types = ["ihave", "iwant", "idontwant", "graft", "prune"];
      charts.push({
        id: "gossipsub-control",
        title: "GossipSub control traffic",
        xLabel: "Control type",
        yLabel: "Observed RPC occurrences",
        mode: "bar",
        xTicks: types.map((t) => t.toUpperCase()),
        series: ["send", "recv", "drop"].map((direction, i) => ({
          name: direction,
          points: types.map((type, x) => ({
            x: x + (i - 1) * 0.23,
            y: controls
              .filter(
                (c) => c.direction === direction && c.controlType === type,
              )
              .reduce((sum, c) => sum + (finite(c.rpcs) ? c.rpcs : 0), 0),
          })),
        })),
        note: "One RPC may contain several control types. Send and receive count separate endpoint observations; drop is a local discard.",
      });
    }
    if (a.bandwidthTimeline?.length)
      charts.push({
        id: "p2p-throughput",
        title: "P2P stream throughput",
        xLabel: "Elapsed time (s)",
        yLabel: "kbit/s",
        mode: "step",
        series: [
          { name: "Sent", points: bandwidthPoints(a, "*", "send") },
          { name: "Received", points: bandwidthPoints(a, "*", "recv") },
        ],
        note: "All libp2p streams; excludes IP/TCP framing, retransmissions and management traffic. Gaps have no bandwidth evidence.",
      });
    const groups = [
      ...new Set(a.observations.flatMap((o) => o.groups.map((g) => g.group))),
    ]
      .filter(Boolean)
      .sort();
    if (!groups.length) groups.push(a.peerGroup ?? "");
    const byGroup = (read) =>
      groups
        .map((group) => ({
          name: group || "All peers",
          points: observationPoints(a, group, read),
        }))
        .filter((s) => s.points.some(pointOK));
    const scores = byGroup((g) => g.scoreMean);
    if (scores.length)
      charts.push({
        id: "peer-scores",
        title: "Peer scores by group",
        xLabel: "Elapsed time (s)",
        yLabel: "Mean reported score",
        series: scores,
        note: "Mean of observer-to-peer scores reported by fresh peers in each group. Missing samples are gaps; observers can score the same peer differently.",
      });
    // Component evidence is retained independently of the thinned topology
    // observations. An explicit empty timeline means no measured components.
    const componentTimeline = Array.isArray(a.scoreTimeline)
      ? new Map(a.scoreTimeline.map(group => [group.group, group.points])) : null;
    const componentGroups = componentTimeline ? [...componentTimeline.keys()].filter(Boolean).sort() : groups;
    if (!componentGroups.length) componentGroups.push(a.peerGroup ?? "");
    let componentOrigin = Date.parse(a.timeOrigin || a.result.startedAt);
    if (componentTimeline && !finite(componentOrigin)) {
      componentOrigin = Infinity;
      for (const points of componentTimeline.values())
        for (const point of points) componentOrigin = Math.min(componentOrigin, Date.parse(point.at));
    }
    const componentPoints = (group, key) => {
      const read = components => components?.[key]?.count > 0 ? components[key].mean : null;
      if (!componentTimeline) return observationPoints(a, group, value => read(value.scoreComponents));
      return (componentTimeline.get(group) || []).map(point => ({
        x: (Date.parse(point.at) - componentOrigin) / 1000,
        y: read(point.components),
        ...(point.breakBefore ? { breakBefore: true } : {}),
      }));
    };
    for (const [key, label] of [
      ["p1", "P1 · Time in mesh"], ["p2", "P2 · First message deliveries"],
      ["p3", "P3 · Mesh delivery deficit"], ["p3b", "P3b · Mesh failure penalty"],
      ["p4", "P4 · Invalid messages"], ["p5", "P5 · Application score"],
      ["p6", "P6 · IP colocation"], ["p7", "P7 · Behaviour penalty"],
      ["topicCap", "Topic score cap adjustment"], ["total", "Total · Component measurements"],
    ]) {
      const series = componentGroups.map(group => ({
        name: group || "All peers", points: componentPoints(group, key),
      })).filter(value => value.points.some(pointOK));
      // The overall row can hold measurements from observers without a named
      // group. Preserve it when named groups have no samples for this component.
      if (!series.length) {
        const points = componentPoints("", key);
        if (points.some(pointOK)) series.push({ name: "All peers", points });
      }
      // Keep component names discoverable in old or unmeasured results. An
      // empty series renders N/A; it must never become a measured zero.
      charts.push({
        id: `peer-score-${key}`, title: label, category: "gossipsub",
        xLabel: "Elapsed time (s)", yLabel: "Mean weighted contribution", series,
        emptyMessage: "N/A · No recorded score component samples",
        note: "Weighted score contribution across observer-to-peer pairs, grouped by observer. Topic weights are included; P3b and the topic cap adjustment are separate. Retained disconnected-peer scores are included. Missing measurements remain gaps. All components plus the cap adjustment sum to the corresponding total.",
      });
    }
    const degrees = byGroup(
      (g) => g.layers.find((l) => l.protocol === "gossipsub")?.averageDegree,
    );
    if (degrees.length)
      charts.push({
        id: "mesh-degree",
        title: "GossipSub mesh degree",
        xLabel: "Elapsed time (s)",
        yLabel: "Mean unique neighbors",
        series: degrees,
        note: "Fresh reported mesh relationships, deduplicated across topics. Each group's degree includes neighbors in other groups.",
      });
    if (research) charts.push(...research.buildCharts(a, { bandwidthPoints }));
    const pair = charts.filter((c) =>
      ["research-propagationCDF", "research-duplicateCDF"].includes(c.id),
    );
    if (pair.length === 2)
      charts.push({
        id: "propagation-duplicate-panels",
        title: "Propagation and duplicate accumulation",
        panels: pair,
        series: [],
      });
    return charts.map((chart) => research.formatChart({ ...chart, source, ...(groupLabel ? { peerGroup: a.peerGroup } : {}), category: chart.category || chart.protocol || (chart.id === "p2p-throughput" ? "common" : "gossipsub") }));
  }

  function validateResponse(data, id) {
    const record = (value) =>
      value !== null && typeof value === "object" && !Array.isArray(value);
    const list = (value, check) => Array.isArray(value) && value.every(check);
    const optionalList = (value, check) => value == null || list(value, check);
    const timed = (value) =>
      record(value) &&
      typeof value.at === "string" &&
      Number.isFinite(Date.parse(value.at));
    if (
      !id ||
      data?.version !== 1 ||
      data.result?.id !== id ||
      !record(data.metrics) ||
      !list(data.latencyCDF, pointOK) ||
      !list(data.latencyHistogram, pointOK) ||
      !list(data.timeline, timed) ||
      !optionalList(
        data.metrics.deliveryWindows,
        (v) => typeof v === "string",
      ) ||
      !optionalList(
        data.metrics.gossipsubControl,
        (c) => record(c) && typeof c.controlType === "string",
      ) ||
      !optionalList(
        data.bandwidthTimeline,
        (b) => timed(b) && finite(b.sentBytes) && finite(b.receivedBytes),
      ) ||
      !optionalList(data.scoreTimeline, group =>
        record(group) && typeof group.group === "string" && list(group.points, point =>
          timed(point) && record(point.components) &&
          (point.breakBefore === undefined || typeof point.breakBefore === "boolean"))) ||
      !list(
        data.observations,
        (o) =>
          timed(o) &&
          list(
            o.groups,
            (g) =>
              record(g) &&
              typeof g.group === "string" &&
              list(
                g.layers,
                (l) => record(l) && typeof l.protocol === "string",
              ),
          ),
      )
    ) {
      throw new Error("This result contains invalid chart data.");
    }
  }

  // Render the same PNG used by the preview and download. Data URLs work with
  // the Dashboard's existing self/data image policy, without loosening CSP.
  function toPNG(svg, doc, signal) {
    return new Promise((resolve, reject) => {
      const image = new root.Image();
      const finish = (error, value) => {
        clearTimeout(timer);
        image.onload = image.onerror = null;
        signal?.removeEventListener("abort", abort);
        error ? reject(error) : resolve(value);
      };
      const timer = setTimeout(
        () =>
          finish(
            new Error(
              "PNG conversion timed out. The saved analysis is still available; please retry.",
            ),
          ),
        30000,
      );
      const abort = () => {
        image.onload = image.onerror = null;
        image.src = "";
        finish(new DOMException("Image generation canceled", "AbortError"));
      };
      if (signal?.aborted) {
        abort();
        return;
      }
      signal?.addEventListener("abort", abort, { once: true });
      image.onerror = () =>
        finish(new Error("Unable to create a graph image. Please retry."));
      image.onload = () => {
        try {
          const canvas = doc.createElement("canvas");
          canvas.width = 1600;
          canvas.height = Math.round((1600 * image.height) / image.width);
          const context = canvas.getContext("2d");
          if (!context)
            throw new Error("This browser cannot create PNG images.");
          context.drawImage(image, 0, 0, canvas.width, canvas.height);
          finish(null, canvas.toDataURL("image/png"));
        } catch (error) {
          finish(error);
        }
      };
      image.src = "data:image/svg+xml;charset=utf-8," + encodeURIComponent(svg);
    });
  }

  function treeSVG(chart) {
    const message = chart.tree,
      nodes = [
        { id: message.publisher, hop: 0, source: "publisher" },
        ...(message.nodes || []),
      ];
    const maxHop = nodes.reduce(
        (m, n) => (finite(n.hop) ? Math.max(m, n.hop) : m),
        0,
      ),
      columns = new Map(),
      positions = new Map();
    for (const node of nodes) {
      const hop = finite(node.hop) ? node.hop : maxHop + 1;
      if (!columns.has(hop)) columns.set(hop, []);
      columns.get(hop).push(node);
    }
    for (const [hop, list] of columns)
      list.forEach((n, i) =>
        positions.set(n.id, {
          x: 40 + (560 * hop) / Math.max(maxHop + 1, 1),
          y: 70 + (370 * (i + 0.5)) / list.length,
        }),
      );
    let svg = `<svg xmlns="http://www.w3.org/2000/svg" width="640" height="520" viewBox="0 0 640 520"><rect width="640" height="520" fill="white"/><g font-family="system-ui,sans-serif" fill="#142638"><text x="24" y="26">${escape(chart.title)}</text><text x="24" y="49" font-size="10">${escape(message.id)}</text>`;
    for (const n of nodes) {
      const p = positions.get(n.id),
        parent = positions.get(n.parent);
      if (parent)
        svg += `<path d="M${parent.x} ${parent.y}L${p.x} ${p.y}" stroke="#a7b4c2"/>`;
    }
    for (const n of nodes) {
      const p = positions.get(n.id),
        color =
          {
            eager: "#2563eb",
            lazy: "#c45c10",
            unknown: "#64748b",
            publisher: "#111827",
          }[n.source] || "#64748b";
      svg += `<circle cx="${p.x}" cy="${p.y}" r="4" fill="${n.pathContext ? "white" : color}" stroke="${color}"><title>${escape(n.id)} · hop ${n.hop ?? "unknown"} · ${escape(n.source)}</title></circle>`;
      if (nodes.length <= 50)
        svg += `<text x="${p.x + 5}" y="${p.y - 5}" font-size="8">${escape(n.id.slice(0, 12))}</text>`;
    }
    svg += `<text x="24" y="477" font-size="10">Estimated source: blue eager, orange lazy, gray unclassified. Black: publisher. ${chart.peerGroup == null ? "Last column: unresolved hop." : "Hollow: external path."}</text><text x="24" y="498" font-size="9">${escape(String(chart.source || "").slice(0, 108))}</text></g></svg>`;
    return svg;
  }
  function imageZIPFilename(name, id) {
    const cleaned = String(name || id).replace(/[\u0000-\u001f\u007f-\u009f\u202a-\u202e\u2066-\u2069/\\:*?"<>|]/g, "_").replace(/^[ .]+|[ .]+$/g, "") || id;
    const encoder = new TextEncoder();
    let label = "", bytes = 0;
    for (const char of cleaned) {
      const size = encoder.encode(char).length;
      if (bytes + size > 96) break;
      label += char;
      bytes += size;
    }
    return `[${label.replace(/[ .]+$/g, "")}]-${id}-images.zip`;
  }

  const pendingJob = (job) => job && ["queued", "running"].includes(job.state);
  function runReuseDescription(job) {
    if (job.state !== "completed" || !job.batchId || !["reusedRuns", "analyzedRuns"].some(key => Object.hasOwn(job, key))) return "";
    const reused = job.reusedRuns ?? 0, analyzed = job.analyzedRuns ?? 0;
    if (![reused, analyzed].every(value => Number.isSafeInteger(value) && value >= 0)) return "";
    return `${number(reused)} Run ${reused === 1 ? "analysis" : "analyses"} reused; ${number(analyzed)} calculated.`;
  }
  function jobDescription(job) {
    if (job.state === "queued")
      return "Queued — waiting for earlier experiments or analysis. Retained Peers are cleaned up before analysis starts.";
    if (job.state === "completed") {
      const detail = runReuseDescription(job);
      return (job.reused ? "Source unchanged. Reusing saved analysis…" : "Analysis complete. Preparing PNG downloads…") + (detail ? " " + detail : "");
    }
    const phase =
      {
        starting: "Opening saved logs",
        "checking-sources": "Comparing source content hashes",
        "reusing-analysis": "Reusing saved Run analysis",
        "events.jsonl": "Reading event log",
        "observations.jsonl": "Reading topology and score history",
        aggregating: "Calculating metrics and chart data",
        saving: "Saving analysis result",
      }[job.phase] ||
      job.phase?.replace("checking-sources", "Comparing source content hashes").replace("reusing-analysis", "Reusing saved Run analysis") ||
      "Analyzing";
    const mb = (bytes) => number(bytes / 1048576);
    return `${phase} · ${mb(job.processedBytes)} / ${mb(job.totalBytes)} MiB read`;
  }

  const metricTypes = {
    population: "Nodes & Peers",
    topology: "Topology",
    delivery: "Delivery & Propagation",
    control: "Control Traffic",
    scores: "Peer Scores",
    bandwidth: "Bandwidth",
    comparison: "Comparisons & Models",
  };
  function metricType(chart) {
    const id = chart.id;
    if (["graph-node_count", "peer-lifecycle", "observers-reporting"].includes(id)) return "population";
    if (/bandwidth|throughput/.test(id)) return "bandwidth";
    if (id === "peer-scores" || id.startsWith("peer-score-") || id.startsWith("observers-")) return "scores";
    if (id.startsWith("control-") || ["gossipsub-control", "mesh-transitions"].includes(id)) return "control";
    if (id.startsWith("graph-") || id.startsWith("degree-") || id === "mesh-degree") return "topology";
    return chart.category || chart.protocol ? "delivery" : "comparison";
  }
  function filterMetricGroups(groups, { category = "common", query = "", type = "all", sort = "default" } = {}) {
    const normalize = value => String(value).toLocaleLowerCase("en-US").replace(/[_-]/g, " ");
    const terms = normalize(query).trim().split(/\s+/).filter(Boolean);
    const filtered = groups.flatMap((group, index) => {
      const chart = group.charts.find(chart => (chart.category || chart.protocol || "common") === category);
      if (!chart) return [];
      const kind = metricType(chart);
      const text = normalize([group.title, chart.title, chart.id, metricTypes[kind], chart.xLabel, chart.yLabel].join(" "));
      if ((type !== "all" && type !== kind) || !terms.every(term => text.includes(term))) return [];
      return [{ ...group, index, chart, type: kind }];
    });
    if (sort === "asc" || sort === "desc") filtered.sort((a, b) =>
      (sort === "asc" ? 1 : -1) * a.title.localeCompare(b.title, "en", { numeric: true, sensitivity: "base" }));
    return filtered;
  }

  function groupCharts(charts) {
    const groups = new Map();
    for (const chart of charts) {
      const id = chart.groupId || chart.id;
      if (!groups.has(id)) groups.set(id, { id, title: chart.groupTitle || chart.title, charts: [] });
      groups.get(id).charts.push(chart);
    }
    return [...groups.values()];
  }

  // Job requests have a fixed deadline. Only completed artifacts can extend it
  // as bytes arrive, both in the analysis window and in selection exports.
  async function requestAnalysis(api, path, {onTransfer, ...options}, signal, timeout = 30000) {
    const bounded = new AbortController();
    const abort = () => bounded.abort();
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    let timer = setTimeout(abort, timeout);
    if (onTransfer) {
      let nextUpdate = 0;
      options.onDownloadProgress = (received, total) => {
        if (bounded.signal.aborted) return;
        clearTimeout(timer);
        timer = setTimeout(abort, timeout);
        const now = Date.now();
        if (now < nextUpdate && received !== total) return;
        nextUpdate = now + 500;
        const mib = bytes => bytes < 0.05 * 1024 * 1024 ? "<0.1" : (bytes / (1024 * 1024)).toFixed(1);
        const size = total >= received ? ` / ${mib(total)}` : "";
        onTransfer(`Loading completed analysis · ${mib(received)}${size} MiB`);
      };
    }
    try {
      return await api(path, { ...options, signal: bounded.signal });
    } catch (error) {
      if (onTransfer && bounded.signal.aborted && !signal.aborted)
        throw new Error("Analysis download timed out waiting for data. Retry to load the saved analysis.");
      throw error;
    } finally {
      clearTimeout(timer);
      signal.removeEventListener("abort", abort);
    }
  }

  function createUI({
    api,
    document: doc = root.document,
    renderImage = (svg, signal) => toPNG(svg, doc, signal),
    onJob = () => {},
    pollInterval = 2000,
  }) {
    const $ = (id) => doc.querySelector(`#${id}`);
    const dialog = $("resultImagesDialog");
    let currentID = "",
      currentBatch = false,
      currentSavedOnly = false,
      reconnectOnly = false,
      controller = null,
      revision = 0,
      currentData = null,
      displayedAnalysis = null,
      imagesReady = false,
      objectURLs = [];
    let researchTools = null;
    let imageGroups = [], imageAssets = new Map(), selectedProtocol = "common", imageFailure = "";
    const protocolControls = $("resultImageProtocols");
    const imageList = $("resultImagesGrid");
    const expandedGroups = new Set();
    const searchInput = $("resultMetricSearch"), typeInput = $("resultMetricType"), sortInput = $("resultMetricSort");
    typeInput.innerHTML = '<option value="all">All Types</option>' + Object.entries(metricTypes).map(([id, title]) => `<option value="${id}">${escape(title)}</option>`).join("");
    const peerInput = $("resultPeerGroup");
    let peerGroup = null, groupNames = [];
    function configureGroups(data) {
      const runs = currentBatch ? data.runs : [data];
      groupNames = [...new Set(runs.flatMap(run => (run.groupSeries || []).map(g => g.group)))].sort();
      if (!groupNames.includes(peerGroup)) peerGroup = null;
      $("resultPeerScope").hidden = !groupNames.length;
      peerInput.innerHTML = '<option value="">All Peers</option>' + groupNames.map(group =>
        `<option value="g:${escape(group)}">${escape(research.receiverGroupLabel({ group }))}</option>`).join("");
      peerInput.value = peerGroup == null ? "" : "g:" + peerGroup;
    }
    function savedCharts() {
      const data = currentBatch ? batch.selectPeerGroup(displayedAnalysis, peerGroup)
        : research.selectPeerGroup(displayedAnalysis, peerGroup);
      if (!data) throw new Error("The selected peer group is missing from this analysis.");
      const scope = peerGroup == null ? {} : { peerGroup };
      const coverage = currentBatch ? `${data.runs.length}/${displayedAnalysis.runs.length} completed runs include this group. ` : "";
      const runs = currentBatch ? data.runs : [data];
      const incomplete = runs.filter(run => run.metrics?.measurementIncomplete).length;
      const warning = !incomplete ? "" : runs.length === 1
        ? "Incomplete evidence. " : `Incomplete evidence in ${incomplete} of ${runs.length} runs. `;
      $("resultPeerCoverage").textContent = warning + (peerGroup == null
        ? "View the full run or select one group. The analysis JSON includes all groups."
        : coverage + "Publications use the sender. Delivery uses the receiver and keeps the full path. Traffic and scores use the reporting peer.");
      if (currentBatch) {
        showBatchSummary(data);
        return {
          charts: batch.build(data, buildCharts), id: currentID + "-batch-mean",
          extra: {
            name: data.name || currentID, summary: data.summary, batchId: currentID, aggregation: data.aggregation,
            includedRunIds: data.runs.map(a => a.result.id), excluded: data.excluded, missingRuns: data.missingRuns,
            reliability: data.reliability, absentRunIds: data.absentRunIds, ...scope,
          },
        };
      }
      return { charts: buildCharts(data), id: currentID, extra: { name: data.result.name || currentID, ...scope } };
    }
    peerInput.addEventListener("change", () => {
      if (peerInput.disabled || !displayedAnalysis) return;
      const group = peerInput.value.startsWith("g:") ? peerInput.value.slice(2) : null;
      if (group != null && !groupNames.includes(group)) return;
      peerGroup = group;
      researchTools?.cancel();
      try {
        const { charts, id, extra } = savedCharts();
        void renderTools(charts, id, extra, true);
      } catch (error) {
        clearImages();
        imagesReady = false;
        status(error.message, true);
      }
    });
    function showBatchSummary(data) {
      const summary = $("batchAnalysisSummary");
      if (summary) {
        summary.hidden = false;
        summary.innerHTML = `<summary>Mean metrics and contributing run counts</summary>${batch.reliabilityMarkup(data, escape)}<p class="dialog-help">Equal run weight. Mean, between-run sample SD, and contributing runs (n). Missing evidence is excluded. P95 is the mean of each run's P95.</p><div class="table-wrap"><table><thead><tr><th>Metric</th><th>Mean</th><th>Sample SD</th><th>n / runs</th></tr></thead>${batch.summaryGroups(data.summary).map(group => `<tbody><tr class="metric-category-row"><th colspan="4" scope="rowgroup">${escape(research.categoryLabels[group.category])}</th></tr>${group.rows.map(([key, stat]) => `<tr><th scope="row">${escape(batch.label(key))}</th><td>${number(stat.average)}</td><td>${number(stat.deviation)}</td><td>${number(stat.count)} / ${data.runs.length}</td></tr>`).join("")}</tbody>`).join("")}</table></div>`;
      }
    }
    function resetMetricFilters() {
      searchInput.value = "";
      typeInput.value = "all";
      sortInput.value = "default";
    }
    resetMetricFilters();
    function status(message, error = false) {
      $("resultImagesStatus").textContent = message;
      $("resultImagesStatus").classList.toggle("error", error);
      $("resultImagesStatus").setAttribute("role", error ? "alert" : "status");
      $("retryResultImages").hidden = !error;
    }
    // Detach the browser only: the accepted server job continues after closing.
    function clearImages() {
      imageList.innerHTML = "";
      imageGroups = [];
      expandedGroups.clear();
      $("resultMetricTools").hidden = true;
      imageAssets.clear();
      imageFailure = "";
      protocolControls.hidden = true;
      for (const url of objectURLs) root.URL.revokeObjectURL(url);
      objectURLs = [];
      if ($("downloadAllResultImages"))
        $("downloadAllResultImages").hidden = true;
    }
    function cancel(preserve = false) {
      revision++;
      controller?.abort();
      controller = null;
      researchTools?.cancel();
      if (preserve !== true) {
        currentData = null;
        researchTools?.clearData?.();
        clearImages();
        displayedAnalysis = null;
        peerGroup = null;
        $("resultPeerScope").hidden = true;
        imagesReady = false;
      }
    }
    function blobURL(blob) {
      const url = root.URL.createObjectURL(blob);
      objectURLs.push(url);
      return url;
    }
    function selectedChart(group) {
      return group.charts.find(chart => (chart.category || chart.protocol || "common") === selectedProtocol);
    }
    function updateImage(details) {
      const group = imageGroups[Number(details.dataset.imageIndex)];
      if (!group) return;
      const body = details.querySelector(".result-image-body");
      if (!details.open || details.hidden) {
        body.innerHTML = "";
        delete body.dataset.imageAsset;
        return;
      }
      const chart = selectedChart(group), asset = chart && imageAssets.get(chart.id);
      if (!asset) {
        delete body.dataset.imageAsset;
        const message = !chart ? "No image is available in this category."
          : imageFailure ? "This image could not be prepared. Use Retry to try again."
          : `Preparing ${chart.title}…`;
        body.innerHTML = `<p class="result-image-placeholder">${escape(message)}</p>`;
        return;
      }
      if (body.dataset.imageAsset === chart.id) return;
      body.innerHTML = `<figure><a href="${asset.pngURL}" download="${escape(asset.filename)}.png" aria-label="${escape(`Download ${chart.title} as PNG`)}"><img src="${asset.pngURL}" alt="${escape(chart.title)}" loading="lazy"></a><figcaption><span>${escape(chart.title)}</span><a href="${asset.pngURL}" download="${escape(asset.filename)}.png">PNG ↓</a>${asset.csvURL ? `<a href="${asset.csvURL}" download="${escape(asset.filename)}.csv">CSV ↓</a>` : ""}</figcaption></figure>`;
      body.dataset.imageAsset = chart.id;
    }
    function renderMetricList() {
      for (const details of imageList.querySelectorAll("details[data-image-index]")) {
        const id = imageGroups[Number(details.dataset.imageIndex)]?.id;
        if (id) { if (details.open) expandedGroups.add(id); else expandedGroups.delete(id); }
      }
      const filters = { category: selectedProtocol, query: searchInput.value, type: typeInput.value, sort: sortInput.value };
      const visible = filterMetricGroups(imageGroups, filters);
      const total = filterMetricGroups(imageGroups, { category: selectedProtocol }).length;
      $("resultMetricCount").textContent = `${visible.length} of ${total} metrics`;
      $("clearResultMetricFilters").hidden = !searchInput.value && typeInput.value === "all";
      const sections = Object.entries(metricTypes).map(([type, title]) => {
        const groups = visible.filter(group => group.type === type);
        if (!groups.length) return "";
        return `<section class="result-metric-group" aria-labelledby="metric-type-${type}"><h3 id="metric-type-${type}">${escape(title)}<span>${groups.length}</span></h3><div class="result-metric-items">${groups.map(group => `<details class="result-image" data-image-group="${escape(group.id)}" data-image-index="${group.index}"${expandedGroups.has(group.id) ? " open" : ""}>
          <summary><svg viewBox="0 0 20 20" aria-hidden="true"><path d="m7 5 5 5-5 5"/></svg><span>${escape(group.title)}</span></summary>
          <div class="result-image-body"></div>
        </details>`).join("")}</div></section>`;
      }).join("");
      imageList.innerHTML = sections || '<p class="result-metrics-empty">No matching metrics. Try another name or clear the filters.</p>';
      for (const details of imageList.querySelectorAll("details[open]")) updateImage(details);
    }
    function showImageList(charts, keepFilters = false) {
      imageGroups = groupCharts(charts);
      expandedGroups.clear();
      imageList.innerHTML = "";
      if (!keepFilters) resetMetricFilters();
      const categories = new Set(charts.map(chart => chart.category || chart.protocol || "common"));
      if (!categories.has(selectedProtocol)) selectedProtocol = Object.keys(research.categoryLabels).find(category => categories.has(category)) || "common";
      protocolControls.hidden = categories.size < 2;
      $("resultMetricTools").hidden = false;
      for (const input of protocolControls.querySelectorAll('input[name="resultImageProtocol"]')) {
        input.checked = input.value === selectedProtocol;
        input.disabled = !categories.has(input.value);
      }
      renderMetricList();
    }
    // Disclosure state belongs to the metric, not its filtered DOM position.
    imageList.addEventListener("toggle", event => {
      const details = event.target;
      if (!details.matches("details[data-image-index]")) return;
      const id = imageGroups[Number(details.dataset.imageIndex)]?.id;
      if (id) { if (details.open) expandedGroups.add(id); else expandedGroups.delete(id); }
      updateImage(details);
    }, true);
    protocolControls.addEventListener("change", event => {
      const input = event.target;
      if (input.name !== "resultImageProtocol" || !input.checked || input.disabled || !Object.hasOwn(research.categoryLabels, input.value)) return;
      selectedProtocol = input.value;
      renderMetricList();
    });
    searchInput.addEventListener("input", renderMetricList);
    typeInput.addEventListener("change", renderMetricList);
    sortInput.addEventListener("change", renderMetricList);
    $("clearResultMetricFilters").addEventListener("click", () => {
      searchInput.value = "";
      typeInput.value = "all";
      renderMetricList();
      searchInput.focus();
    });
    async function prepareImages(charts, id, view, requestRevision, extra, keepFilters = false) {
      if (extra?.peerGroup != null) {
        const group = extra.peerGroup, label = research.receiverGroupLabel({ group });
        // Group names can contain path separators or spreadsheet formulas.
        // Only a stable numeric position enters ZIP entry names.
        id += "-group-" + (groupNames.indexOf(group) + 1);
        extra = { ...extra, name: label + " · " + (extra.name || currentID) };
        charts = charts.map(chart => ({
          ...chart, peerGroup: group, source: chart.source?.startsWith(label + " · ") ? chart.source : label + " · " + (chart.source || currentID),
        }));
      }
      const bundle = [];
      charts = charts.map(research.formatChart);
      showImageList(charts, keepFilters);
      try {
        for (const [index, chart] of charts.entries()) {
          if (view.signal.aborted) throw new DOMException("Closed", "AbortError");
          status(`Preparing PNG ${index + 1} / ${charts.length} · ${chart.title}`);
          const png = await renderImage(chartSVG(chart), view.signal);
          if (revision !== requestRevision) return;
          if (!png.startsWith("data:image/png;base64,")) throw new Error("Unable to create a PNG image.");
          const filename = `${id}-${chart.id}`;
          const bytes = Uint8Array.from(root.atob(png.split(",")[1]), c => c.charCodeAt(0));
          const pngURL = png; // Keep previews compatible with the dashboard data: image policy.
          const csv = files?.chartCSV(chart);
          const csvURL = csv ? blobURL(new Blob([csv], { type: "text/csv;charset=utf-8" })) : null;
          imageAssets.set(chart.id, { filename, pngURL, csvURL });
          for (const details of imageList.querySelectorAll("details[open]")) {
            if (selectedChart(imageGroups[Number(details.dataset.imageIndex)])?.id === chart.id) updateImage(details);
          }
          if (files) bundle.push({ name: `${filename}.png`, data: bytes }, { name: `${filename}.csv`, data: csv });
        }
        if (files && bundle.length && $("downloadAllResultImages")) {
          if (extra?.summary) bundle.push({ name: `${id}-summary.csv`, data: batch.summaryCSV(extra.summary, extra.peerGroup) });
          bundle.push({ name: `${id}-chart-definitions.json`, data: JSON.stringify({ charts, ...(extra || {}) }) });
          const link = $("downloadAllResultImages");
          link.href = blobURL(files.zip(bundle));
          link.download = imageZIPFilename(extra?.name, id);
          link.hidden = false;
        }
        status(`${imageGroups.length} images ready. Expand a title to preview and download PNG / CSV. N/A indicates missing evidence or undefined statistics.`);
      } catch (error) {
        if (revision === requestRevision) {
          imageFailure = error.message;
          for (const details of imageList.querySelectorAll("details[open]")) updateImage(details);
        }
        throw error;
      }
    }
    async function renderTools(charts, id, extra, savedView = false) {
      revision++;
      controller?.abort();
      clearImages();
      // Research previews replace the saved-result images; retrying that result
      // must rebuild them even when its analysis snapshot has not changed.
      imagesReady = false;
      const requestRevision = revision,
        view = new AbortController();
      controller = view;
      dialog.setAttribute("aria-busy", "true");
      try {
        await prepareImages(charts, id, view, requestRevision, extra, savedView);
        if (revision === requestRevision) imagesReady = savedView;
      } catch (e) {
        if (revision === requestRevision) status(e.message, true);
      } finally {
        if (revision === requestRevision) {
          controller = null;
          dialog.setAttribute("aria-busy", "false");
        }
      }
    }
    researchTools = root.KPLResearchTools?.create({
      document: doc,
      request,
      render: renderTools,
      status,
      onJob,
      getData: () => currentData,
      getPeerGroup: () => peerGroup,
      escape,
    });
    function delay(signal) {
      return new Promise((resolve, reject) => {
        const done = () => {
          signal.removeEventListener("abort", abort);
          resolve();
        };
        const timer = setTimeout(done, pollInterval);
        const abort = () => {
          clearTimeout(timer);
          signal.removeEventListener("abort", abort);
          reject(new DOMException("Closed", "AbortError"));
        };
        if (signal.aborted) abort();
        else signal.addEventListener("abort", abort, { once: true });
      });
    }
    function request(path, options, signal) {
      return requestAnalysis(api, path, { ...options, cache: "no-store" }, signal);
    }
    async function open(id, { refresh = false, retry = false, isBatch = false, savedOnly = false } = {}) {
      if (!id || (currentID === id && currentBatch === isBatch && controller)) return;
      const readOnlyRetry = reconnectOnly && currentID === id && currentBatch === isBatch && !refresh;
      if (currentID !== id || currentBatch !== isBatch) reconnectOnly = false;
      const preserve = dialog.open && currentID === id && currentBatch === isBatch && !!displayedAnalysis;
      if (!dialog.open || currentID !== id || currentBatch !== isBatch) selectedProtocol = "common";
      cancel(preserve);
      currentID = id;
      currentBatch = isBatch;
      currentSavedOnly = savedOnly;
      if (!preserve) {
        if ($("batchAnalysisSummary")) $("batchAnalysisSummary").hidden = true;
        currentData = null;
        $("resultImagesName").textContent = id;
        $("resultImagesDate").textContent = "";
        $("downloadResultAnalysis").hidden = true;
        $("refreshResultImages").hidden = true;
      }
      if ($("researchTools")) $("researchTools").hidden = true;
      const requestRevision = revision,
        view = new AbortController();
      controller = view;
      const path = `/api/v1/${isBatch ? "batch-analysis-jobs" : "analysis-jobs"}/${encodeURIComponent(id)}`;
      const refreshButton = $("refreshResultImages");
      let postInFlight = false;
      refreshButton.disabled = true;
      peerInput.disabled = true;
      $("resultImagesProgress").hidden = true;
      status(`${preserve ? "Showing saved analysis · " : ""}Checking analysis job…`);
      dialog.setAttribute("aria-busy", preserve ? "false" : "true");
      if (!dialog.open) dialog.showModal();

      function showMetadata(data, job, saved) {
        // Pin downloads to the displayed snapshot, never the in-progress job.
        const download = $("downloadResultAnalysis");
        download.href = `${path}/result?jobId=${encodeURIComponent(data.analysisId)}${saved ? "&saved=1" : ""}`;
        download.download = `${id}${isBatch ? "-batch" : ""}-analysis.json`;
        download.hidden = false;
        refreshButton.hidden = false;
        const suffix = saved ? savedOnly ? " · Saved analysis; original result data is unavailable" : " · Saved analysis; checking for updates" : job.reused ? " · Source unchanged; saved analysis reused" : "";
        if (isBatch) {
          $("resultImagesName").textContent = `${data.name || id} · Batch mean`;
          $("resultImagesDate").textContent = `${batch.description(data)} · Computed ${timeLabel(data.asOf)}${suffix}`;
        } else {
          $("resultImagesName").textContent = data.result.name || id;
          $("resultImagesDate").textContent = `${data.result.state} · Snapshot ${timeLabel(data.asOf)}${suffix}`;
          currentData = data;
        }
      }
      async function showAnalysis(job, analysisID, saved = false) {
        let data = displayedAnalysis;
        if (data?.analysisId !== analysisID) {
          // Construct the same-origin URL locally, including for saved previews.
          data = await request(`${path}/result?jobId=${encodeURIComponent(analysisID)}${saved ? "&saved=1" : ""}`,
            {onTransfer: status}, view.signal);
          if (isBatch) data = batch.validate(data, id); else validateResponse(data, id);
          if (data.analysisId !== analysisID)
            throw new Error("The saved analysis changed. Reopen this result.");
        }
        if (revision !== requestRevision) return;
        const needsImages = displayedAnalysis?.analysisId !== analysisID || !imagesReady;
        if (needsImages) {
          clearImages();
          displayedAnalysis = data;
          configureGroups(data);
          imagesReady = false;
        }
        showMetadata(data, job, saved);
        if (needsImages) {
          const { charts, id: exportID, extra } = savedCharts();
          await prepareImages(charts, exportID, view, requestRevision, extra);
          if (revision !== requestRevision) return;
          imagesReady = true;
        }
        dialog.setAttribute("aria-busy", "false");
      }
      try {
        let job = await request(path, {}, view.signal);
        if (revision !== requestRevision) return;
        if ((isBatch ? job.batchId : job.runId) !== id) throw new Error("Unexpected analysis job response.");
        reconnectOnly = false;
        $("retryResultImages").textContent = "Retry";
        const needsUpdate = !readOnlyRetry && (refresh || job.stale || job.state === "idle" ||
          (retry && ["failed", "interrupted", "canceled"].includes(job.state)));
        const savedID = job.state === "completed" || job.state === "idle" && job.stale ? job.id : job.savedAnalysisId;
        if (savedOnly) {
          if (!savedID) throw new Error("No completed analysis snapshot remains. Retry the missing runs before requesting a new analysis.");
          await showAnalysis(job, savedID, true);
          refreshButton.hidden = true;
          status("Showing saved analysis. Original result data is unavailable; retry the missing runs before analyzing new observations.");
          return;
        }
        if (savedID && (needsUpdate || job.state !== "completed")) {
          try {
            await showAnalysis(job, savedID, true);
          } catch (error) {
            if (view.signal.aborted || [401, 403].includes(error.status)) throw error;
            // A missing/replaced/unreadable cache must not prevent checking or
            // computing the current result. Keep an already displayed snapshot.
          }
        }
        if (revision !== requestRevision) return;
        if (needsUpdate) {
          status(`${displayedAnalysis ? "Showing saved analysis · " : ""}Requesting analysis update…`);
          postInFlight = true;
          job = await request(path + (refresh ? "?refresh=1" : ""), { method: "POST", headers: {"Content-Type": "application/json"},
            body: JSON.stringify({expectedAnalysis: {id: job.id || "", state: job.state || "idle"}}) }, view.signal);
          postInFlight = false;
        }
        if (readOnlyRetry && job.state === "idle") {
          status("No analysis job is currently admitted. Choose Retry to submit a new request.", true);
          return;
        }
        while (true) {
          if (revision !== requestRevision) return;
          if ((isBatch ? job.batchId : job.runId) !== id ||
            !["queued", "running", "completed", "failed", "interrupted", "canceled"].includes(job.state))
            throw new Error("Unexpected analysis job response.");
          onJob(job);
          if (!displayedAnalysis) $("resultImagesDate").textContent =
            `Requested ${timeLabel(job.createdAt)} · Snapshot ${timeLabel(job.snapshotAt)}`;
          const description = isBatch && pendingJob(job) ? `${job.completedRuns || 0}/${job.totalRuns} runs complete · ${jobDescription(job)}` : jobDescription(job);
          status(`${displayedAnalysis && pendingJob(job) ? "Showing saved analysis · " : ""}${description}`);
          const progress = $("resultImagesProgress");
          progress.hidden = !pendingJob(job);
          if (job.state === "running" && (isBatch || ["events.jsonl", "observations.jsonl"].includes(job.phase) && job.totalBytes > 0))
            progress.value = Math.max(0, Math.min(100, job.progress));
          else progress.removeAttribute("value");
          if (!pendingJob(job)) break;
          await delay(view.signal);
          job = await request(path, {}, view.signal);
        }
        if (job.state !== "completed")
          throw new Error(job.error || `Analysis ${job.state}. Retry to start again.`);
        // A completed job can outlive a missing or unreadable artifact. Keep
        // explicit recomputation reachable even before the first preview loads.
        refreshButton.hidden = false;
        await showAnalysis(job, job.id);
        if (revision !== requestRevision) return;
        if (!isBatch) researchTools?.setData(currentData);
        const reuseDetail = runReuseDescription(job);
        status(`${imageGroups.length} images ready. Expand a title to preview and download PNG / CSV. N/A indicates missing evidence or undefined statistics.${job.reused ? " Source unchanged; saved analysis reused." : ""}${reuseDetail ? " " + reuseDetail : ""}`);
      } catch (error) {
        if (revision === requestRevision) {
          const queueFull = error.status === 503 && /^(?:batch )?analysis queue is full(?:;|$)/i.test(error.message || "");
          const uncertain = error.code === "analysis-attempt-changed" || postInFlight && (error.accepted === true
            || !Number.isInteger(error.status) || error.status === 408 || error.status >= 500 && error.accepted !== false && !queueFull);
          if (uncertain) { reconnectOnly = true; $("retryResultImages").textContent = "Refresh status"; }
          const message = uncertain ? `Analysis request outcome unknown. Refresh status to inspect the current job before retrying. ${error.message}`
            : error.name === "AbortError"
            ? "Status request timed out. The server job continues; retry to reconnect."
            : error.message;
          status(`${displayedAnalysis ? "Showing saved analysis · " : ""}${message}`, true);
          if (displayedAnalysis) $("resultImagesDate").textContent = $("resultImagesDate").textContent.replace("checking for updates", "update not confirmed");
        }
      } finally {
        if (revision === requestRevision) {
          controller = null;
          refreshButton.disabled = false;
          peerInput.disabled = false;
          $("resultImagesProgress").hidden = true;
          dialog.setAttribute("aria-busy", "false");
        }
      }
    }
    $("closeResultImages").addEventListener("click", () => dialog.close());
    dialog.addEventListener("close", () => {
      // A queued close can arrive after another result has opened.
      if (!dialog.open) cancel();
    });
    $("retryResultImages").addEventListener("click", () => {
      void open(currentID, { retry: true, isBatch: currentBatch, savedOnly: currentSavedOnly });
    });
    $("refreshResultImages").addEventListener("click", () => {
      void open(currentID, { refresh: true, isBatch: currentBatch, savedOnly: currentSavedOnly });
    });
    return {
      open,
      openBatch: (id, options = {}) => open(id, { ...options, isBatch: true }),
      remove: (id) => {
        if (currentID === id) {
          cancel();
          currentID = "";
          dialog.close();
        }
      },
    };
  }
  let ui;
  const exported = {
    buildCharts,
    groupCharts,
    filterMetricGroups,
    metricTypes,
    chartSVG,
    metricValue,
    trafficPoints,
    bandwidthPoints,
    observationPoints,
    validateResponse,
    requestAnalysis,
    createUI,
    jobDescription,
    pendingJob,
    imageZIPFilename,
    init: (options) => {
      ui = createUI(options);
    },
    open: (id) => ui?.open(id),
    openBatch: (id, options) => ui?.openBatch(id, options),
    remove: (id) => ui?.remove(id),
  };
  if (typeof module !== "undefined" && module.exports)
    module.exports = exported;
  else root.KPLResultImages = exported;
})(globalThis);
