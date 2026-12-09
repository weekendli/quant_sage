"use strict";

const element = (id) => document.getElementById(id);
const seriesColors = ["#8be3b6", "#79bff9", "#e9a0e8"];
const stateNames = ["state_0", "state_1", "state_2"];
const statusNames = {
  ACTIVE: "已确认", UNKNOWN: "未确认", WARMUP: "预热",
  MODEL_UNAVAILABLE: "模型不可用", KNOWN_SOURCE_GAP: "已知数据缺口", NO_INPUT: "缺输入",
};
const plotOptions = {responsive: true, displaylogo: false, scrollZoom: true};
const grid = "#2b3b34";
const axis = {gridcolor: grid, zerolinecolor: grid, fixedrange: true};
const number = new Intl.NumberFormat("zh-CN");
const msToPlot = (ms) => new Date(ms + 28800000).toISOString().slice(0, -1);
const localTime = (ms) => ms == null ? "—" : msToPlot(ms).slice(11, 23);
let catalog, replay;
let replayVersion = 0;
let responseVersion = 0;

async function request(path, params = {}) {
  const reply = await fetch(path + "?" + new URLSearchParams(params));
  if (!reply.ok) {
    const error = await reply.json().catch(() => ({}));
    throw new Error(typeof error.detail === "string" ? error.detail : `请求失败 (${reply.status})`);
  }
  return reply.json();
}
function options(id, values, preferred) {
  const control = element(id);
  control.replaceChildren(...values.map(([value, text]) => new Option(text, value)));
  if (values.some(([value]) => value === preferred)) control.value = preferred;
}
function scope() {
  return {contract: element("contract").value, run: element("run").value};
}
function selectedEvents() {
  return replay.events.filter((event) =>
    [["item", "item_id"], ["type", "event_type"], ["direction", "direction"]].every(
      ([id, field]) => !element(id).value || event[field] === element(id).value));
}
function updateEventFilters() {
  const groups = replay.event_groups;
  const items = [...new Set(groups.map((row) => row.item_id))].sort();
  options("item", [["", "全部特征"], ...items.map((v) => [v, v])], element("item").value);
  updateEventTypes();
}
function updateEventTypes() {
  const item = element("item").value;
  const groups = replay.event_groups.filter((row) => !item || row.item_id === item);
  const types = [...new Set(groups.map((row) => row.event_type))].sort();
  options("type", [["", "全部类型"], ...types.map((v) => [v, v])], element("type").value);
  updateDirections();
}
function updateDirections() {
  const item = element("item").value;
  const type = element("type").value;
  const dirs = [...new Set(replay.event_groups.filter(
    (row) => (!item || row.item_id === item) && (!type || row.event_type === type)
  ).map((row) => row.direction))].sort();
  options("direction", [["", "全部方向"], ...dirs.map((v) => [v, v])], element("direction").value);
}
function resetResponse() {
  responseVersion++;
  element("response").hidden = true;
  element("response-status").textContent = "选定一类事件后，可查看季度响应。";
}
function focusEvent(event) {
  if (!replay) return;
  const at = event.trigger_ms;
  const day = element("day").value;
  const chart = element("replay");
  const shapes = chart.layout.shapes.filter((shape) => shape.name !== "selected event");
  shapes.push({
    name: "selected event", type: "rect", xref: "x", yref: "paper", y0: 0, y1: 1,
    x0: msToPlot(event.start_ms), x1: msToPlot(event.end_ms || event.censor_ms || at),
    fillcolor: "#ffca84", opacity: 0.17, line: {width: 0}, layer: "below",
  }, {
    name: "selected event", type: "line", xref: "x", yref: "paper", y0: 0, y1: 1,
    x0: msToPlot(at), x1: msToPlot(at), line: {color: "#ffca84", width: 1, dash: "dot"},
  });
  const window = replay.quotes.filter((quote) => Math.abs(quote.ms - at) <= 120000);
  const prices = window.map((quote) => (quote.bid + quote.ask) / 2);
  const updates = {"xaxis.range": [msToPlot(at - 120000), msToPlot(at + 120000)], shapes};
  if (prices.length) {
    const low = Math.min(...prices);
    const high = Math.max(...prices);
    const pad = Math.max((high - low) * 0.1, 0.0025);
    updates["yaxis.range"] = [low - pad, high + pad];
  }
  Plotly.relayout(chart, updates);
  element("scope").textContent = `${day} · ${localTime(at)} · ${event.item_id} · ${event.event_type} · ${event.direction}`;
}
function appendCell(row, value) {
  const cell = row.insertCell();
  cell.textContent = value;
  return cell;
}
function updateTable(events) {
  const table = element("event-table");
  table.replaceChildren();
  const shown = events.slice(0, 250);
  element("event-count").textContent = events.length
    ? `当前交易日 ${number.format(events.length)} 个匹配事件${shown.length < events.length ? "，表格显示前 250 个" : ""}。`
    : "当前交易日没有匹配事件。";
  for (const event of shown) {
    const row = table.insertRow();
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = localTime(event.trigger_ms);
    button.addEventListener("click", () => {
      focusEvent(event);
      element("replay-title").scrollIntoView({block: "start"});
    });
    appendCell(row, "").append(button);
    appendCell(row, event.item_id);
    appendCell(row, event.event_type);
    appendCell(row, `${event.direction} / ${event.strength}`);
    appendCell(row, event.end_ms ? localTime(event.end_ms) :
      event.censor_ms ? `${localTime(event.censor_ms)} 截尾` : "—");
    appendCell(row, event.robust_z_peak?.toFixed(2) ?? "—");
  }
}
function lineData(points, maxGap, getter) {
  const result = {x: [], y: []};
  let previous;
  for (const row of points) {
    const session = row.session_id || row.session;
    if (previous && (session !== (previous.session_id || previous.session)
        || row.ms - previous.ms > maxGap)) {
      result.x.push(msToPlot(row.ms));
      result.y.push(null);
    }
    result.x.push(msToPlot(row.ms));
    result.y.push(getter(row) ?? null);
    previous = row;
  }
  return result;
}
function layout(height) {
  return {
    height, paper_bgcolor: "#17201d", plot_bgcolor: "#121a17",
    font: {color: "#d8e7de", size: 12}, margin: {l: 67, r: 16, t: 46, b: 50},
    legend: {orientation: "h", x: 0, y: 1.08, font: {size: 11}},
    hovermode: "closest", dragmode: "zoom",
  };
}
function quoteTrace(name, color, getter, yaxis, legend = true) {
  return {
    ...lineData(replay.quotes, 5000, getter), name, yaxis, showlegend: legend,
    type: "scattergl", mode: "lines", line: {color, width: 1.3},
    hovertemplate: "%{x|%H:%M:%S.%L} · %{y:.4f}<extra>%{fullData.name}</extra>",
  };
}
function eventLabel(event) {
  return `${event.item_id}<br>${event.event_type} · ${event.direction} · ${event.strength}`
    + `<br>触发 ${localTime(event.trigger_ms)} · 检测 ${localTime(event.detected_ms)}`
    + `<br>结束 ${localTime(event.end_ms)} · 截尾 ${localTime(event.censor_ms)}`;
}
function renderCoverage() {
  const output = element("coverage");
  output.replaceChildren();
  const labels = Object.entries(replay.status_counts).map(
    ([key, count]) => `${statusNames[key] || key} ${number.format(count)}`
  );
  if (!labels.length) labels.push("该日无趋势记录");
  if (replay.model_reason) labels.push(replay.model_reason);
  for (const label of labels) {
    const chip = document.createElement("span");
    chip.className = "chip";
    chip.textContent = label;
    output.append(chip);
  }
}
function stateShapes() {
  const intervals = [];
  for (const state of replay.states) {
    const active = state.confirmed_state;
    if (!active || !stateNames.includes(active)) continue;
    const last = intervals.at(-1);
    if (last && last.state === active && last.session === state.session_id && last.end === state.ms) {
      last.end += 60000;
    } else {
      intervals.push({state: active, session: state.session_id, start: state.ms, end: state.ms + 60000});
    }
  }
  return intervals.map((span) => ({
    type: "rect", xref: "x", yref: "y5 domain", y0: 0, y1: 1,
    x0: msToPlot(span.start), x1: msToPlot(span.end),
    fillcolor: seriesColors[stateNames.indexOf(span.state)], line: {width: 0}, layer: "below",
  }));
}
async function renderReplay({resetRange = false} = {}) {
  const events = selectedEvents();
  updateTable(events);
  element("compare").disabled = !["item", "type", "direction"].every((id) => element(id).value);
  const lanes = [...new Set(events.map((event) => event.item_id))].sort();
  const spread = element("quote-track").value === "spread";
  const bookTraces = spread
    ? [quoteTrace("买卖一价差", "#ffca84", (row) => row.ask - row.bid, "y2")]
    : [quoteTrace("买一量", "#8be3b6", (row) => row.bid_size, "y2"),
       quoteTrace("卖一量", "#e9a0e8", (row) => row.ask_size, "y2")];
  const traces = [
    quoteTrace("买一", "#5a9979", (row) => row.bid, "y", false),
    quoteTrace("卖一", "#a979a1", (row) => row.ask, "y", false),
    quoteTrace("Mid", "#edf4e9", (row) => (row.bid + row.ask) / 2, "y"),
    ...bookTraces,
    {
      x: events.map((event) => msToPlot(event.trigger_ms)), y: events.map((event) => event.item_id),
      yaxis: "y3", name: "事件", type: "scattergl", mode: "markers",
      marker: {size: 7, color: events.map((event) => event.direction === "lower" ? "#ffca84" : "#79bff9"),
        symbol: events.map((event) => event.direction === "lower" ? "triangle-down" : "triangle-up")},
      text: events.map(eventLabel), customdata: events.map((event) => event.episode_id),
      hovertemplate: "%{text}<extra></extra>",
    },
    ...stateNames.map((state, index) => ({
      ...lineData(replay.states, 60000, (row) => row.probabilities[state]),
      name: state, yaxis: "y4", type: "scatter", mode: "lines",
      line: {color: seriesColors[index], width: 1.7},
      hovertemplate: "%{x|%H:%M} · %{y:.3f}<extra>%{fullData.name}</extra>",
    })),
    {
      x: replay.states.map((state) => msToPlot(state.ms)),
      y: replay.states.map(() => 0.5), yaxis: "y5", name: "当分钟状态", showlegend: false,
      type: "scatter", mode: "markers",
      marker: {
        size: replay.states.map((state) => state.confirmed_state ? 3 : 4),
        color: replay.states.map((state) =>
          state.confirmed_state ? seriesColors[stateNames.indexOf(state.confirmed_state)] : "#53635a"),
      },
      text: replay.states.map((state) =>
        `${state.confirmed_state || "—"} · ${statusNames[state.status] || state.status}`
        + `<br>当点最高概率状态 ${state.raw_state || "—"}`),
      hovertemplate: "%{x|%H:%M} · %{text}<extra></extra>",
    },
    {
      x: replay.transitions.flatMap((row) => [msToPlot(row.candidate_ms), msToPlot(row.confirmed_ms), null]),
      y: replay.transitions.flatMap(() => [0.86, 0.86, null]), yaxis: "y4",
      name: "候选至确认", type: "scatter", mode: "lines+markers",
      marker: {color: "#ffca84", symbol: "diamond-open", size: 6},
      line: {color: "#ffca84", width: 1.3, dash: "dot"},
      text: replay.transitions.flatMap((row) => [
        `候选 ${localTime(row.candidate_ms)}`,
        `${row.previous_state} → ${row.new_state}<br>确认 ${localTime(row.confirmed_ms)} · p=${row.probability.toFixed(3)}`,
        null,
      ]),
      hovertemplate: "%{text}<extra></extra>",
    },
  ];
  const day = element("day").value;
  const chart = element("replay");
  const range = [day + "T09:30:00", day + "T15:15:00"];
  const shapes = stateShapes();
  if (replay.threshold != null) {
    shapes.push({type: "line", xref: "paper", yref: "y4", x0: 0, x1: 1,
      y0: replay.threshold, y1: replay.threshold, line: {color: "#9aaf9e", dash: "dot", width: 1}});
  }
  await Plotly.react(chart, traces, {
    ...layout(610),
    xaxis: {type: "date", range: resetRange ? range : chart.layout?.xaxis?.range || range,
      tickformat: "%H:%M", gridcolor: grid, anchor: "y5", title: {text: "北京时间"}},
    yaxis: {...axis, domain: [.72, 1], title: {text: "价格"},
      ...(resetRange ? {} : {range: chart.layout?.yaxis?.range})},
    yaxis2: {...axis, domain: [.54, .69], title: {text: spread ? "价差（报价单位）" : "挂单量（手）"}},
    yaxis3: {domain: [.28, .51], type: "category", categoryorder: "array", categoryarray: lanes,
      showticklabels: lanes.length <= 5, tickfont: {size: 9}, automargin: true, fixedrange: true,
      title: {text: "事件"}},
    yaxis4: {...axis, domain: [.075, .25], range: [0, 1], title: {text: "状态概率"}, nticks: 4},
    yaxis5: {domain: [0, .047], title: {text: "状态"}, range: [0, 1], showticklabels: false, fixedrange: true},
    shapes,
  }, plotOptions);
  chart.removeAllListeners("plotly_click");
  chart.on("plotly_click", ({points}) => {
    const value = points[0]?.customdata;
    const event = events.find((row) => row.episode_id === value);
    if (event) focusEvent(event);
  });
}

async function renderTrendHistory(days) {
  const chart = element("trend-history");
  const points = days.filter((day) => day.grid_points);
  const bars = (name, color, getter) => ({
    type: "bar", name, marker: {color}, x: points.map((day) => day.day), y: points.map(getter),
    hovertemplate: "%{x} · %{y} 分钟<extra>%{fullData.name}</extra>",
  });
  await Plotly.react(chart, [
    bars("已确认", "#8be3b6", (day) => day.confirmed),
    bars("模型不可用", "#5d645e", (day) => day.no_model),
    bars("其他未确认", "#c79161", (day) => day.grid_points - day.confirmed - day.no_model),
  ], {
    ...layout(230), barmode: "stack",
    xaxis: {type: "category", nticks: 9, tickangle: 0},
    yaxis: {...axis, title: {text: "分钟"}, rangemode: "tozero", nticks: 4},
    annotations: points.length ? [] : [{
      text: "该合约没有趋势网格", xref: "paper", yref: "paper", x: .5, y: .5, showarrow: false,
    }],
  }, plotOptions);
  chart.removeAllListeners("plotly_click");
  chart.on("plotly_click", ({points}) => {
    const day = points[0]?.x;
    if (day && [...element("day").options].some((option) => option.value === day)) {
      element("day").value = day;
      element("replay-title").scrollIntoView({block: "start"});
      loadDay();
    }
  });
}

async function loadDay() {
  const version = ++replayVersion;
  const day = element("day").value;
  if (!day) return;
  replay = null;
  element("status").textContent = "加载行情和研究产物…";
  element("compare").disabled = true;
  try {
    const current = await request("/api/replay", {...scope(), day});
    if (version !== replayVersion) return;
    replay = current;
    renderCoverage();
    updateEventFilters();
    await renderReplay({resetRange: true});
    if (version !== replayVersion) return;
    const {contract, run} = scope();
    element("scope").textContent = `${contract} · ${day} · ${number.format(replay.quotes.length)} 条有效报价快照`;
    const eventSource = catalog.runs[run];
    element("source").textContent = `事件运行 ${run || "—"}${eventSource ? " · " + eventSource.hash : ""}。趋势运行 ${catalog.trend_runs[contract] || "—"}。`;
    element("status").textContent = replay.quotes.length ? "" : "该日没有有效报价，仍可检查已记录的事件和趋势。";
  } catch (error) {
    if (version === replayVersion) element("status").textContent = error.message;
  }
}
async function loadDates() {
  const version = ++replayVersion;
  replay = null;
  resetResponse();
  element("status").textContent = "读取交易日…";
  element("compare").disabled = true;
  element("day").disabled = true;
  try {
    const days = await request("/api/dates", scope());
    if (version !== replayVersion) return;
    const preferred = days.some((row) => row.day === element("day").value) ? element("day").value :
      (days.some((row) => row.day === "2025-03-20" && row.confirmed) ? "2025-03-20" :
        (days.findLast((row) => row.confirmed && row.events) || days.findLast((row) => row.confirmed) ||
        days.findLast((row) => row.events) || days.at(-1))?.day);
    options("day", days.map((row) => [row.day,
      `${row.day} · ${row.events || 0} 事件 · ${row.confirmed || 0} 已确认分钟`]), preferred);
    await renderTrendHistory(days);
    if (version !== replayVersion) return;
    if (days.length) await loadDay();
    else element("status").textContent = "这个合约没有可回放交易日。";
  } catch (error) {
    if (version === replayVersion) element("status").textContent = error.message;
  } finally {
    element("day").disabled = false;
  }
}
function changeContract() {
  const contract = element("contract").value;
  const runs = Object.entries(catalog.runs).filter(([, row]) => row.instruments.includes(contract))
    .sort(([, a], [, b]) => Number(!a.rows) - Number(!b.rows) || a.step - b.step);
  const preferred = runs.find(([, row]) => row.rows && row.step === 10 && row.items.includes("depth_level_now"));
  const shortItems = (items) => items.length > 3 ? items.slice(0, 2).join(" / ") + ` 等 ${items.length} 项` : items.join(" / ");
  options("run", [["", "仅看行情和趋势"], ...runs.map(([key, row]) =>
    [key, `${row.step}s · ${shortItems(row.items)} · ${key.slice(-8)}${row.rows ? "" : " · 空"}`])],
  preferred?.[0] || runs[0]?.[0]);
  loadDates();
}
async function renderResponse() {
  const version = ++responseVersion;
  const params = {...scope(), item: element("item").value, event_type: element("type").value,
    direction: element("direction").value};
  const chart = element("response");
  chart.hidden = true;
  element("response-status").textContent = "汇总季度事件窗口…";
  try {
    const result = await request("/api/response", params);
    if (version !== responseVersion) return;
    const zero = result.series.find((row) => row.offset_s === 0).n;
    element("response-status").textContent =
      `${params.item} · ${params.event_type} · ${params.direction}　｜　${number.format(result.episodes)} 个事件，` +
      `${number.format(zero)} 个有有效锚点，${number.format(result.trigger_fallback)} 个按触发时间对齐。`;
    if (!zero) return;
    chart.hidden = false;
    const x = result.series.map((row) => row.offset_s);
    const line = (field, name, color) => ({
      x, y: result.series.map((row) => row[field]), name, type: "scatter", mode: "lines",
      line: {color}, hovertemplate: "%{x}s · %{y:.2f} ticks<extra>%{fullData.name}</extra>",
    });
    await Plotly.react(chart, [
      {...line("q25", "25% 分位", "#456e59"), showlegend: false},
      {...line("q75", "25–75% 分位带", "#456e59"), fill: "tonexty", fillcolor: "#305844"},
      line("median", "中位数", "#8be3b6"),
      {x, y: result.series.map((row) => row.n), yaxis: "y2", name: "有效样本数",
        type: "bar", marker: {color: "#665d49"}, hovertemplate: "%{x}s · n=%{y}<extra></extra>"},
    ], {
      ...layout(340), xaxis: {title: {text: "距事件锚点（秒）"}, gridcolor: grid, anchor: "y2"},
      yaxis: {...axis, title: {text: "Mid 位移（ticks）"}, domain: [.33, 1]},
      yaxis2: {...axis, title: {text: "样本数"}, domain: [0, .24], rangemode: "tozero", nticks: 3},
      shapes: [{type: "line", x0: 0, x1: 0, yref: "paper", y0: 0, y1: 1,
        line: {color: "#ffca84", width: 1, dash: "dot"}}],
    }, plotOptions);
    element("response-title").scrollIntoView({block: "start"});
  } catch (error) {
    if (version === responseVersion) element("response-status").textContent = error.message;
  }
}

element("contract").addEventListener("change", changeContract);
element("run").addEventListener("change", loadDates);
element("day").addEventListener("change", loadDay);
element("quote-track").addEventListener("change", () => {
  if (replay) renderReplay();
});
element("reset").addEventListener("click", () => {
  if (replay) renderReplay({resetRange: true});
});
element("compare").addEventListener("click", renderResponse);
for (const [id, update] of [["item", updateEventTypes], ["type", updateDirections], ["direction", () => {}]]) {
  element(id).addEventListener("change", () => {
    if (!replay) return;
    update();
    resetResponse();
    renderReplay();
  });
}
request("/api/catalog").then((data) => {
  catalog = data;
  options("contract", catalog.contracts.map((value) => [value, value]), "T2506");
  changeContract();
}).catch((error) => { element("status").textContent = error.message; });
