(() => {
  "use strict";

  const root = document.querySelector("[data-scheduler-page]");
  if (!root) return;

  const page = root.dataset.schedulerPage;
  const timezone = root.dataset.schedulerTimezone || "UTC";
  const FILTER_KEYS = [
    "view",
    "task_kind",
    "dispatch_status",
    "run_status",
    "run_id",
    "run_id_prefix",
    "created_from",
    "created_to",
    "limit",
    "cursor",
  ];
  const TERMINAL_RUN_STATUSES = new Set([
    "COMPLETE",
    "FAILED",
    "PARTIAL",
    "BLOCKED",
    "SKIPPED",
    "NO_WORK",
    "SUCCEEDED",
  ]);
  const TERMINAL_DISPATCH_STATUSES = new Set(["DONE", "FAILED", "NOT_QUEUED"]);
  const BACKOFF_MS = [10_000, 20_000, 40_000, 60_000];
  const DEFAULT_POLL_MS = 5_000;
  const KIND_LABELS = {
    feature: "Feature",
    event: "Event",
    composite: "Composite",
    phenomenon: "Phenomenon",
    unknown: "Unknown",
  };

  const refreshControl = root.querySelector("[data-scheduler-refresh]");
  const pauseControl = root.querySelector("[data-scheduler-pause]");
  const liveStatus = root.querySelector("[data-scheduler-live-status]");
  const liveError = root.querySelector("[data-scheduler-live-error]");
  const lastSuccess = root.querySelector("[data-scheduler-last-success]");
  const connectionDot = document.querySelector("[data-owner-connection-dot]");
  const connectionLabel = document.querySelector("[data-owner-connection-label]");
  const summaryRegion = root.querySelector("[data-scheduler-summary-region]");
  const summaryStale = root.querySelector("[data-scheduler-summary-stale]");
  const taskRegion = root.querySelector("[data-scheduler-tasks]");
  const tableStale = root.querySelector("[data-scheduler-table-stale]");
  const tableMount = root.querySelector("[data-scheduler-table-mount]");
  const detailHeader = root.querySelector("[data-scheduler-detail-header]");
  const detailStale = root.querySelector("[data-scheduler-detail-stale]");
  const detailRunBadge = root.querySelector("[data-detail-run-badge]");
  const detailDispatchBadge = root.querySelector("[data-detail-dispatch-badge]");

  const state = {
    generation: 0,
    controllers: new Set(),
    timer: null,
    inFlight: false,
    roundPromise: null,
    pendingManual: false,
    pendingAuto: false,
    paused: false,
    failures: 0,
    autoStopped: false,
    terminalReached: false,
    view: root.dataset.schedulerView || currentQuery().get("view") || "all",
  };

  const dateFormatter = new Intl.DateTimeFormat("en-CA", {
    timeZone: timezone,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  });

  if (pauseControl) pauseControl.hidden = false;

  function currentQuery() {
    return new URLSearchParams(window.location.search);
  }

  function apiQuery() {
    const source = currentQuery();
    const result = new URLSearchParams();
    for (const key of FILTER_KEYS) {
      const value = source.get(key);
      if (value !== null && value !== "") result.set(key, value);
    }
    return result;
  }

  function listApiUrl() {
    const query = apiQuery().toString();
    return `/api/scheduler/tasks${query ? `?${query}` : ""}`;
  }

  function detailPageUrl(runId) {
    const query = apiQuery();
    const tz = currentQuery().get("tz");
    if (tz === "utc" || tz === "shanghai") query.set("tz", tz);
    const suffix = query.toString();
    return `/scheduler/tasks/${encodeURIComponent(runId)}${suffix ? `?${suffix}` : ""}`;
  }

  function urlWithCursor(cursor) {
    const url = new URL(window.location.href);
    if (cursor) url.searchParams.set("cursor", cursor);
    else url.searchParams.delete("cursor");
    return `${url.pathname}${url.search}`;
  }

  function formatDate(value, fallback = "未知") {
    if (!value) return fallback;
    const parsed = new Date(value);
    if (Number.isNaN(parsed.getTime())) return String(value);
    const parts = Object.fromEntries(
      dateFormatter.formatToParts(parsed).map((part) => [part.type, part.value]),
    );
    return `${parts.year}-${parts.month}-${parts.day}T${parts.hour}:${parts.minute}:${parts.second} ${timezone}`;
  }

  function text(value, fallback = "未知") {
    return value === null || value === undefined || value === "" ? fallback : String(value);
  }

  function setText(selector, value, fallback = "未知") {
    const node = root.querySelector(selector);
    if (node) node.textContent = text(value, fallback);
  }

  function show(node, visible) {
    if (node) node.hidden = !visible;
  }

  function setStatus(message, tone = "") {
    if (!liveStatus) return;
    liveStatus.textContent = message;
    liveStatus.className = `scheduler-live-status${tone ? ` ${tone}` : ""}`;
  }

  function setLiveError(errors) {
    if (!liveError) return;
    if (!errors.length) {
      liveError.textContent = "";
      liveError.hidden = true;
      return;
    }
    const seen = new Set();
    const rendered = [];
    for (const error of errors) {
      const code = error.code || "REFRESH_ERROR";
      let message = String(error.message || "");
      if (message.startsWith(`${code}:`)) {
        message = message.slice(code.length + 1).trim();
      }
      const key = `${code}: ${message}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const request = error.requestId ? ` · request_id ${error.requestId}` : "";
      rendered.push(`${key}${request}`);
    }
    liveError.textContent = rendered.join(" | ");
    liveError.hidden = false;
  }

  function setStale(region, badge, stale) {
    if (region) region.classList.toggle("is-stale", stale);
    show(badge, stale);
  }

  function setLastSuccess(value) {
    if (!lastSuccess || !value) return;
    lastSuccess.textContent = formatDate(value);
  }

  function setOwnerConnection(error = null) {
    const status = error ? Number(error.status || 0) : 0;
    const offline = Boolean(
      error && (status === 0 || status === 503 || status === 504),
    );
    if (connectionDot) {
      connectionDot.classList.toggle("offline", offline);
      connectionDot.classList.toggle("online", !offline);
    }
    if (connectionLabel) {
      connectionLabel.textContent = offline
        ? (status === 0 ? "owner 连接中断" : "owner 离线")
        : "owner 已连接";
    }
  }

  function requestError(payload, response) {
    const documentError = payload && typeof payload === "object" ? payload.error : null;
    const error = new Error(
      documentError?.message || `HTTP ${response.status}`,
    );
    error.status = response.status;
    error.code = documentError?.code || `HTTP_${response.status}`;
    error.retryable = documentError?.retryable === true;
    error.requestId = payload?.meta?.request_id || response.headers.get("X-Request-ID");
    return error;
  }

  async function fetchApi(url, controller) {
    let response;
    try {
      response = await fetch(url, {
        cache: "no-store",
        headers: { Accept: "application/json" },
        signal: controller.signal,
      });
    } catch (error) {
      if (error.name === "AbortError") throw error;
      const networkError = new Error(error.message || "网络请求失败");
      networkError.status = 0;
      networkError.code = "NETWORK_ERROR";
      networkError.retryable = true;
      throw networkError;
    }
    let payload = null;
    try {
      payload = await response.json();
    } catch (error) {
      if (error.name === "AbortError") throw error;
    }
    if (!response.ok || (payload && payload.error)) {
      throw requestError(payload, response);
    }
    return payload;
  }

  function isAbort(error) {
    return error && error.name === "AbortError";
  }

  function isFatal(error) {
    if (error.code === "SCHEDULER_UNSUPPORTED") return true;
    if (error.status === 408) return false;
    return error.status >= 400 && error.status < 500;
  }

  function canAutoRefresh() {
    return !state.paused
      && !document.hidden
      && !state.autoStopped
      && !state.terminalReached;
  }

  function clearTimer() {
    if (state.timer !== null) {
      window.clearTimeout(state.timer);
      state.timer = null;
    }
  }

  function abortActive() {
    state.generation += 1;
    for (const controller of state.controllers) controller.abort();
    state.controllers.clear();
    clearTimer();
  }

  function scheduleNext(delay = DEFAULT_POLL_MS) {
    clearTimer();
    if (!canAutoRefresh()) return;
    const seconds = Math.round(delay / 1000);
    setStatus(`自动刷新：上一轮完成后 ${seconds} 秒`);
    state.timer = window.setTimeout(() => {
      state.timer = null;
      void runRound(false);
    }, delay);
  }

  function finishRound(errors) {
    if (!errors.length) {
      state.failures = 0;
      state.autoStopped = false;
      setLiveError([]);
      if (state.terminalReached) {
        clearTimer();
        setStatus("任务已终态；自动刷新已停止，可手动刷新", "muted");
        return;
      }
      if (state.paused) {
        clearTimer();
        setStatus("自动刷新已暂停；当前数据保留上次采样时间", "muted");
        return;
      }
      if (document.hidden) {
        clearTimer();
        setStatus("页面隐藏；自动刷新暂停", "muted");
        return;
      }
      scheduleNext();
      return;
    }

    state.failures += 1;
    setLiveError(errors);
    const fatal = errors.find(isFatal);
    if (fatal) {
      state.autoStopped = true;
      clearTimer();
      if (fatal.code === "SCHEDULER_UNSUPPORTED") {
        setStatus("当前 owner 不支持 Scheduler；自动刷新已停止，可手动重试", "error");
      } else {
        setStatus(`${fatal.code}：自动刷新已停止；请修正参数或手动刷新`, "error");
      }
      return;
    }

    if (state.terminalReached) {
      clearTimer();
      setStatus("任务已终态；自动刷新已停止，可手动刷新", "muted");
      return;
    }
    if (state.paused) {
      setStatus("自动刷新已暂停；当前数据保留上次采样时间", "muted");
      return;
    }
    if (document.hidden) {
      setStatus("页面隐藏；自动刷新暂停", "muted");
      return;
    }

    const delay = BACKOFF_MS[Math.min(state.failures - 1, BACKOFF_MS.length - 1)];
    state.timer = window.setTimeout(() => {
      state.timer = null;
      void runRound(false);
    }, delay);
    setStatus(`自动刷新：${delay / 1000} 秒后重试`, "error");
  }

  function updateCard(key, value) {
    const card = root.querySelector(`[data-scheduler-card="${key}"]`);
    const output = card?.querySelector("[data-scheduler-value]");
    if (output) output.textContent = Number.isFinite(Number(value)) ? String(value) : "0";
  }

  function appendText(parent, tag, value, className = "") {
    const node = document.createElement(tag);
    if (className) node.className = className;
    node.textContent = text(value);
    parent.append(node);
    return node;
  }

  function renderActiveTasks(activeTasks) {
    const mount = root.querySelector("[data-owner-active-tasks]");
    if (!mount) return;
    if (mount.dataset.snapshot === JSON.stringify(activeTasks)) return;
    const active = document.activeElement;
    const focusedHref = mount.contains(active) ? active.getAttribute("href") : null;
    mount.dataset.snapshot = JSON.stringify(activeTasks);
    mount.replaceChildren();
    const entries = Object.entries(activeTasks || {});
    if (!entries.length) {
      appendText(mount, "p", "当前 owner 内存快照没有 active task。", "muted");
      return;
    }
    for (const [runId, kind] of entries) {
      if (["feature", "event", "composite", "phenomenon"].includes(kind)) {
        const link = document.createElement("a");
        link.href = detailPageUrl(runId);
        appendText(link, "code", runId);
        appendText(link, "small", KIND_LABELS[kind] || kind);
        mount.append(link);
      } else {
        const row = document.createElement("div");
        appendText(row, "code", runId);
        appendText(row, "small", `${KIND_LABELS[kind] || kind} · 不在本 Scheduler 范围`);
        mount.append(row);
      }
    }
    if (focusedHref) {
      const replacement = [...mount.querySelectorAll("a[href]")]
        .find((node) => node.getAttribute("href") === focusedHref);
      replacement?.focus({ preventScroll: true });
    }
  }

  function updateSummary(summary) {
    const taskCounts = summary.task_counts || {};
    const dispatchCounts = summary.dispatch_counts || {};
    updateCard("total", taskCounts.total);
    updateCard("running", dispatchCounts.running);
    updateCard("queued", dispatchCounts.queued);
    updateCard("not_queued", taskCounts.not_queued);
    updateCard("done", dispatchCounts.done);
    updateCard("failed", dispatchCounts.failed);

    const owner = summary.owner || {};
    const connected = root.querySelector("[data-owner-connected]");
    if (connected) {
      connected.textContent = owner.connected ? "CONNECTED" : "OFFLINE";
      connected.className = `status-badge ${owner.connected ? "ok" : "bad"}`;
    }
    setText("[data-owner-workers]", owner.execution_workers);
    setText("[data-owner-active]", owner.active_count, "0");
    const capacity = `${text(owner.capacity_used, "0")} / ${text(owner.dispatch_capacity)}`;
    setText("[data-owner-capacity]", capacity);
    setText("[data-owner-sampled]", formatDate(owner.owner_sampled_at));
    const recovery = owner.recovery || {};
    setText("[data-owner-recovery-phase]", recovery.phase);
    setText("[data-owner-candidate-runs]", recovery.candidate_runs);
    setText("[data-owner-runs-recovered]", recovery.runs_recovered);
    setText("[data-owner-files-scanned]", recovery.files_scanned);
    setText("[data-owner-recovery-updated]", formatDate(recovery.updated_at));
    const recoveryError = root.querySelector("[data-owner-recovery-error]");
    show(recoveryError, Boolean(recovery.error));
    if (recovery.error) {
      setText("[data-owner-recovery-error-code]", recovery.error.code, "RECOVERY_ERROR");
      setText("[data-owner-recovery-error-message]", recovery.error.message, "恢复状态异常");
    }
    renderActiveTasks(owner.active_tasks || {});

    const unknownNote = root.querySelector("[data-scheduler-unknown-note]");
    const orphanNote = root.querySelector("[data-scheduler-orphan-note]");
    if (unknownNote) {
      unknownNote.textContent = `Dispatch UNKNOWN ${dispatchCounts.unknown || 0} 项。`;
      unknownNote.hidden = !dispatchCounts.unknown;
    }
    if (orphanNote) {
      orphanNote.textContent = `其中孤立队列记录 ${taskCounts.orphaned || 0} 项。`;
      orphanNote.hidden = !taskCounts.orphaned;
    }
    setStale(summaryRegion, summaryStale, false);
    setLastSuccess(summary.queried_at);
  }

  function runTone(value) {
    const status = String(value || "").toUpperCase();
    if (["COMPLETE", "SUCCEEDED", "READY", "ACTIVE"].includes(status)) return "ok";
    if (["FAILED", "BLOCKED", "INVALID"].includes(status)) return "bad";
    if (["RUNNING", "IN_PROGRESS", "PARTIAL", "PENDING"].includes(status)) return "warn";
    return "muted";
  }

  function dispatchTone(value) {
    const status = String(value || "").toUpperCase();
    if (status === "DONE") return "neutral";
    if (status === "FAILED" || status === "UNKNOWN") return "bad";
    if (status === "QUEUED" || status === "RUNNING") return "warn";
    if (status === "NOT_QUEUED") return "muted";
    return "neutral";
  }

  function badge(parent, value, tone) {
    const node = document.createElement("span");
    node.className = `status-badge ${tone}`;
    node.textContent = text(value, "未知");
    parent.append(node);
    return node;
  }

  function renderEmpty(mount) {
    const section = document.createElement("section");
    section.className = "empty-state";
    appendText(section, "span", "∅", "empty-icon");
    appendText(section, "h2", "当前筛选没有任务");
    appendText(
      section,
      "p",
      "这是 owner 成功查询后的空结果；孤立的未入队任务不会因该视图而被隐藏。",
    );
    mount.append(section);
  }

  function renderTable(items) {
    const queued = state.view === "queued";
    const wrap = document.createElement("div");
    wrap.className = "table-wrap";
    const table = document.createElement("table");
    table.className = "scheduler-table";
    const head = document.createElement("thead");
    const headRow = document.createElement("tr");
    const headings = [
      ...(queued ? ["队列位置"] : []),
      "Run ID",
      "类型",
      "Run 状态",
      "Dispatch",
      "当前阶段",
      "创建",
      "最近入队",
      "Dispatch 更新",
      "Attempt",
      "明细",
    ];
    for (const heading of headings) appendText(headRow, "th", heading);
    head.append(headRow);
    table.append(head);

    const body = document.createElement("tbody");
    for (const item of items) {
      const row = document.createElement("tr");
      row.dataset.runId = item.run_id;
      if (queued) {
        const cell = document.createElement("td");
        appendText(cell, "strong", item.queue_position === null || item.queue_position === undefined
          ? "未知"
          : `#${item.queue_position}`);
        row.append(cell);
      }

      const identity = document.createElement("td");
      identity.className = "run-identity";
      const link = document.createElement("a");
      link.href = detailPageUrl(item.run_id);
      link.dataset.focusKey = `run-${item.run_id}`;
      appendText(link, "code", item.run_id);
      identity.append(link);
      if ((item.integrity_warnings || []).length) {
        const flags = document.createElement("div");
        flags.className = "flag-list";
        for (const warning of item.integrity_warnings) {
          appendText(flags, "span", warning, "flag");
        }
        identity.append(flags);
      }
      row.append(identity);

      const kind = document.createElement("td");
      appendText(kind, "span", KIND_LABELS[item.task_kind] || text(item.task_kind));
      if (item.raw_task_kind && item.raw_task_kind !== item.task_kind) {
        appendText(kind, "small", `raw ${item.raw_task_kind}`);
      }
      row.append(kind);

      const runStatus = document.createElement("td");
      badge(runStatus, item.run_status, runTone(item.run_status));
      row.append(runStatus);

      const dispatchStatus = document.createElement("td");
      badge(dispatchStatus, item.dispatch_status, dispatchTone(item.dispatch_status));
      if (item.raw_dispatch_status && item.raw_dispatch_status !== item.dispatch_status) {
        appendText(dispatchStatus, "small", `raw ${item.raw_dispatch_status}`);
      }
      row.append(dispatchStatus);

      const stage = document.createElement("td");
      if (item.stage_summary) {
        appendText(stage, "strong", item.stage_summary.name || "未命名阶段");
        badge(stage, item.stage_summary.status, runTone(item.stage_summary.status));
        appendText(
          stage,
          "small",
          `stage attempt ${text(item.stage_summary.attempt, "0")} · ${text(item.stage_summary.stage_run_id)}`,
        );
      } else {
        appendText(stage, "span", "未提供", "null-value");
      }
      row.append(stage);

      for (const [value, fallback] of [
        [item.created_at, "未知"],
        [item.dispatch_requested_at, "未记录"],
        [item.dispatch_updated_at, "未记录"],
      ]) {
        const cell = document.createElement("td");
        cell.textContent = formatDate(value, fallback);
        row.append(cell);
      }
      const attempt = document.createElement("td");
      attempt.textContent = item.dispatch_attempt === null || item.dispatch_attempt === undefined
        ? "—"
        : String(item.dispatch_attempt);
      row.append(attempt);

      const action = document.createElement("td");
      const actionLink = document.createElement("a");
      actionLink.className = "button secondary compact-button";
      actionLink.href = detailPageUrl(item.run_id);
      actionLink.dataset.focusKey = `detail-${item.run_id}`;
      actionLink.textContent = "查看";
      action.append(actionLink);
      row.append(action);
      body.append(row);
    }
    table.append(body);
    wrap.append(table);
    return wrap;
  }

  function renderPagination(pageData) {
    const navigation = document.createElement("div");
    navigation.className = "pagination";
    appendText(navigation, "span", `本页 ${(pageData.items || []).length} 项`, "muted");
    const cursor = currentQuery().get("cursor");
    if (cursor) {
      const first = document.createElement("a");
      first.className = "button secondary";
      first.href = urlWithCursor(null);
      first.dataset.focusKey = "pagination-first";
      first.textContent = "第一页";
      navigation.append(first);
    }
    if (pageData.next_cursor) {
      const next = document.createElement("a");
      next.className = "button secondary";
      next.href = urlWithCursor(pageData.next_cursor);
      next.dataset.focusKey = "pagination-next";
      next.textContent = "下一页 →";
      navigation.append(next);
    } else {
      appendText(navigation, "span", "已到末尾", "muted");
    }
    return navigation;
  }

  function updateList(pageData) {
    setText("[data-scheduler-matched-count]", pageData.matched_count, "0");
    setText("[data-scheduler-page-count]", (pageData.items || []).length, "0");
    setText("[data-scheduler-table-queried]", formatDate(pageData.queried_at));
    setStale(taskRegion, tableStale, false);
    if (!tableMount) return;

    const active = document.activeElement;
    const focusedKey = tableMount.contains(active) ? active.dataset.focusKey : null;
    tableMount.replaceChildren();
    const items = Array.isArray(pageData.items) ? pageData.items : [];
    if (items.length) tableMount.append(renderTable(items));
    else renderEmpty(tableMount);
    tableMount.append(renderPagination(pageData));

    if (focusedKey) {
      const replacement = [...tableMount.querySelectorAll("[data-focus-key]")]
        .find((node) => node.dataset.focusKey === focusedKey);
      replacement?.focus({ preventScroll: true });
    }
    setLastSuccess(pageData.queried_at);
  }

  async function refreshOverview(generation, controller) {
    const summaryRequest = fetchApi("/api/scheduler/summary", controller);
    const listRequest = fetchApi(listApiUrl(), controller);
    const [summaryResult, listResult] = await Promise.allSettled([
      summaryRequest,
      listRequest,
    ]);
    if (generation !== state.generation) return;

    const errors = [];
    const anySuccess = summaryResult.status === "fulfilled"
      || listResult.status === "fulfilled";
    if (anySuccess) {
      setOwnerConnection();
    } else if (errors.length === 0) {
      const firstError = summaryResult.status === "rejected"
        ? summaryResult.reason
        : listResult.reason;
      if (!isAbort(firstError)) setOwnerConnection(firstError);
    }
    if (summaryResult.status === "fulfilled") {
      updateSummary(summaryResult.value.data || {});
    } else if (!isAbort(summaryResult.reason)) {
      setStale(summaryRegion, summaryStale, true);
      errors.push(summaryResult.reason);
    }
    if (listResult.status === "fulfilled") {
      updateList(listResult.value.data || {});
    } else if (!isAbort(listResult.reason)) {
      setStale(taskRegion, tableStale, true);
      errors.push(listResult.reason);
    }

    if (summaryResult.status === "fulfilled" || listResult.status === "fulfilled") {
      const successful = [summaryResult, listResult]
        .filter((result) => result.status === "fulfilled")
        .map((result) => result.value);
      setLastSuccess(
        successful[successful.length - 1]?.meta?.queried_at
        || successful[successful.length - 1]?.data?.queried_at,
      );
    }
    return errors;
  }

  function progressPercent(progress) {
    if (!progress || progress.percent === null || progress.percent === undefined) return null;
    const numeric = Number(progress.percent);
    return Number.isFinite(numeric) ? `${(numeric * 100).toFixed(1)}%` : null;
  }

  function progressCount(progress) {
    if (!progress) return "未知";
    const completed = progress.completed;
    const total = progress.total;
    const unit = progress.unit ? ` ${progress.unit}` : "";
    if (completed === null || completed === undefined) {
      return total === null || total === undefined ? "未知" : `完成数未知 / ${total}${unit}`;
    }
    if (total === null || total === undefined) return `${completed} / 总量未知${unit}`;
    return `${completed} / ${total}${unit}`;
  }

  function detailIsTerminal(summary) {
    const runStatus = String(summary?.run_status || "").toUpperCase();
    const dispatchStatus = String(summary?.dispatch_status || "").toUpperCase();
    return TERMINAL_RUN_STATUSES.has(runStatus)
      && TERMINAL_DISPATCH_STATUSES.has(dispatchStatus);
  }

  function updateDetail(detail) {
    const summary = detail.summary || {};
    const execution = detail.execution || {};
    const progress = detail.progress || {};
    const stage = execution.current_stage;
    if (detailRunBadge) {
      detailRunBadge.textContent = summary.run_status || "未知";
      detailRunBadge.className = `status-badge ${runTone(summary.run_status)}`;
    }
    if (detailDispatchBadge) {
      detailDispatchBadge.textContent = summary.dispatch_status || "UNKNOWN";
      detailDispatchBadge.className = `status-badge ${dispatchTone(summary.dispatch_status)}`;
    }
    setText("[data-detail-run-status]", summary.run_status);
    setText("[data-detail-dispatch-status]", summary.dispatch_status);
    setText("[data-detail-dispatch-attempt]", summary.dispatch_attempt, "无");
    setText(
      "[data-detail-owner-active]",
      execution.active_in_owner === true
        ? "是"
        : execution.active_in_owner === false
          ? "否"
          : "未知",
    );
    setText("[data-detail-current-stage]", stage?.name, "未提供");
    const percent = progressPercent(progress);
    setText(
      "[data-detail-progress-count]",
      `${progressCount(progress)}${percent ? ` · ${percent}` : ""}`,
    );
    setText("[data-detail-progress-sample]", formatDate(progress.sampled_at));
    setText("[data-scheduler-detail-queried]", formatDate(detail.queried_at));
    setStale(detailHeader, detailStale, false);
    setLastSuccess(detail.queried_at);
    state.terminalReached = detailIsTerminal(summary);
  }

  async function refreshDetail(generation, controller) {
    const runId = root.dataset.schedulerRunId;
    if (!runId) return [];
    try {
      const payload = await fetchApi(
        `/api/scheduler/tasks/${encodeURIComponent(runId)}`,
        controller,
      );
      if (generation !== state.generation) return [];
      updateDetail(payload.data || {});
      setOwnerConnection();
      return [];
    } catch (error) {
      if (isAbort(error) || generation !== state.generation) return [];
      setOwnerConnection(error);
      setStale(detailHeader, detailStale, true);
      return [error];
    }
  }

  function runRound(manual = false) {
    if (state.roundPromise) {
      if (manual) {
        state.pendingManual = true;
        abortActive();
      } else {
        state.pendingAuto = true;
      }
      return;
    }
    if (!manual && !canAutoRefresh()) return;
    if (document.hidden && !manual) return;

    if (manual) {
      state.autoStopped = false;
      state.terminalReached = false;
    }
    state.roundPromise = executeRound(manual);
  }

  async function executeRound(manual) {
    const generation = ++state.generation;
    clearTimer();
    state.inFlight = true;
    setStatus("正在刷新…", "pending");
    const controller = new AbortController();
    state.controllers.add(controller);
    let errors = [];
    try {
      errors = page === "detail"
        ? await refreshDetail(generation, controller)
        : await refreshOverview(generation, controller);
    } finally {
      state.controllers.delete(controller);
      state.inFlight = false;
      state.roundPromise = null;
      if (state.pendingManual) {
        state.pendingManual = false;
        state.pendingAuto = false;
        runRound(true);
      } else if (state.pendingAuto) {
        state.pendingAuto = false;
        runRound(false);
      } else if (generation === state.generation) {
        finishRound(errors);
      }
    }
  }

  refreshControl?.addEventListener("click", (event) => {
    event.preventDefault();
    void runRound(true);
  });

  pauseControl?.addEventListener("click", () => {
    state.paused = !state.paused;
    pauseControl.setAttribute("aria-pressed", String(state.paused));
    pauseControl.textContent = state.paused ? "继续自动刷新" : "暂停自动刷新";
    if (state.paused) {
      state.pendingManual = false;
      state.pendingAuto = false;
      abortActive();
      setStatus("自动刷新已暂停；当前数据保留上次采样时间", "muted");
    } else {
      state.autoStopped = false;
      void runRound(true);
    }
  });

  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      state.pendingManual = false;
      state.pendingAuto = false;
      abortActive();
      setStatus("页面隐藏；自动刷新暂停", "muted");
      return;
    }
    if (state.paused) {
      setStatus("自动刷新已暂停；当前数据保留上次采样时间", "muted");
      return;
    }
    if (state.terminalReached) {
      setStatus("任务已终态；自动刷新已停止，可手动刷新", "muted");
      return;
    }
    if (state.autoStopped) {
      setStatus("自动刷新已停止；请手动刷新", "error");
      return;
    }
    if (canAutoRefresh()) void runRound(false);
  });

  window.addEventListener("pagehide", () => {
    state.pendingManual = false;
    state.pendingAuto = false;
    abortActive();
  });

  state.terminalReached = page === "detail"
    && detailIsTerminal({
      run_status: root.dataset.initialRunStatus,
      dispatch_status: root.dataset.initialDispatchStatus,
    });
  if (state.terminalReached) {
    setStatus("任务已终态；自动刷新已停止，可手动刷新", "muted");
  } else {
    scheduleNext();
  }
})();
