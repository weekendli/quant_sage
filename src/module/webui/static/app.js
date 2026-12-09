(() => {
  "use strict";

  const body = document.body;
  const loading = document.querySelector(".loading-bar");
  const toggle = document.querySelector(".nav-toggle");
  const mobileNav = document.querySelector("#mobile-nav");

  if (toggle && mobileNav) {
    toggle.addEventListener("click", () => {
      const open = toggle.getAttribute("aria-expanded") === "true";
      toggle.setAttribute("aria-expanded", String(!open));
      mobileNav.classList.toggle("open", !open);
    });
  }

  document.querySelectorAll("[data-loading-form]").forEach((form) => {
    form.addEventListener("submit", () => {
      loading?.classList.add("active");
      form.querySelectorAll("button").forEach((button) => {
        button.disabled = true;
        button.dataset.originalLabel ||= button.textContent;
        button.textContent = "加载中…";
      });
    });
  });

  document.querySelectorAll("[data-formula-toggle]").forEach((button) => {
    const target = document.getElementById(button.getAttribute("aria-controls"));
    if (!target) return;
    button.addEventListener("click", () => {
      const open = button.getAttribute("aria-expanded") !== "true";
      button.setAttribute("aria-expanded", String(open));
      button.classList.toggle("open", open);
      button.textContent = open
        ? button.dataset.formulaCloseLabel
        : button.dataset.formulaLabel;
      target.hidden = !open;
    });
  });

  const probeButton = document.querySelector("[data-probe-environment]");
  probeButton?.addEventListener("click", async () => {
    const output = document.querySelector("#probe-result");
    probeButton.disabled = true;
    probeButton.textContent = "检查中…";
    loading?.classList.add("active");
    try {
      const response = await fetch("/api/v1/environment/check", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: "{}",
      });
      const payload = await response.json();
      if (!response.ok) {
        throw new Error(payload.error?.message || `HTTP ${response.status}`);
      }
      const items = payload.data?.items || [];
      const list = document.querySelector("[data-environment-list]");
      if (list) {
        list.replaceChildren(...items.map((item) => {
          const row = document.createElement("div");
          row.className = "backend-row";
          const label = document.createElement("div");
          const name = document.createElement("strong");
          const kind = document.createElement("small");
          name.textContent = item.backend_id;
          kind.textContent = item.kind;
          label.append(name, kind);
          const badge = document.createElement("span");
          badge.className = `status-badge ${statusTone(item.status)}`;
          badge.textContent = item.status || "unknown";
          const version = document.createElement("span");
          version.className = "muted";
          version.textContent = item.version || item.reason || "版本未知";
          row.append(label, badge, version);
          return row;
        }));
      }
      if (output) {
        output.hidden = false;
        output.textContent = JSON.stringify(payload.data, null, 2);
      }
      toast("后端检查完成；这是状态证据，不执行统计计算。");
    } catch (error) {
      toast(`检查失败：${error.message}`, true);
    } finally {
      loading?.classList.remove("active");
      probeButton.disabled = false;
      probeButton.textContent = "检查后端";
    }
  });

  function statusTone(status) {
    const value = String(status || "unknown").toLowerCase();
    if (["available", "ready", "active", "complete", "succeeded"].includes(value)) return "ok";
    if (["failed", "blocked", "unavailable", "invalid", "mismatch"].includes(value)) return "bad";
    if (["unknown", "pending", "unverified", "draft", "running"].includes(value)) return "warn";
    return "neutral";
  }

  function toast(message, isError = false) {
    const region = document.querySelector("#toast-region");
    if (!region) return;
    const item = document.createElement("div");
    item.className = `toast ${isError ? "error" : ""}`;
    item.textContent = message;
    region.append(item);
    window.setTimeout(() => item.remove(), 5000);
  }

  document.querySelectorAll("details").forEach((details) => {
    details.addEventListener("toggle", () => {
      if (details.open) body.classList.add("details-open");
    });
  });
})();
