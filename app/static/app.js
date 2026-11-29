/* 公共工具 + 维护页交互 */
(function () {
  "use strict";

  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

  function fmtBytes(n) {
    if (n === null || n === undefined) return "—";
    if (n < 1024) return n + " B";
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KiB";
    return (n / 1024 / 1024).toFixed(2) + " MiB";
  }

  function toast(message, kind = "info", ms = 3600) {
    const stack = $("#toast-stack");
    if (!stack) return;
    const el = document.createElement("div");
    el.className = "toast " + kind;
    el.textContent = message;
    stack.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity .2s";
      setTimeout(() => el.remove(), 220);
    }, ms);
  }

  async function api(url, options = {}) {
    const opts = Object.assign({ headers: {} }, options);
    if (opts.body && typeof opts.body !== "string") {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(opts.body);
    }
    const res = await fetch(url, opts);
    let data = null;
    try {
      data = await res.json();
    } catch (_) {
      data = { ok: false, error: "服务返回非 JSON 响应 (HTTP " + res.status + ")" };
    }
    if (!res.ok) {
      const err = new Error((data && data.error) || "HTTP " + res.status);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  function fmtCheckpoint(cp) {
    if (!cp) return null;
    const lines = [];
    lines.push(
      '<div class="kv">' +
        "<span>SQLite 返回</span><span>busy=" + cp.busy + ", log=" + cp.log +
        ", checkpointed=" + cp.checkpointed + "</span>" +
        "<span>触发方式</span><span>" + escapeHtml(cp.trigger || "—") + "</span>" +
        "<span>journal_mode</span><span>" + escapeHtml(cp.journal_mode || "—") + "</span>" +
        "<span>WAL 尝试前</span><span>" + fmtBytes(cp.before_bytes) + "</span>" +
        "<span>WAL 尝试后</span><span>" + fmtBytes(cp.after_bytes) + "</span>" +
        "<span>耗时</span><span>" + (cp.duration_ms == null ? "—" : cp.duration_ms + " ms") + "</span>" +
        "</div>"
    );
    if (cp.error) lines.push("错误：" + escapeHtml(cp.error));
    return lines.join("");
  }

  function renderCheckpointBox(el, cp, extraNote) {
    if (!el) return;
    el.classList.remove("empty", "blocked", "success", "failure");
    if (!cp) {
      el.classList.add("empty");
      el.innerHTML = "尚未尝试";
      return;
    }
    if (cp.blocked) {
      el.classList.add("blocked");
      el.innerHTML =
        "<strong>截断受阻</strong>：SQLite 返回 busy=" + cp.busy + "，WAL 仍为 " +
        fmtBytes(cp.after_bytes) + "。" +
        (extraNote ? "<br>" + escapeHtml(extraNote) : "") +
        (cp.error ? "<br>错误：" + escapeHtml(cp.error) : "") +
        fmtCheckpoint(cp);
    } else {
      el.classList.add("success");
      el.innerHTML =
        "<strong>截断成功</strong>：WAL 由 " + fmtBytes(cp.before_bytes) + " 变为 " +
        fmtBytes(cp.after_bytes) + "。" + fmtCheckpoint(cp);
    }
  }

  function escapeHtml(value) {
    return String(value == null ? "" : value)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  window.WB = { $, $$, api, toast, fmtBytes, fmtCheckpoint, renderCheckpointBox, escapeHtml };

  // --------------------------------------------------------------- 维护页
  if (!document.getElementById("state-panel")) return;

  function setMetric(id, text, cls) {
    const el = document.getElementById(id);
    if (!el) return;
    el.textContent = text;
    el.className = "metric-value" + (cls ? " " + cls : "");
  }

  function renderState(state) {
    if (!state) return;
    setMetric("m-journal", state.journal_mode);
    setMetric("m-wal", fmtBytes(state.wal_bytes), state.wal_bytes > 0 ? "warn" : "ok");
    setMetric("m-db", fmtBytes(state.db_bytes));
    setMetric("m-scans", state.scan_count);
    const pinned = state.pinned_reports || [];
    setMetric("m-pinned", pinned.length + " 份", pinned.length ? "danger" : "ok");
    const used = state.reader_connections_used || 0;
    const max = state.reader_connections_max || 0;
    setMetric("m-readers", used + " / " + max + " 条", used >= max ? "danger" : used ? "warn" : "ok");
    renderCheckpointBox($("#checkpoint-result"), state.last_checkpoint, null);
    renderReports(state.reports || []);
  }

  function renderReports(reports) {
    const wrap = $("#reports-list");
    const counter = $("#report-count");
    if (counter) counter.textContent = reports.length;
    if (!wrap) return;
    if (!reports.length) {
      wrap.innerHTML = '<p class="muted">当前没有打开的报表。打开报表后会有一条长读事务占用 WAL。</p>';
      return;
    }
    wrap.innerHTML = reports
      .map((r) => {
        const cls = r.wal_pinned ? "pinned" : r.status === "released" ? "released" : "closed";
        const pill =
          r.wal_pinned
            ? '<span class="pill pill-pinned">占用 WAL</span>'
            : r.status === "released"
            ? '<span class="pill pill-released">已解除</span>'
            : '<span class="pill pill-closed">已关闭</span>';
        const sharePill =
          r.wal_pinned && r.connection_shared
            ? '<span class="pill pill-shared">共享连接 #' + r.slot_id + " · v" + r.data_version + " · " + r.slot_reports + " 份</span>"
            : r.wal_pinned
            ? '<span class="pill pill-shared">独占连接 #' + r.slot_id + " · v" + r.data_version + "</span>"
            : '<span class="pill pill-closed">快照 v' + r.data_version + "</span>";
        const actions = [];
        if (r.wal_pinned) {
          actions.push(
            '<button class="btn btn-ghost" data-act="release" data-token="' + r.token + '">解除占用</button>'
          );
        }
        actions.push(
          '<a class="btn btn-ghost" href="/reports/' + encodeURIComponent(r.token) + '">打开</a>'
        );
        if (r.status !== "closed") {
          actions.push(
            '<button class="btn btn-ghost" data-act="close" data-token="' + r.token + '">关闭报表</button>'
          );
        }
        return (
          '<div class="report-card ' + cls + '">' +
          '<div><div class="title">' + pill + sharePill +
          ' <span class="mono">' + escapeHtml(r.token) + "</span>" +
          ' <span class="muted">' + escapeHtml(r.order_label) + " · 每页 " + r.page_size + " 行</span></div>" +
          '<div class="meta">快照 ' + escapeHtml(r.created_at) + " · 第 " + r.page + "/" + r.page_count +
          " 页 · 共 " + r.total + " 行 · 空闲 " + r.idle_seconds + "s</div></div>" +
          '<div class="actions">' + actions.join("") + "</div>" +
          "</div>"
        );
      })
      .join("");
  }

  async function refreshState(silent = true) {
    try {
      const data = await api("/api/state");
      renderState(data);
      return data;
    } catch (err) {
      if (!silent) toast("刷新状态失败：" + err.message, "err");
      return null;
    }
  }

  $("#btn-refresh-state")?.addEventListener("click", async () => {
    await refreshState(false);
    toast("状态已刷新", "ok");
  });

  $("#btn-checkpoint")?.addEventListener("click", async () => {
    const btn = $("#btn-checkpoint");
    btn.disabled = true;
    try {
      const data = await api("/api/checkpoint", { method: "POST" });
      renderCheckpointBox(
        $("#checkpoint-result"),
        data.checkpoint,
        data.pinned_reports && data.pinned_reports.length
          ? "有 " + data.pinned_reports.length + " 份报表仍占用 WAL，可到报表页或上方列表解除。"
          : null
      );
      await refreshState();
      toast(
        data.checkpoint.blocked ? "截断受阻：WAL 仍被读事务占用" : "截断成功",
        data.checkpoint.blocked ? "err" : "ok"
      );
    } catch (err) {
      toast("截断请求失败：" + err.message, "err");
    } finally {
      btn.disabled = false;
    }
  });

  $("#reports-list")?.addEventListener("click", async (event) => {
    const btn = event.target.closest("button[data-act]");
    if (!btn) return;
    const token = btn.dataset.token;
    btn.disabled = true;
    try {
      const data = await api("/api/reports/" + encodeURIComponent(token) + "/" + btn.dataset.act, {
        method: "POST",
        body: {},
      });
      if (data.checkpoint) {
        renderCheckpointBox(
          $("#checkpoint-result"),
          data.checkpoint,
          data.checkpoint.blocked ? "仍被其他报表占用。" : null
        );
      }
      toast(btn.dataset.act === "release" ? "已解除该报表的 WAL 占用" : "报表已关闭", "ok");
      await refreshState();
    } catch (err) {
      toast("操作失败：" + err.message, "err");
      btn.disabled = false;
    }
  });

  $("#report-form")?.addEventListener("submit", async (event) => {
    event.preventDefault();
    const order = $("#report-order").value;
    const pageSize = Number($("#report-page-size").value || 5);
    try {
      const data = await api("/api/reports", { method: "POST", body: { order, page_size: pageSize } });
      toast("报表已打开，读事务开始占用 WAL", "ok");
      // Full navigation; tests may stub this out.
      window.location.assign(data.url);
    } catch (err) {
      toast("打开报表失败：" + err.message, "err");
    }
  });

  // 补录
  const addForm = $("#add-form");
  if (addForm) {
    const timeInput = addForm.querySelector('[name="scanned_at"]');
    const now = new Date();
    const pad = (n) => String(n).padStart(2, "0");
    timeInput.value =
      now.getFullYear() + "-" + pad(now.getMonth() + 1) + "-" + pad(now.getDate()) + " " +
      pad(now.getHours()) + ":" + pad(now.getMinutes()) + ":" + pad(now.getSeconds());

    addForm.addEventListener("submit", async (event) => {
      event.preventDefault();
      const feedback = $("#add-feedback");
      feedback.className = "form-feedback";
      feedback.textContent = "";
      const payload = Object.fromEntries(new FormData(addForm).entries());
      try {
        const data = await api("/api/scans", { method: "POST", body: payload });
        feedback.classList.add("ok");
        feedback.textContent =
          "已补录 #" + data.scan.id + "（WAL 当前 " + fmtBytes(data.wal_bytes) + "）。已打开报表的快照不受影响，需重新打开报表才能看到。";
        toast("补录已提交", "ok");
        await refreshState();
        setTimeout(() => window.location.reload(), 900);
      } catch (err) {
        feedback.classList.add("err");
        feedback.textContent = "补录失败：" + err.message;
        toast("补录失败：" + err.message, "err");
      }
    });
  }

  // 更正
  const correctForm = $("#correct-form");
  $$("#recent-table tr.pick-row").forEach((row) => {
    row.addEventListener("click", () => {
      const scan = JSON.parse(row.dataset.scan);
      correctForm.hidden = false;
      correctForm.querySelector('[name="scan_id"]').value = scan.id;
      correctForm.querySelector('[name="waybill_no"]').value = scan.waybill_no;
      correctForm.querySelector('[name="scan_type"]').value = scan.scan_type;
      correctForm.querySelector('[name="location"]').value = scan.location;
      correctForm.querySelector('[name="scanned_at"]').value = scan.scanned_at;
      correctForm.querySelector('[name="note"]').value = scan.note;
      $("#correct-id").textContent = scan.id;
      $("#correct-feedback").textContent = "";
      correctForm.scrollIntoView({ behavior: "smooth", block: "center" });
    });
  });

  $("#btn-cancel-correct")?.addEventListener("click", () => {
    correctForm.hidden = true;
    $("#correct-feedback").textContent = "";
  });

  if (correctForm) {
    correctForm.addEventListener("submit", async (event) => {
      event.preventDefault();
      const feedback = $("#correct-feedback");
      feedback.className = "form-feedback";
      feedback.textContent = "";
      const scanId = correctForm.querySelector('[name="scan_id"]').value;
      const payload = Object.fromEntries(new FormData(correctForm).entries());
      delete payload.scan_id;
      try {
        const data = await api("/api/scans/" + encodeURIComponent(scanId), {
          method: "POST",
          body: payload,
        });
        feedback.classList.add("ok");
        feedback.textContent = data.changed
          ? "已更正 #" + data.scan.id + " 至 v" + data.scan.revision + "（WAL 当前 " + fmtBytes(data.wal_bytes) + "）。已打开报表的快照不受影响。"
          : "内容没有变化，未生成新版本。";
        toast(data.changed ? "更正已提交" : "内容未变化", data.changed ? "ok" : "info");
        await refreshState();
        if (data.changed) setTimeout(() => window.location.reload(), 900);
      } catch (err) {
        feedback.classList.add("err");
        feedback.textContent = "更正失败：" + err.message;
        toast("更正失败：" + err.message, "err");
      }
    });
  }

  function tickClock() {
    const el = $("#clock");
    if (el) el.textContent = new Date().toLocaleString("zh-CN", { hour12: false });
  }
  tickClock();
  setInterval(tickClock, 1000);
  refreshState();
  setInterval(() => refreshState(), 4000);
})();
