/* 报表页：翻页、解除占用（成功 / 模拟失败）、关闭 */
(function () {
  "use strict";

  const boot = window.REPORT_BOOT;
  if (!boot) return;
  const { api, toast, fmtBytes, renderCheckpointBox, escapeHtml } = window.WB;
  const $ = (sel) => document.querySelector(sel);

  const state = {
    token: boot.token,
    summary: boot.summary,
    page: boot.page,
    busy: false,
  };

  function renderRows() {
    const tbody = $("#report-rows");
    const rows = state.page.rows || [];
    tbody.innerHTML = rows
      .map((row) => {
        const rev = row.revision > 1 ? '<span class="rev">v' + row.revision + "</span>" : "v1";
        return (
          "<tr>" +
          "<td>" + row.id + "</td>" +
          '<td class="mono">' + escapeHtml(row.waybill_no) + "</td>" +
          '<td><span class="tag tag-' + escapeHtml(row.scan_type) + '">' + escapeHtml(row.scan_type) + "</span></td>" +
          "<td>" + escapeHtml(row.location) + "</td>" +
          '<td class="mono">' + escapeHtml(row.scanned_at) + "</td>" +
          "<td>" + escapeHtml(row.note) + "</td>" +
          "<td>" + rev + "</td>" +
          "</tr>"
        );
      })
      .join("");
    if (!rows.length) {
      tbody.innerHTML = '<tr><td colspan="7" class="muted">这一页没有记录</td></tr>';
    }
  }

  function renderStatus() {
    const s = state.summary;
    const pinned = s.wal_pinned;
    const pinPill = $("#pin-pill");
    pinPill.className = "pill " + (pinned ? "pill-pinned" : "pill-released");
    pinPill.textContent = pinned
      ? "读事务占用中 · WAL 无法截断"
      : s.status === "released"
      ? "已解除占用 · 快照仍可翻页"
      : "报表已关闭";

    $("#snapshot-pill").textContent = "快照时间 " + s.created_at;

    const versionPill = $("#version-pill");
    if (versionPill) {
      const slotText = s.slot_id == null ? "已退出" : "#" + s.slot_id;
      versionPill.textContent =
        "数据版本 v" + s.data_version + " · 读连接 " + slotText +
        (s.wal_pinned && s.connection_shared ? "（与 " + s.slot_reports + " 份同版报表共享）" : "");
    }

    $("#page-pill").textContent =
      "第 " + state.page.page + " / " + state.page.page_count + " 页";

    const statusText = $("#status-text");
    if (s.release_in_flight) {
      statusText.textContent = "解除正在进行…";
    } else if (pinned) {
      statusText.textContent =
        "本报表的读事务仍在 WAL 上保持快照，PRAGMA wal_checkpoint(TRUNCATE) 会返回 busy=1。" +
        (s.connection_shared
          ? "该读事务与 " + s.slot_reports + " 份同版本（v" + s.data_version + "）报表共享；解除只让本报表退出，最后一份退出时连接才关闭。"
          : "该读事务当前仅由本报表使用。解除后翻页仍按打开时的快照与行序。");
    } else if (s.status === "released") {
      statusText.textContent =
        "占用已解除，WAL 可截断；当前报表继续使用打开时记录的快照，不重新查询数据库。";
    } else {
      statusText.textContent = "报表已关闭，快照已丢弃。";
    }

    $("#btn-release").disabled = !pinned || s.release_in_flight || state.busy;
    $("#btn-close-report").disabled = s.status === "closed" || state.busy;

    $("#pager-info").textContent =
      "共 " + state.page.total + " 行 · 本页 " + (state.page.rows || []).length + " 行" +
      (state.page.has_more ? " · 还有下一页" : " · 已到最后一页");
    $("#btn-prev").disabled = state.busy || !state.page.has_prev;
    $("#btn-next").disabled = state.busy || !state.page.has_more;
  }

  function renderEvents() {
    const s = state.summary;
    const list = $("#event-list");
    const events = (s.events || []).slice().reverse();
    list.innerHTML = events
      .map((ev) => {
        const cls = ev.kind === "release-ok" ? "event-ok" : ev.kind === "release-fail" ? "event-fail" : "";
        return (
          '<li class="' + cls + '"><time>' + escapeHtml(ev.at) + "</time>" + escapeHtml(ev.text) + "</li>"
        );
      })
      .join("");
  }

  function applyPayload(data) {
    if (data.report) state.summary = data.report;
    if (data.page) state.page = data.page;
    renderRows();
    renderStatus();
    renderEvents();
  }

  function showWal(data) {
    const el = $("#wal-pill");
    if (data && data.wal_bytes != null) {
      el.textContent = "WAL " + fmtBytes(data.wal_bytes);
      el.classList.toggle("pill-pinned", data.wal_bytes > 0);
    }
  }

  async function run(action, options) {
    state.busy = true;
    renderStatus();
    try {
      return await action();
    } finally {
      state.busy = false;
      renderStatus();
    }
  }

  $("#btn-next")?.addEventListener("click", () => {
    run(async () => {
      try {
        const data = await api("/api/reports/" + encodeURIComponent(state.token) + "/next", {
          method: "POST",
        });
        applyPayload(data);
        showWal(data);
        toast("已从快照读取第 " + data.page.page + " 页", "info");
      } catch (err) {
        toast("翻页失败：" + err.message, "err");
      }
    });
  });

  $("#btn-prev")?.addEventListener("click", () => {
    run(async () => {
      try {
        const data = await api("/api/reports/" + encodeURIComponent(state.token) + "/prev", {
          method: "POST",
        });
        applyPayload(data);
        showWal(data);
      } catch (err) {
        toast("翻页失败：" + err.message, "err");
      }
    });
  });

  $("#btn-release")?.addEventListener("click", () => {
    const simulate = $("#simulate-failure").checked;
    const delay = Number($("#release-delay").value || 0);
    const resultBox = $("#release-result");
    resultBox.classList.remove("empty", "blocked", "success", "failure");
    const delaySeconds = delay / 1000;
    resultBox.innerHTML =
      "<strong>解除进行中</strong>：正在等待" +
      (delaySeconds > 0 ? " " + delaySeconds.toFixed(1) + "s 延迟" : "") +
      "…（" + (simulate ? "已勾选模拟失败" : "正常解除") + "）";

    run(async () => {
      try {
        const data = await api("/api/reports/" + encodeURIComponent(state.token) + "/release", {
          method: "POST",
          body: { simulate_failure: simulate, delay_ms: delay },
        });
        const cp = data.checkpoint;
        if (data.ok && data.released === false) {
          resultBox.classList.add("failure");
          resultBox.innerHTML =
            "<strong>解除未完成</strong>：" + escapeHtml(data.reason || "报表已被关闭");
          toast("报表状态已变化，刷新页面查看", "err");
        } else if (data.ok) {
          resultBox.classList.add(cp && cp.blocked ? "blocked" : "success");
          resultBox.innerHTML =
            "<strong>解除成功</strong>：读事务已关闭。" +
            (cp ? "<br>截断返回 busy=" + cp.busy + "，WAL " + fmtBytes(cp.before_bytes) + " → " + fmtBytes(cp.after_bytes) + "。" : "");
          toast("已解除占用，截断" + (cp && cp.blocked ? "仍受阻" : "成功"), cp && cp.blocked ? "err" : "ok");
        } else {
          resultBox.classList.add("failure");
          resultBox.innerHTML =
            "<strong>解除失败</strong>：" + escapeHtml(data.reason || "未知原因") +
            "<br>报表、快照和当前页保持不变，WAL 仍被占用。";
          toast("解除失败（模拟），报表状态未变", "err");
        }
        if (data.report) state.summary = data.report;
        renderStatus();
        renderEvents();
        showWal(data);
      } catch (err) {
        resultBox.classList.add("failure");
        resultBox.textContent = "解除请求失败：" + err.message;
        toast("解除请求失败：" + err.message, "err");
      }
    });
  });

  $("#btn-close-report")?.addEventListener("click", () => {
    run(async () => {
      try {
        const data = await api("/api/reports/" + encodeURIComponent(state.token) + "/close", {
          method: "POST",
        });
        if (data.report) state.summary = data.report;
        renderStatus();
        renderEvents();
        showWal(data);
        const cp = data.checkpoint;
        const box = $("#release-result");
        box.classList.remove("empty", "blocked", "success", "failure");
        box.classList.add(cp && cp.blocked ? "blocked" : "success");
        box.innerHTML =
          "<strong>报表已关闭</strong>：快照已丢弃。" +
          (cp ? "<br>截断返回 busy=" + cp.busy + "，WAL " + fmtBytes(cp.before_bytes) + " → " + fmtBytes(cp.after_bytes) + "。" : "");
        toast("报表已关闭，可回到维护页重新打开查看最新记录", "ok");
      } catch (err) {
        toast("关闭失败：" + err.message, "err");
      }
    });
  });

  (async () => {
    try {
      const data = await api("/api/state");
      showWal(data);
    } catch (_) {
      /* 状态刷新失败不影响报表本身 */
    }
  })();

  renderRows();
  renderStatus();
  renderEvents();
  showWal({ wal_bytes: null });
})();
