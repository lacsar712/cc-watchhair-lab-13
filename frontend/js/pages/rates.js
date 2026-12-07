/* 钟表游丝校准台 · 走时走字（峰值边/均值边 × 封账绑定） */
(function () {
  const api = "/api/rates";
  const pmApi = "/api/peakmean";
  const title = "走时走字";
  let currentDetailRate = null;

  function esc(s) { return WH.esc(s); }
  function canWrite() { return WH.canWrite(); }

  async function refresh() {
    const rows = await WH.get(api);
    WH.renderTable(document.getElementById("data-table"), rows.items || [], ["id", "status", "note"]);
    const sum = await WH.get(api + "/summary");
    document.getElementById("summary-box").textContent = JSON.stringify(sum, null, 2);
    await loadBoard();
  }

  function lightCell(edge) {
    const cls = edge.ok ? "on" : "off";
    const txt = edge.ok
      ? `${esc(edge.value)} · ${edge.row_count}行`
      : (edge.present ? `零行/空值 · ${edge.row_count}行` : "缺边 · 0行");
    return `<span class="light ${cls}" title="${esc(edge.label)}"></span>${txt}`;
  }

  function sealBadge(r) {
    if (r.seal) return `<span class="seal-badge ok" title="正式封账 ${esc(r.seal.seal_no)}">已封 ${esc(r.seal.seal_no)}</span>`;
    if (r.rate_status === "已封") return `<span class="seal-badge bad" title="只有完结态位、无正式封账档与分布集合">残封账</span>`;
    return `<span class="seal-badge off">封账徽不亮</span>`;
  }

  async function loadBoard() {
    const box = document.getElementById("seal-board");
    if (!box) return;
    const data = await WH.get(pmApi + "/overview");
    const items = data.items || [];
    const s = data.summary || {};
    if (!items.length) {
      box.innerHTML = '<p class="muted">暂无走字批，请先在「本工序写入」创建 rate_run。</p>';
      return;
    }
    let html = `<div class="board-summary">共 ${s.batches} 批 · 正式已封 ${s.sealed} · 分布不齐 ${s.incomplete} · 残封账 ${s.residual} · 账实不符 ${s.mismatch}</div>`;
    html += `<table class="seal-table"><thead><tr>
      <th>走字批次（列表）</th><th>走字态</th><th>峰值边</th><th>均值边</th><th>封账徽</th><th>账实联查</th><th>操作</th>
    </tr></thead><tbody>`;
    for (const r of items) {
      const canSeal = !!(r.distribution_complete && !r.seal);
      const sealTitle = r.seal ? "该批已正式封账，同批双封只一路"
        : (r.distribution_complete ? "峰值/均值已齐，执行同事务封账" : "峰值或均值空窗，封账被拒（整笔回滚）");
      html += `<tr class="${r.consistent ? "" : "row-bad"}" data-rate="${esc(r.rate_no)}">
        <td class="mono"><b>${esc(r.rate_no)}</b><br><span class="muted">${esc(r.bal_no || "")}</span></td>
        <td>${esc(r.rate_status)}</td>
        <td>${lightCell(r.peak)}</td>
        <td>${lightCell(r.mean)}</td>
        <td>${sealBadge(r)}</td>
        <td>${r.consistent
          ? '<span class="chip ok">账实一致</span>'
          : `<span class="chip warn" title="${esc((r.issues || []).join("；"))}">账实撕裂</span>`}</td>
        <td class="ops">
          <button type="button" data-act="detail" data-rate="${esc(r.rate_no)}">详情/附页</button>
          <button type="button" class="seal-btn" data-act="seal" data-rate="${esc(r.rate_no)}"
            ${canSeal && canWrite() ? "" : "disabled"} title="${esc(sealTitle)}">封账</button>
        </td>
      </tr>`;
    }
    html += "</tbody></table>";
    box.innerHTML = html;
  }

  async function loadDetail(rate) {
    currentDetailRate = rate;
    const box = document.getElementById("seal-detail");
    box.innerHTML = '<p class="muted">加载详情…</p>';
    const b = await WH.get(pmApi + "/bundle?rate_no=" + encodeURIComponent(rate));
    const d = b.distribution;
    let html = `<div class="detail-head">
      <span class="mono"><b>${esc(b.rate.rate_no)}</b></span>
      <span class="chip">走字态：${esc(b.rate.status)}</span>
      ${b.seal
        ? `<span class="seal-badge ok">正式封账 ${esc(b.seal.seal_no)}</span>`
        : '<span class="seal-badge off">未正式封账</span>'}
    </div>`;

    if (b.last_reject) {
      html += `<div class="reject-box">
        <b>封账拒因（拒因在走字详情留档）</b>
        <div>${esc(b.last_reject.reason)}</div>
        <div class="muted">${esc(b.last_reject.created_at || "")} · 操作人 ${esc(b.last_reject.actor || "")} · 缺边 ${esc(b.last_reject.missing_edges || "")}</div>
      </div>`;
    }

    html += `<div class="dist-appendix"><h3>分布附页 · 峰值边 / 均值边（零行即空窗）</h3><div class="edge-grid">`;
    for (const kind of ["peak", "mean"]) {
      const e = d.edges[kind] || {};
      const rows = (b.rows && b.rows[kind]) || [];
      html += `<div class="edge-col ${e.ok ? "ok" : "bad"}">
        <div class="edge-title"><span class="light ${e.ok ? "on" : "off"}"></span>${esc(e.label || kind)}
          <span class="chip ${e.ok ? "ok" : "warn"}">${e.ok ? "钉齐" : (e.present ? "零行/空值" : "缺边")}</span>
        </div>
        <div class="muted">钉边值：${e.value ?? "—"} ｜ 行数：${e.row_count ?? 0}</div>
        <table class="edge-rows"><thead><tr><th>#</th><th>测量值</th></tr></thead><tbody>` +
        (rows.length
          ? rows.map((r) => `<tr><td>${esc(r.seq)}</td><td class="mono">${esc(r.value)}</td></tr>`).join("")
          : '<tr><td colspan="2" class="muted">零行：分布空窗，封账将整笔回滚</td></tr>') +
        `</tbody></table></div>`;
    }
    html += "</div></div>";

    if (b.seal) {
      let snap = {};
      try { snap = JSON.parse(b.seal.dist_snapshot || "{}"); } catch (_) { snap = {}; }
      html += `<details class="snapshot-box" open><summary>不可变分布档快照（检定链路改读此集合 · ${esc(b.seal.seal_no)}）</summary>
        <pre class="mono">${esc(JSON.stringify(snap, null, 2))}</pre></details>`;
    }
    if (b.archives && b.archives.length) {
      html += `<div class="muted archive-line">只读归档层：${b.archives.map((a) => `${esc(a.archive_no)}（${esc(a.kind)}）`).join("，")}</div>`;
    }
    box.innerHTML = html;

    const rf = document.getElementById("edge-form");
    if (rf) rf.querySelector('[name="rate_no"]').value = rate;
    const key = document.getElementById("seal-detail-key");
    if (key) key.value = rate;
  }

  function bind() {
    WH.wireChrome();
    document.getElementById("btn-refresh").onclick = () => refresh().catch((e) => WH.flash(e, true));
    document.getElementById("btn-seal-refresh").onclick = () => loadBoard().catch((e) => WH.flash(e, true));
    document.getElementById("btn-seal-detail").onclick = async () => {
      const rate = document.getElementById("seal-detail-key").value.trim();
      if (!rate) { WH.flash("请输入批次 rate_no", true); return; }
      try { await loadDetail(rate); } catch (e) { WH.flash(e, true); }
    };

    document.getElementById("seal-board").addEventListener("click", async (ev) => {
      const btn = ev.target.closest("button[data-act]");
      if (!btn) return;
      const rate = btn.dataset.rate;
      if (btn.dataset.act === "detail") {
        try { await loadDetail(rate); } catch (e) { WH.flash(e, true); }
        return;
      }
      if (btn.dataset.act === "seal") {
        btn.disabled = true;
        try {
          const out = await WH.post(pmApi + "/seal", { rate_no: rate });
          WH.flash(`封账正式：${out.seal.seal_no}｜峰值 ${out.snapshot.edges.peak.row_count} 行、均值 ${out.snapshot.edges.mean.row_count} 行已同事务钉死`, false);
          await loadBoard();
          await loadDetail(rate);
        } catch (ex) {
          WH.flash(ex, true);
          try { await loadBoard(); await loadDetail(rate); } catch (_) {}
        }
      }
    });

    document.getElementById("edge-form").onsubmit = async (e) => {
      e.preventDefault();
      const fd = new FormData(e.target);
      const rate = String(fd.get("rate_no") || "").trim();
      const kind = String(fd.get("edge_kind") || "").trim();
      const rowsRaw = String(fd.get("rows") || "").trim();
      const valueRaw = String(fd.get("value") || "").trim();
      const body = { rate_no: rate, edge_kind: kind };
      if (!rate) { WH.flash("rate_no不能为空", true); return; }
      if (rowsRaw !== "") {
        body.rows = rowsRaw.split(/[\s,，;；]+/).filter(Boolean).map(Number);
        if (body.rows.some((v) => Number.isNaN(v))) { WH.flash("测量行含非数值，请检查", true); return; }
      } else if (valueRaw !== "") {
        body.value = Number(valueRaw);
        if (Number.isNaN(body.value)) { WH.flash("单值必须是数字", true); return; }
      } else {
        WH.flash("请填写测量行（可留空列表语义见接口）或单值 value", true);
        return;
      }
      try {
        await WH.post(pmApi + "/edges", body);
        WH.flash(`${kind === "peak" ? "峰值边" : "均值边"}已钉入 ${rate}`, false);
        e.target.querySelector('[name="rows"]').value = "";
        e.target.querySelector('[name="value"]').value = "";
        await loadBoard();
        await loadDetail(rate);
      } catch (ex) { WH.flash(ex, true); }
    };

    document.getElementById("action-form").onsubmit = async (e) => {
      e.preventDefault();
      try {
        const fd = new FormData(e.target);
        const body = {};
        fd.forEach((v, k) => { body[k] = v; });
        await WH.post(api, body);
        WH.flash(title + "已写入", false);
        e.target.reset();
        await refresh();
      } catch (ex) { WH.flash(ex, true); }
    };
    document.getElementById("btn-cross").onclick = async () => {
      try {
        const ref = document.getElementById("cross-ref").value.trim();
        const out = await WH.get("/api/gate/snapshot?ref=" + encodeURIComponent(ref));
        document.getElementById("cross-out").textContent = JSON.stringify(out, null, 2);
        WH.renderReadiness(document.getElementById("readiness-box"), out.readiness);
      } catch (ex) { WH.flash(ex, true); }
    };
  }

  function start() {
    bind();
    setTimeout(async () => {
      try { await WH.boot(title); await refresh(); }
      catch (e) { WH.flash(e, true); }
    }, 50);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
