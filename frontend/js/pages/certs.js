/* 钟表游丝校准台 · 出厂检定签（检定待办分布闸 + 快照签发） */
(function () {
  const api = "/api/certs";
  const title = "出厂检定签";

  function esc(s) { return WH.esc(s); }

  async function refresh() {
    const rows = await WH.get(api);
    WH.renderTable(document.getElementById("data-table"), rows.items || [], ["id", "status", "cert_no", "rate_no", "seal_code", "note"]);
    const sum = await WH.get(api + "/summary");
    document.getElementById("summary-box").textContent = JSON.stringify(sum, null, 2);
    await loadTodo();
  }

  async function loadTodo() {
    const box = document.getElementById("cert-todo");
    if (!box) return;
    const t = await WH.get("/api/certs/todo");
    const signable = t.signable || [];
    const blocked = t.blocked || [];
    const s = t.summary || {};
    let html = `<div class="board-summary">可签发 ${s.signable ?? signable.length} 批 · 阻断 ${s.blocked ?? blocked.length} 批（阻断批不得进入已签发）</div>`;

    html += `<h3 class="todo-h ok">可签发 · 已绑正式封账与分布集合（${signable.length}）</h3>`;
    if (!signable.length) {
      html += '<p class="muted">暂无满足「峰值边+均值边+正式封账」的批次；先去走时走字页钉边并封账。</p>';
    } else {
      html += '<table class="seal-table"><thead><tr><th>批次</th><th>摆轮</th><th>正式封账号</th><th>峰值分布</th><th>均值分布</th><th>操作</th></tr></thead><tbody>';
      for (const it of signable) {
        const p = it.distribution_set.peak || {};
        const m = it.distribution_set.mean || {};
        html += `<tr class="">
          <td class="mono"><b>${esc(it.rate_no)}</b></td>
          <td>${esc(it.bal_no || "")}</td>
          <td class="mono">${esc(it.seal_no)}</td>
          <td><span class="light on"></span>${esc(p.value)} · ${esc(p.row_count)}行</td>
          <td><span class="light on"></span>${esc(m.value)} · ${esc(m.row_count)}行</td>
          <td class="ops"><button type="button" data-issue-rate="${esc(it.rate_no)}" data-issue-seal="${esc(it.seal_no)}">填入签发</button></td>
        </tr>`;
      }
      html += "</tbody></table>";
    }

    html += `<h3 class="todo-h bad">阻断 · 残封账 / 分布空窗（${blocked.length}）</h3>`;
    if (!blocked.length) {
      html += '<p class="muted">无阻断批次，账实干净。</p>';
    } else {
      html += '<ul class="blocked-list">';
      for (const b of blocked) {
        const tags = [];
        if (b.has_seal) tags.push("有封账档");
        else if (b.rate_status === "已封") tags.push("残封账位");
        if (!b.distribution_complete) tags.push("分布不齐");
        html += `<li>
          <b class="mono">${esc(b.rate_no)}</b> · 走字态 ${esc(b.rate_status || "—")} ${tags.map((t) => `<span class="chip bad">${esc(t)}</span>`).join(" ")}
          <div>${(b.reasons || []).map((r) => esc(r)).join("<br>")}</div>
        </li>`;
      }
      html += "</ul>";
    }
    box.innerHTML = html;
  }

  function bind() {
    WH.wireChrome();
    document.getElementById("btn-refresh").onclick = () => refresh().catch((e) => WH.flash(e, true));
    document.getElementById("btn-cert-todo").onclick = () => loadTodo().catch((e) => WH.flash(e, true));

    document.getElementById("cert-todo").addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-issue-rate]");
      if (!btn) return;
      const form = document.getElementById("issue-form");
      form.querySelector('[name="rate_no"]').value = btn.dataset.issueRate;
      const sealInput = form.querySelector('[name="seal_code"]');
      if (sealInput && btn.dataset.issueSeal) sealInput.value = btn.dataset.issueSeal;
      const certInput = form.querySelector('[name="cert_no"]');
      if (certInput && !certInput.value) {
        certInput.value = "CERT-" + btn.dataset.issueRate.replace(/^RATE-/, "") + "-" + Date.now().toString(36).toUpperCase();
      }
      form.scrollIntoView({ behavior: "smooth", block: "center" });
      WH.flash(`已带入 ${btn.dataset.issueRate} 的正式封账集合，核对签号后签发`, false);
    });

    document.getElementById("issue-form").onsubmit = async (e) => {
      e.preventDefault();
      const fd = new FormData(e.target);
      const body = {};
      fd.forEach((v, k) => { body[k] = String(v || "").trim(); });
      try {
        const out = await WH.post("/api/certs/issue", body);
        const c = out.item || {};
        WH.flash(`检定签已签发：${c.cert_no} → ${c.rate_no}（封账 ${c.seal_code}，分布集合已核验）`, false);
        e.target.querySelector('[name="cert_no"]').value = "";
        e.target.querySelector('[name="note"]').value = "";
        await refresh();
      } catch (ex) {
        WH.flash(ex, true);
        try { await loadTodo(); } catch (_) {}
      }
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
