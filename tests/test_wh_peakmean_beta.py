# -*- coding: utf-8 -*-
"""watchhair-13 · 失败测乙（beta）。

检定链路（出厂检定签 / certs）必须改读正式封账内钉死的分布集合：
  * 残封账（只把 rate_run 完结态位拨成「已封」，峰值/均值分布空窗）
    不得被 certs 创建/状态翻转/签发动作刷成「已签发」；
  * 检定待办里残封账只能进 blocked 并带拒因，不得进 signable；
  * 齐边正式封账后，certs 签发读到的是不可变分布档快照；
    封账后活边被锁，篡改活边不改变检定所读分布集合。

本文件按 TDD 先于实现创建：首次运行应当红。
"""
from __future__ import annotations

import json

import pytest


def _residual_batch(w, rate_no: str) -> dict:
    """构造残封账：走字态位已是「已封」，但无分布边、无正式封账档。

    用裸 SQL 模拟半修/历史撕裂（绕过封账口），这正是乙链路要堵的状态。
    """
    rate = w.make_rate(rate_no, status="待走")
    w.exec_sql("UPDATE rate_run SET status='已封', updated_at=? WHERE id=?",
               ("2026-12-07T00:00:00+08:00", rate["id"]))
    return w.rates.get_item(rate["id"])


def test_certs_issue_refuses_residual_seal(wh_world):
    """失败测乙核心：certs 把残封账刷成可签发 → 必须拒。"""
    w = wh_world
    _residual_batch(w, "RATE-BETA-RESID")

    with pytest.raises(w.certs.CertDistributionEmpty) as ei:
        w.certs.issue_cert(
            {"cert_no": "CERT-BETA-1", "rate_no": "RATE-BETA-RESID", "seal_code": "SEAL-FAKE"},
            "dispatcher",
        )
    msg = str(ei.value)
    assert "分布" in msg or "峰值" in msg or "均值" in msg
    # 拒发：final_cert 不得落「已签发」签
    assert w.count("final_cert", "cert_no=?", ("CERT-BETA-1",)) == 0


def test_certs_status_flip_to_issued_refuses_residual(wh_world):
    """通用状态口把草稿签刷成「已签发」也必须过分布集合闸。"""
    w = wh_world
    _residual_batch(w, "RATE-BETA-STATUS")
    cert = w.certs.create_item({
        "cert_no": "CERT-BETA-2",
        "rate_no": "RATE-BETA-STATUS",
        "seal_code": "SEAL-FAKE",
        "status": "草稿",
    }, "dispatcher")

    with pytest.raises(ValueError):
        w.certs.update_status(cert["id"], "已签发", "dispatcher")
    assert w.certs.get_item(cert["id"])["status"] == "草稿"


def test_cert_todo_lists_residual_as_blocked_not_signable(wh_world):
    """检定待办：残封账进 blocked 且带分布空窗原因，不进 signable。"""
    w = wh_world
    _residual_batch(w, "RATE-BETA-TODO")

    todo = w.certs.todo()
    blocked = [x for x in todo["blocked"] if x["rate_no"] == "RATE-BETA-TODO"]
    signable = [x for x in todo["signable"] if x["rate_no"] == "RATE-BETA-TODO"]
    assert len(blocked) == 1
    assert signable == []
    assert any(("分布" in r or "峰值" in r or "均值" in r or "残封" in r)
              for r in blocked[0].get("reasons", []))

    st, data = w.call("GET", "/api/certs/todo", token=w.token())
    assert st == 200
    assert any(x["rate_no"] == "RATE-BETA-TODO" for x in data["blocked"])
    assert not any(x["rate_no"] == "RATE-BETA-TODO" for x in data["signable"])


def test_http_cert_create_issued_and_status_both_reject_residual(wh_world):
    """HTTP 检定写口两条路径（直接建已签发 / 草稿翻已签发）都 400。"""
    w = wh_world
    _residual_batch(w, "RATE-BETA-HTTP")
    token = w.token()

    st, data = w.call("POST", "/api/certs", {
        "cert_no": "CERT-BETA-HTTP-1",
        "rate_no": "RATE-BETA-HTTP",
        "seal_code": "SEAL-FAKE",
        "status": "已签发",
    }, token=token)
    assert st == 400
    assert "分布" in data["error"]
    assert w.count("final_cert", "cert_no=?", ("CERT-BETA-HTTP-1",)) == 0

    cert = w.certs.create_item({
        "cert_no": "CERT-BETA-HTTP-2",
        "rate_no": "RATE-BETA-HTTP",
        "seal_code": "SEAL-FAKE",
        "status": "草稿",
    }, "dispatcher")
    st, data = w.call("POST", f"/api/certs/{cert['id']}/status",
                     {"status": "已签发"}, token=token)
    assert st == 400
    assert w.certs.get_item(cert["id"])["status"] == "草稿"


def test_unknown_batch_cannot_be_signed(wh_world):
    w = wh_world
    with pytest.raises(w.certs.CertDistributionEmpty):
        w.certs.issue_cert({"cert_no": "CERT-BETA-GHOST", "rate_no": "RATE-NOPE"}, "dispatcher")


def test_complete_seal_then_cert_reads_immutable_distribution_set(wh_world):
    """齐边封账升正后，检定改读快照分布集合；封账后活边锁定，篡改不影响签读。"""
    w = wh_world
    w.make_rate("RATE-BETA-OK")
    w.add_edge("RATE-BETA-OK", "peak", rows=[2.0, 4.0])
    w.add_edge("RATE-BETA-OK", "mean", rows=[1.0, 3.0])
    sealed = w.seal("RATE-BETA-OK", seal_no="SEAL-BETA-OK")

    cert = w.certs.issue_cert({
        "cert_no": "CERT-BETA-OK",
        "rate_no": "RATE-BETA-OK",
    }, "dispatcher")
    assert cert["status"] == "已签发"
    assert cert["seal_code"] == "SEAL-BETA-OK"  # 未显式给 seal_code 时取正式封账号
    assert "RATE-BETA-OK" in cert["note"]

    # 检定所读 = 不可变分布档快照
    dist = w.pm.read_sealed_distribution("RATE-BETA-OK")
    assert dist["seal_no"] == "SEAL-BETA-OK"
    assert dist["edges"]["peak"]["value"] == 4.0
    assert dist["edges"]["mean"]["value"] == 2.0
    assert dist["edges"]["peak"]["rows"] == [2.0, 4.0]

    todo = w.certs.todo()
    ok = [x for x in todo["signable"] if x["rate_no"] == "RATE-BETA-OK"]
    assert len(ok) == 1
    assert ok[0]["distribution_set"]["peak"]["row_count"] == 2

    # 封账锁：活边不得改写；活日差只能沉归档层
    with pytest.raises(w.pm.SealLocked):
        w.add_edge("RATE-BETA-OK", "mean", rows=[999.0])
    delta = w.pm.record_live_delta("RATE-BETA-OK", "mean", [999.0], actor="observer-ish")
    assert delta["kind"] == "live_delta"
    # 快照依旧是封账时的分布集合
    dist2 = w.pm.read_sealed_distribution("RATE-BETA-OK")
    assert dist2["edges"]["mean"]["value"] == 2.0

    # HTTP 签发口贯通
    st, data = w.call("POST", "/api/certs/issue", {
        "cert_no": "CERT-BETA-OK-HTTP",
        "rate_no": "RATE-BETA-OK",
    }, token=w.token())
    assert st == 200, data
    assert data["item"]["status"] == "已签发"


def test_gate_snapshot_triage_surfaces_peakmean_red(wh_world):
    """进度面：gate triage / snapshot 必须把缺边与残封账列为阻断项。"""
    w = wh_world
    _residual_batch(w, "RATE-BETA-GATE")
    w.make_rate("RATE-BETA-COMPLETE")
    w.add_edge("RATE-BETA-COMPLETE", "peak", rows=[1.0])
    w.add_edge("RATE-BETA-COMPLETE", "mean", rows=[1.0])
    w.seal("RATE-BETA-COMPLETE")

    triage = w.hair_gate.triage()
    refs = " ".join(str(i.get("ref")) + str(i.get("text")) for i in triage["items"])
    assert "RATE-BETA-GATE" in refs
    assert ("残封" in refs) or ("分布" in refs) or ("峰值" in refs)

    snap = w.hair_gate.snapshot()
    pm_pack = snap.get("peakmean") or {}
    assert any(r["rate_no"] == "RATE-BETA-GATE" and not r["consistent"]
               for r in pm_pack.get("items", []))
    assert any(c["title"].startswith("peakmean:RATE-BETA-COMPLETE") and c["ok"]
               for c in snap["readiness"]["checks"])
