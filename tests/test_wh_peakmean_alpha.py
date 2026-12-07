# -*- coding: utf-8 -*-
"""watchhair-13 · 失败测甲（alpha）。

孔泰走字封账：峰值边与均值边必须一起钉上。
缺任一边（无记录 / 零行）时，封账必须整笔回滚——
  * rate_run 封账态不落（仍为原态）；
  * rate_seal 正式封账不增、不可变分布档不写；
  * 拒因落 rejection 档，走字详情/联查可读；
  * HTTP 封账口返回 400 且库内无任何正式封账。

本文件按 TDD 先于实现创建：首次运行应当红（peakmean_svc / 路由尚不存在）。
"""
from __future__ import annotations

import json

import pytest


def test_fixture_missing_mean_edge_hangs_red(wh_world):
    """夹具：只钉峰值边、漏均值边 —— 分布集合必须挂红。"""
    w = wh_world
    w.make_rate("RATE-ALPHA-MEAN")
    w.add_edge("RATE-ALPHA-MEAN", "peak", rows=[0.8, 1.1, -0.5])

    st = w.pm.distribution_status("RATE-ALPHA-MEAN")
    assert st["complete"] is False
    assert "mean" in st["missing"]
    assert st["edges"]["peak"]["ok"] is True
    assert st["edges"]["peak"]["row_count"] == 3
    assert st["edges"]["mean"]["present"] is False
    assert st["edges"]["mean"]["row_count"] == 0


def test_fixture_zero_row_mean_counts_as_empty(wh_world):
    """夹具：均值边记录在但零行 —— 仍按空窗挂红（峰值/均值零行）。"""
    w = wh_world
    w.make_rate("RATE-ALPHA-ZERO")
    w.add_edge("RATE-ALPHA-ZERO", "peak", rows=[1.0, 2.0])
    w.add_edge("RATE-ALPHA-ZERO", "mean", rows=[])  # 零行边

    st = w.pm.distribution_status("RATE-ALPHA-ZERO")
    assert st["complete"] is False
    assert "mean" in st["missing"]
    assert st["edges"]["mean"]["present"] is True
    assert st["edges"]["mean"]["row_count"] == 0
    assert st["edges"]["mean"]["ok"] is False


def test_seal_missing_mean_rolls_back_seal_state(wh_world):
    """失败测甲核心：封账态已落而均值空 = 撕裂；正确行为是整笔回滚。"""
    w = wh_world
    rate = w.make_rate("RATE-ALPHA-ROLLBACK")
    w.add_edge("RATE-ALPHA-ROLLBACK", "peak", rows=[0.8, 1.1])

    with pytest.raises(w.pm.SealRejected) as ei:
        w.seal("RATE-ALPHA-ROLLBACK", actor="dispatcher")
    assert "均值" in str(ei.value)
    assert "mean" in (ei.value.missing or [])

    # 封账态未落：rate_run 仍为待走
    row = w.rates.get_item(rate["id"])
    assert row["status"] == "待走"

    # 封账正式不增、分布档不写
    assert w.count("rate_seal", "rate_no=?", ("RATE-ALPHA-ROLLBACK",)) == 0
    assert w.count("rate_dist_archive", "rate_no=?", ("RATE-ALPHA-ROLLBACK",)) == 0

    # 拒因在走字详情：reject 档 + bundle 都能读到
    rej = w.pm.latest_reject("RATE-ALPHA-ROLLBACK")
    assert rej is not None
    assert "均值" in rej["reason"]
    assert json.loads(rej["missing_edges"]) == ["mean"]

    bundle = w.pm.bundle("RATE-ALPHA-ROLLBACK")
    assert bundle["seal"] is None
    assert bundle["last_reject"] is not None
    assert "均值" in bundle["last_reject"]["reason"]


def test_seal_missing_peak_rolls_back_symmetric(wh_world):
    """对称情形：只钉均值、漏峰值，同样整笔回滚。"""
    w = wh_world
    rate = w.make_rate("RATE-ALPHA-PEAKMISS")
    w.add_edge("RATE-ALPHA-PEAKMISS", "mean", rows=[1.0, 2.0, 3.0])

    with pytest.raises(w.pm.SealRejected) as ei:
        w.seal("RATE-ALPHA-PEAKMISS")
    assert "峰值" in str(ei.value)
    assert ei.value.missing == ["peak"]

    assert w.rates.get_item(rate["id"])["status"] == "待走"
    assert w.count("rate_seal", "rate_no=?", ("RATE-ALPHA-PEAKMISS",)) == 0
    assert w.pm.latest_reject("RATE-ALPHA-PEAKMISS") is not None


def test_http_seal_endpoint_rejects_missing_edge_without_landing(wh_world):
    """HTTP 封账口：缺边 → 400；库内仍无正式封账；拒因可经详情口读回。"""
    w = wh_world
    w.make_rate("RATE-ALPHA-HTTP")
    w.add_edge("RATE-ALPHA-HTTP", "peak", rows=[1.0])
    token = w.token()

    st, data = w.call("POST", "/api/peakmean/seal",
                     {"rate_no": "RATE-ALPHA-HTTP"}, token=token)
    assert st == 400
    assert "均值" in data["error"]
    assert w.count("rate_seal", "rate_no=?", ("RATE-ALPHA-HTTP",)) == 0

    st, bundle = w.call("GET", "/api/peakmean/bundle?rate_no=RATE-ALPHA-HTTP", token=token)
    assert st == 200
    assert bundle["seal"] is None
    assert bundle["last_reject"] is not None


def test_complete_edges_seal_binds_state_and_snapshot(wh_world):
    """齐边 happy path：状态改写 + 正式封账 + 不可变分布档同事务钉死。"""
    w = wh_world
    rate = w.make_rate("RATE-ALPHA-OK")
    w.add_edge("RATE-ALPHA-OK", "peak", rows=[2.0, 4.0])
    w.add_edge("RATE-ALPHA-OK", "mean", rows=[1.0, 3.0])

    out = w.seal("RATE-ALPHA-OK", actor="dispatcher", seal_no="SEAL-ALPHA-OK")
    seal = out["seal"]
    assert seal["status"] == "正式"
    assert seal["seal_no"] == "SEAL-ALPHA-OK"
    assert w.rates.get_item(rate["id"])["status"] == "已封"
    assert w.count("rate_seal", "rate_no=?", ("RATE-ALPHA-OK",)) == 1
    assert w.count("rate_dist_archive",
                   "rate_no=? AND kind='seal_snapshot'", ("RATE-ALPHA-OK",)) == 1

    snap = json.loads(seal["dist_snapshot"])
    assert set(snap["edges"].keys()) == {"peak", "mean"}
    assert snap["edges"]["peak"]["row_count"] == 2
    assert snap["edges"]["mean"]["row_count"] == 2
    assert snap["edges"]["peak"]["value"] == 4.0   # 峰值边取峰值偏差
    assert snap["edges"]["mean"]["value"] == 2.0   # 均值边取算术平均

    # 同批重复封账：只一路（顺序抢写也不得产生第二条正式档）
    with pytest.raises(w.pm.SealConflict):
        w.seal("RATE-ALPHA-OK")
    assert w.count("rate_seal", "rate_no=?", ("RATE-ALPHA-OK",)) == 1


def test_overview_reconcile_marks_account_reality_consistent(wh_world):
    """分布边与封账态联查：齐边封账批次账实一致。"""
    w = wh_world
    w.make_rate("RATE-ALPHA-REC")
    w.add_edge("RATE-ALPHA-REC", "peak", rows=[1.0])
    w.add_edge("RATE-ALPHA-REC", "mean", rows=[2.0])
    w.seal("RATE-ALPHA-REC")

    rec = w.pm.reconcile()
    row = next(r for r in rec["rows"] if r["rate_no"] == "RATE-ALPHA-REC")
    assert row["distribution_complete"] is True
    assert row["seal"] is not None
    assert row["rate_status"] == "已封"
    assert row["consistent"] is True
    assert row["issues"] == []
    assert rec["summary"]["consistent"] >= 1
