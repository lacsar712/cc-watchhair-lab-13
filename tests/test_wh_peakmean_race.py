# -*- coding: utf-8 -*-
"""watchhair-13 · 争用失败测（race）。

同一批两端同时封账，禁止「双成功」导致账实撕裂：
  * 服务层 8 线程同时 seal_batch：恰好 1 路成功，其余 SealConflict；
    rate_seal / 分布档各只有 1 行，rate_run 态唯一为「已封」，联查一致；
  * HTTP 层两端并发封账：恰好 1 个 200、1 个 409；
  * 峰值边 / 均值边并发双请求同时钉入，两边都不丢行。

本文件按 TDD 先于实现创建：首次运行应当红。
"""
from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest


RATE = "RATE-RACE-1"


def _seed_complete_batch(w, rate_no=RATE):
    w.make_rate(rate_no)
    w.add_edge(rate_no, "peak", rows=[1.2, 1.8, -0.6])
    w.add_edge(rate_no, "mean", rows=[0.4, 0.8, 1.0])


def test_concurrent_seal_eight_threads_only_one_wins(wh_world):
    w = wh_world
    _seed_complete_batch(w)

    barrier = threading.Barrier(8)
    outcomes: list[tuple[str, str]] = []
    lock = threading.Lock()

    def worker(i: int):
        barrier.wait()
        try:
            out = w.pm.seal_batch(RATE, actor=f"racer-{i}")
            with lock:
                outcomes.append(("ok", out["seal"]["seal_no"]))
        except Exception as e:  # 争用失败必须是受控冲突，而不是双成功
            with lock:
                outcomes.append(("err", type(e).__name__))

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(worker, range(8)))

    oks = [o for o in outcomes if o[0] == "ok"]
    errs = [o for o in outcomes if o[0] == "err"]
    assert len(oks) == 1, f"出现双成功/多成功：{outcomes}"
    assert len(errs) == 7
    assert all(name == "SealConflict" for _, name in errs), outcomes

    # 账实核对：正式封账 / 不可变分布档各一行；走字态唯一
    assert w.count("rate_seal", "rate_no=?", (RATE,)) == 1
    assert w.count("rate_dist_archive",
                   "rate_no=? AND kind='seal_snapshot'", (RATE,)) == 1
    row = w.fetchone("SELECT status FROM rate_run WHERE rate_no=?", (RATE,))
    assert row["status"] == "已封"
    seals = w.fetchone("SELECT seal_no FROM rate_seal WHERE rate_no=?", (RATE,))
    assert seals["seal_no"] == oks[0][1]

    rec = w.pm.reconcile()
    joint = next(r for r in rec["rows"] if r["rate_no"] == RATE)
    assert joint["consistent"] is True
    assert joint["issues"] == []
    assert rec["summary"]["mismatch"] == 0


def test_http_two_ends_concurrent_seal_one_200_one_409(wh_world):
    w = wh_world
    rate_no = "RATE-RACE-HTTP"
    _seed_complete_batch(w, rate_no)
    token = w.token()

    results: list[tuple[int, dict]] = []
    barrier = threading.Barrier(2)

    def http_seal():
        barrier.wait()
        st, data = w.call("POST", "/api/peakmean/seal",
                          {"rate_no": rate_no}, token=token)
        results.append((st, data))

    t1 = threading.Thread(target=http_seal)
    t2 = threading.Thread(target=http_seal)
    t1.start(); t2.start(); t1.join(); t2.join()

    statuses = sorted(st for st, _ in results)
    assert statuses == [200, 409], results
    assert w.count("rate_seal", "rate_no=?", (rate_no,)) == 1
    assert all(st in (200, 409) for st, _ in results)
    conflict = [d for st, d in results if st == 409][0]
    assert conflict.get("code") == "seal_conflict"


def test_concurrent_peak_and_mean_edge_requests_both_land(wh_world):
    """峰值均值并发双请求：两条边各自落库、行数不丢。"""
    w = wh_world
    rate_no = "RATE-RACE-EDGES"
    w.make_rate(rate_no)

    def write_peak():
        return w.add_edge(rate_no, "peak", rows=[10.0, 20.0, 30.0], actor="peak-writer")

    def write_mean():
        return w.add_edge(rate_no, "mean", rows=[1.0, 2.0, 3.0, 4.0], actor="mean-writer")

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_peak = pool.submit(write_peak)
        f_mean = pool.submit(write_mean)
        peak_edge = f_peak.result(timeout=10)
        mean_edge = f_mean.result(timeout=10)

    assert peak_edge["row_count"] == 3
    assert mean_edge["row_count"] == 4
    st = w.pm.distribution_status(rate_no)
    assert st["complete"] is True
    assert st["edges"]["peak"]["row_count"] == 3
    assert st["edges"]["mean"]["row_count"] == 4

    # 并发钉边后封账一次成功，快照行数与并发写入一致
    out = w.seal(rate_no)
    assert out["seal"]["status"] == "正式"
    assert out["snapshot"]["edges"]["peak"]["row_count"] == 3
    assert out["snapshot"]["edges"]["mean"]["row_count"] == 4


def test_double_seal_after_rejected_attempt_still_single_path(wh_world):
    """漏边被拒后补齐再封：拒绝不占封账名额，成功后并发第二路仍被挡。"""
    w = wh_world
    rate_no = "RATE-RACE-RETRY"
    w.make_rate(rate_no)
    w.add_edge(rate_no, "peak", rows=[1.0])

    with pytest.raises(w.pm.SealRejected):
        w.seal(rate_no)
    assert w.count("rate_seal", "rate_no=?", (rate_no,)) == 0

    w.add_edge(rate_no, "mean", rows=[1.0])
    w.seal(rate_no)
    with pytest.raises(w.pm.SealConflict):
        w.seal(rate_no)
    assert w.count("rate_seal", "rate_no=?", (rate_no,)) == 1
    assert w.count("rate_seal_reject", "rate_no=?", (rate_no,)) == 1
