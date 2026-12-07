#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
watchhair-13 · 峰值边/均值边 并发双请求 + 同批双封抢写 + 分布边/封账态联查核对账实

用法（仓库根目录）:
  # 1) HTTP 全链路：建批 → 峰值/均值并发钉边 → N 路并发封账 → reconcile 联查
  python3 scripts/wh_peakmean_race.py race --base http://127.0.0.1:14300 --sealers 8
  python3 scripts/wh_peakmean_race.py race --base http://127.0.0.1:14312 --issue-cert   # docker 映射口

  # 2) 红路径演示：只钉峰值（缺均值）→ 封账必须 400 seal_rejected 且整笔回滚
  python3 scripts/wh_peakmean_race.py red --base http://127.0.0.1:14300

  # 3) 联查核对账实（打印全部批次的边灯/封账徽/一致性）
  python3 scripts/wh_peakmean_race.py reconcile --base http://127.0.0.1:14300 [--rate RATE-..] [--json]

  # 4) 进程内直连领域服务压测（不起 HTTP；临时库或 --data 指定库）
  python3 scripts/wh_peakmean_race.py direct --sealers 8 [--data /tmp/wh_run_data]

退出码 0 = 账实符合预期（恰好一路正式封账）；非 0 = 发现撕裂/空窗/抢写双成功。
仅依赖 Python 标准库。
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

DEFAULT_BASE = os.environ.get("WH_BASE") or "http://127.0.0.1:14300"
DEFAULT_USER = os.environ.get("WH_USER") or "dispatcher"
DEFAULT_PASS = os.environ.get("WH_PASS") or "watchhair"
BACKEND_DIR = Path(__file__).resolve().parents[1] / "backend"

PEAK_ROWS = [1.20, 1.80, -0.60, 0.90]      # 峰值聚合 = max(|v|) = 1.80，4 行
MEAN_ROWS = [0.40, 0.80, 1.00]              # 均值聚合 = 0.733333...，3 行


# ---------------------------------------------------------------- HTTP 客户端
class Http:
    def __init__(self, base: str, user: str, password: str, timeout: float = 20.0):
        self.base = base.rstrip("/")
        self.user = user
        self.password = password
        self.timeout = timeout
        self.token = ""

    def request(self, method: str, path: str, body=None):
        url = self.base + path
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        if self.token:
            headers["X-Watchhair-Token"] = self.token
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8", "replace")
                try:
                    payload = json.loads(raw) if raw else {}
                except json.JSONDecodeError:
                    payload = {"_raw": raw}
                return resp.status, payload
        except urllib.error.HTTPError as e:
            raw = e.read().decode("utf-8", "replace")
            try:
                payload = json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                payload = {"_raw": raw}
            return e.code, payload

    def login(self) -> str:
        st, data = self.request("POST", "/api/login",
                                {"username": self.user, "password": self.password})
        if st != 200 or not data.get("token"):
            raise SystemExit(f"[FATAL] 登录失败 status={st} body={data}")
        self.token = data["token"]
        print(f"[1/6] 登录成功：{data.get('user', {}).get('username')} "
              f"role={data.get('user', {}).get('role')} @ {self.base}")
        return self.token


def new_rate_no(prefix: str = "RACE") -> str:
    return f"{prefix}-{time.strftime('%m%d%H%M%S')}-{time.time_ns() % 100000:05d}-{random.randint(100, 999)}"


def print_reconcile_row(row: dict) -> None:
    p, m = row.get("peak") or {}, row.get("mean") or {}
    seal = row.get("seal")
    print("  ─ 联查行 " + row["rate_no"])
    print(f"    走字态      : {row.get('rate_status')}")
    print(f"    峰值边      : ok={p.get('ok')} value={p.get('value')} rows={p.get('row_count')} "
          f"present={p.get('present')}")
    print(f"    均值边      : ok={m.get('ok')} value={m.get('value')} rows={m.get('row_count')} "
          f"present={m.get('present')}")
    print(f"    正式封账    : {seal['seal_no'] if seal else '无'} "
          f"(archive={seal.get('archive_no') if seal else '-'})")
    print(f"    账实一致    : {row.get('consistent')}")
    for issue in row.get("issues") or []:
        print(f"    ✗ 问题      : {issue}")


def sqlite_counts(db_path: Path, rate_no: str) -> dict:
    con = sqlite3.connect(str(db_path), timeout=8)
    try:
        out = {}
        out["rate_seal"] = con.execute(
            "SELECT COUNT(*) FROM rate_seal WHERE rate_no=?", (rate_no,)).fetchone()[0]
        out["archive_snapshot"] = con.execute(
            "SELECT COUNT(*) FROM rate_dist_archive WHERE rate_no=? AND kind='seal_snapshot'",
            (rate_no,)).fetchone()[0]
        out["reject"] = con.execute(
            "SELECT COUNT(*) FROM rate_seal_reject WHERE rate_no=?", (rate_no,)).fetchone()[0]
        out["edge_rows"] = con.execute(
            "SELECT edge_kind, COUNT(*) FROM rate_dist_row WHERE rate_no=? GROUP BY edge_kind",
            (rate_no,)).fetchall()
        out["status"] = con.execute(
            "SELECT status FROM rate_run WHERE rate_no=?", (rate_no,)).fetchone()[0]
        return out
    finally:
        con.close()


# ---------------------------------------------------------------- HTTP race
def cmd_race(args) -> int:
    http = Http(args.base, args.user, args.password)
    http.login()

    rate_no = args.rate_no or new_rate_no("RACE")
    bal_no = f"BAL-{rate_no.split('-', 1)[-1]}"
    st, data = http.request("POST", "/api/rates", {
        "rate_no": rate_no, "bal_no": bal_no, "spd_s": 1.25,
        "status": "待走", "note": "wh_peakmean_race.py 并发双请求脚本",
    })
    if st != 200:
        print(f"[FATAL] 建批失败 {st}: {data}")
        return 2
    print(f"[2/6] 建批成功：{rate_no} (bal={bal_no}, 状态=待走)")

    # —— 峰值边 / 均值边 并发双请求（Barrier 保证同一刻发出）——
    edge_results: list[tuple[str, int, dict]] = []
    edge_barrier = threading.Barrier(2)

    def pin_edge(kind: str, rows: list[float]):
        edge_barrier.wait()
        t0 = time.time()
        code, payload = http.request("POST", "/api/peakmean/edges",
                                     {"rate_no": rate_no, "edge_kind": kind, "rows": rows})
        edge_results.append((kind, code, payload, time.time() - t0))

    with ThreadPoolExecutor(max_workers=2) as ex:
        futs = [ex.submit(pin_edge, "peak", PEAK_ROWS),
                ex.submit(pin_edge, "mean", MEAN_ROWS)]
        for f in futs:
            f.result()
    print("[3/6] 峰值/均值并发钉边：")
    edge_ok = True
    for kind, code, payload, dt in sorted(edge_results):
        edge = (payload or {}).get("edge") or {}
        expect_rows = len(PEAK_ROWS if kind == "peak" else MEAN_ROWS)
        ok = code == 200 and edge.get("row_count") == expect_rows
        edge_ok &= ok
        print(f"    {kind:4s} HTTP {code} rows={edge.get('row_count')} value={edge.get('edge_value', edge.get('value'))} "
              f"{dt*1000:.0f}ms {'OK' if ok else 'FAIL payload=' + str(payload)[:200]}")
    if not edge_ok:
        print("[结论] FAIL：并发钉边未全部落地")
        return 1

    # —— 同批 N 路并发封账（Barrier 齐发；同批双封只一路）——
    n = max(2, args.sealers)
    seal_results: list[tuple[int, dict]] = []
    seal_barrier = threading.Barrier(n)
    res_lock = threading.Lock()

    def seal_once(idx: int):
        seal_barrier.wait()
        t0 = time.time()
        code, payload = http.request("POST", "/api/peakmean/seal", {"rate_no": rate_no})
        with res_lock:
            seal_results.append((idx, code, payload, time.time() - t0))

    with ThreadPoolExecutor(max_workers=n) as ex:
        futs = [ex.submit(seal_once, i) for i in range(n)]
        for f in futs:
            f.result()
    seal_results.sort()
    wins = [r for r in seal_results if r[1] == 200]
    losers = [r for r in seal_results if r[1] != 200]
    print(f"[4/6] {n} 路并发封账结果（齐发）：")
    for idx, code, payload, dt in seal_results:
        if code == 200:
            sn = ((payload or {}).get("seal") or {}).get("seal_no")
            print(f"    #{idx:02d} HTTP 200 WIN  seal_no={sn} {dt*1000:.0f}ms")
        else:
            print(f"    #{idx:02d} HTTP {code} { (payload or {}).get('code') } "
                  f"{str((payload or {}).get('error'))[:90]} {dt*1000:.0f}ms")

    # —— 联查核对账实 ——
    st, rec = http.request("GET", "/api/peakmean/reconcile")
    row = next((r for r in (rec.get("rows") or rec.get("items") or []) if r.get("rate_no") == rate_no), None)
    print("[5/6] 分布边与封账态联查核对账实：")
    if row is None:
        print(f"    [FATAL] reconcile 未找到 {rate_no}: {str(rec)[:300]}")
        return 2
    print_reconcile_row(row)

    # —— 检定待办：正式封账批必须进 signable（乙链路）——
    st, todo = http.request("GET", "/api/certs/todo")
    signable = {x.get("rate_no"): x for x in todo.get("signable", [])}
    blocked = {x.get("rate_no"): x for x in todo.get("blocked", [])}
    in_signable = rate_no in signable
    in_blocked = rate_no in blocked
    print(f"[6/6] 检定待办闸：signable={todo.get('summary', {}).get('signable')} "
          f"blocked={todo.get('summary', {}).get('blocked')}；本批 "
          f"{'在可签发清单' if in_signable else ('在阻断清单: ' + '；'.join(blocked.get(rate_no, {}).get('reasons', [])) if in_blocked else '未出现')}")

    cert_no = ""
    if args.issue_cert:
        cert_no = new_rate_no("CERT")
        st, cert = http.request("POST", "/api/certs/issue",
                               {"cert_no": cert_no, "rate_no": rate_no})
        if st == 200:
            c = cert.get("item") or {}
            print(f"    签发检定签：{c.get('cert_no')} seal_code={c.get('seal_code')} status={c.get('status')}")
        else:
            print(f"    [FAIL] 签发被拒 {st}: {cert}")

    db_counts = None
    if args.sqlite:
        db_path = Path(args.sqlite)
        if db_path.is_file():
            db_counts = sqlite_counts(db_path, rate_no)
            print(f"    SQLite 实账（{db_path}）：{db_counts}")
        else:
            print(f"    [warn] --sqlite 库不存在：{db_path}")

    # —— 判定 ——
    winner_nos = {((p or {}).get("seal") or {}).get("seal_no") for _, c, p, _ in wins}
    checks = {
        "钉边双请求均落地": edge_ok,
        "恰好一路封账成功(200)": len(wins) == 1,
        "败者全部 409 seal_conflict": all(c == 409 and (p or {}).get("code") == "seal_conflict"
                                         for _, c, p, _ in losers) and len(losers) == n - 1,
        "胜者封账号唯一": len(winner_nos) == 1 and None not in winner_nos,
        "联查账实一致无问题": bool(row.get("consistent")) and not row.get("issues"),
        "联查封账号=胜者": bool(row.get("seal")) and row["seal"].get("seal_no") in winner_nos,
        "走字态=已封": row.get("rate_status") == "已封",
        "检定待办可签发": in_signable and not in_blocked,
    }
    if db_counts is not None:
        checks["SQLite rate_seal 恰好 1 行"] = db_counts["rate_seal"] == 1
        checks["SQLite seal_snapshot 归档恰好 1 行"] = db_counts["archive_snapshot"] == 1
        checks["SQLite 走字态=已封"] = db_counts["status"] == "已封"
    if args.issue_cert:
        checks["检定签签发成功"] = bool(cert_no) and st == 200

    print("\n==== 核对判定 ====")
    all_ok = True
    for name, ok in checks.items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
        all_ok &= ok
    print(f"\n结论：{'PASS —— 同批双封只一路，峰值边/均值边与封账态同事务钉死，账实一致' if all_ok else 'FAIL —— 存在账实撕裂或空窗，见上方明细'}")
    return 0 if all_ok else 1


# ---------------------------------------------------------------- HTTP red
def cmd_red(args) -> int:
    http = Http(args.base, args.user, args.password)
    http.login()
    rate_no = args.rate_no or new_rate_no("RED")
    st, data = http.request("POST", "/api/rates", {
        "rate_no": rate_no, "bal_no": f"BAL-{rate_no.split('-', 1)[-1]}",
        "spd_s": 0.9, "status": "待走", "note": "wh_peakmean_race.py 红路径（缺均值）",
    })
    if st != 200:
        print(f"[FATAL] 建批失败 {st}: {data}")
        return 2
    print(f"[1/4] 建批：{rate_no}")

    st, edge = http.request("POST", "/api/peakmean/edges",
                            {"rate_no": rate_no, "edge_kind": "peak", "rows": PEAK_ROWS})
    print(f"[2/4] 只钉峰值边：HTTP {st} rows={(edge.get('edge') or {}).get('row_count')}")

    st, seal = http.request("POST", "/api/peakmean/seal", {"rate_no": rate_no})
    print(f"[3/4] 缺均值封账：HTTP {st} code={seal.get('code')} error={seal.get('error')}")
    rejected_http = st == 400 and seal.get("code") == "seal_rejected" and "均值" in str(seal.get("error"))

    st, b = http.request("GET", "/api/peakmean/bundle?rate_no=" + urllib.parse.quote(rate_no))
    rej = b.get("last_reject") or {}
    miss = []
    try:
        miss = json.loads(rej.get("missing_edges") or "[]")
    except Exception:
        pass
    seal_none = b.get("seal") is None
    rate_status = (b.get("rate") or {}).get("status")
    print(f"[4/4] 详情包：seal={b.get('seal')} 走字态={rate_status}")
    print(f"    拒因留档：{rej.get('reason')} | missing_edges={rej.get('missing_edges')} actor={rej.get('actor')}")

    st, rec = http.request("GET", "/api/peakmean/reconcile")
    row = next((r for r in (rec.get("rows") or []) if r.get("rate_no") == rate_no), {})
    print_reconcile_row(row)

    checks = {
        "封账口返回 400 seal_rejected 且点名均值": rejected_http,
        "正式封账档未落（bundle.seal is None）": seal_none,
        "走字态未被拨成已封（整笔回滚）": rate_status != "已封",
        "拒因已落 rate_seal_reject 且 missing=[mean]": "mean" in miss,
        "联查行标红不一致": row.get("consistent") is False and bool(row.get("issues")),
    }
    print("\n==== 红路径判定 ====")
    all_ok = True
    for name, ok in checks.items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
        all_ok &= ok
    print(f"\n结论：{'PASS —— 分布空窗封账被整笔拒绝，封账徽不亮、正式数不增、拒因可见' if all_ok else 'FAIL —— 红路径未按预期拦截'}")
    return 0 if all_ok else 1


# ---------------------------------------------------------------- reconcile
def cmd_reconcile(args) -> int:
    http = Http(args.base, args.user, args.password)
    http.login()
    st, rec = http.request("GET", "/api/peakmean/reconcile")
    if st != 200:
        print(f"[FATAL] reconcile HTTP {st}: {rec}")
        return 2
    if args.json:
        print(json.dumps(rec, ensure_ascii=False, indent=2))
        return 0
    s = rec.get("summary") or {}
    print(f"联查时间 {rec.get('reconciled_at')} ｜ 汇总：{json.dumps(s, ensure_ascii=False)}")
    rows = rec.get("rows") or []
    if args.rate:
        rows = [r for r in rows if r.get("rate_no") == args.rate]
    for r in rows:
        p, m = r.get("peak") or {}, r.get("mean") or {}
        badge = "正式封账 " + r["seal"]["seal_no"] if r.get("seal") else ("残封账" if r.get("rate_status") == "已封" else "未封账")
        lamp = lambda e: ("绿" if e.get("ok") else "红")
        print(f"  {r['rate_no']:24s} 态={r.get('rate_status'):<4} 峰值[{lamp(p)} {p.get('value')}/{p.get('row_count')}行] "
              f"均值[{lamp(m)} {m.get('value')}/{m.get('row_count')}行] {badge} "
              f"{'一致' if r.get('consistent') else '撕裂:' + '；'.join(r.get('issues') or [])}")
    bad = s.get("mismatch", 0)
    print(f"\n账实不符批次：{bad}（summary.mismatch）")
    if bad and not args.allow_mismatch:
        print("提示：存在账实不符批次；race/red 子命令会对指定批做硬判定。")
    return 0


# ---------------------------------------------------------------- direct
def cmd_direct(args) -> int:
    data_dir = Path(args.data) if args.data else Path(tempfile.mkdtemp(prefix="wh_race_direct_"))
    data_dir.mkdir(parents=True, exist_ok=True)
    os.environ["WATCHHAIR_DATA"] = str(data_dir)
    sys.path.insert(0, str(BACKEND_DIR))
    # 全新进程内导入；WATCHHAIR_DATA 已在 import db 前设置
    import db  # noqa: E402
    db.DATA = data_dir
    db.DB_PATH = data_dir / "watchhair.sqlite3"
    db.ensure_db()
    import auth  # noqa: E402
    auth.ensure_users()
    from services import rates_svc, peakmean_svc as pm  # noqa: E402

    rate_no = args.rate_no or new_rate_no("DRACE")
    rates_svc.create_item({
        "rate_no": rate_no, "bal_no": f"BAL-{rate_no.split('-', 1)[-1]}",
        "spd_s": 1.25, "status": "待走", "note": "wh_peakmean_race.py direct",
    }, "dispatcher")
    pm.upsert_edge(rate_no, "peak", rows=PEAK_ROWS, actor="dispatcher")
    pm.upsert_edge(rate_no, "mean", rows=MEAN_ROWS, actor="dispatcher")
    print(f"[direct] 临时库 {data_dir}；批次 {rate_no} 两边已钉；{args.sealers} 路线程齐发封账")

    n = max(2, args.sealers)
    barrier = threading.Barrier(n)
    results: list[tuple[str, str]] = []
    lock = threading.Lock()

    def worker(i: int):
        barrier.wait()
        try:
            out = pm.seal_batch(rate_no, actor="dispatcher")
            with lock:
                results.append(("ok", str(out["seal"].get("seal_no"))))
        except Exception as e:  # 领域异常
            with lock:
                results.append(("err", type(e).__name__ + ":" + str(e)[:120]))

    with ThreadPoolExecutor(max_workers=n) as ex:
        list(ex.map(worker, range(n)))

    wins = [r for r in results if r[0] == "ok"]
    errs = [r for r in results if r[0] == "err"]
    for i, (kind, info) in enumerate(results):
        print(f"  #{i:02d} {kind:3s} {info}")

    counts = sqlite_counts(data_dir / "watchhair.sqlite3", rate_no)
    rec = pm.reconcile()
    row = next(r for r in rec["rows"] if r["rate_no"] == rate_no)
    print_reconcile_row(row)
    print(f"SQLite 实账：{counts}")

    checks = {
        "恰好一路 seal_batch 成功": len(wins) == 1,
        "败者均为 SealConflict": all(name.startswith("SealConflict") for _, name in errs) and len(errs) == n - 1,
        "rate_seal 恰好 1 行": counts["rate_seal"] == 1,
        "seal_snapshot 归档恰好 1 行": counts["archive_snapshot"] == 1,
        "走字态=已封": counts["status"] == "已封",
        "联查一致": bool(row["consistent"]),
    }
    all_ok = True
    print("\n==== direct 判定 ====")
    for name, ok in checks.items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
        all_ok &= ok
    print(f"\n结论：{'PASS —— 进程内并发双封只一路，账实一致' if all_ok else 'FAIL'}")
    return 0 if all_ok else 1


# ---------------------------------------------------------------- main
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="watchhair-13 峰值/均值并发双请求与封账账实核对")
    sub = p.add_subparsers(dest="cmd")

    def add_httpCommon(sp):
        sp.add_argument("--base", default=DEFAULT_BASE, help=f"服务基址（默认 {DEFAULT_BASE}，也可用 WH_BASE）")
        sp.add_argument("--user", default=DEFAULT_USER)
        sp.add_argument("--password", default=DEFAULT_PASS)

    sp_race = sub.add_parser("race", help="建批+并发钉边+并发双封+联查（默认子命令）")
    add_httpCommon(sp_race)
    sp_race.add_argument("--sealers", type=int, default=8, help="并发封账路数（默认 8）")
    sp_race.add_argument("--rate-no", default="", help="复用指定 rate_no（须尚无封账）")
    sp_race.add_argument("--issue-cert", action="store_true", help="封账成功后再走 /api/certs/issue 签发")
    sp_race.add_argument("--sqlite", default="", help="可选：本地 sqlite 库路径做表级实账核对")
    sp_race.set_defaults(func=cmd_race)

    sp_red = sub.add_parser("red", help="缺均值红路径：封账必须 400 回滚并留拒因")
    add_httpCommon(sp_red)
    sp_red.add_argument("--rate-no", default="")
    sp_red.set_defaults(func=cmd_red)

    sp_rec = sub.add_parser("reconcile", help="分布边/封账态联查打印")
    add_httpCommon(sp_rec)
    sp_rec.add_argument("--rate", default="")
    sp_rec.add_argument("--json", action="store_true")
    sp_rec.add_argument("--allow-mismatch", action="store_true", help="存在账实不符也返回 0")
    sp_rec.set_defaults(func=cmd_reconcile)

    sp_dir = sub.add_parser("direct", help="不起 HTTP，进程内直连领域服务压测")
    sp_dir.add_argument("--sealers", type=int, default=8)
    sp_dir.add_argument("--data", default="", help="WATCHHAIR_DATA 目录（默认临时目录）")
    sp_dir.add_argument("--rate-no", default="")
    sp_dir.set_defaults(func=cmd_direct)
    return p


def main(argv=None) -> int:
    raw = list(sys.argv[1:] if argv is None else argv)
    known = {"race", "red", "reconcile", "direct", "-h", "--help"}
    # 未给子命令时默认走 race（允许直接传 race 的参数，如 --base/--sealers）
    if raw and raw[0] not in known:
        raw = ["race"] + raw
    elif not raw:
        raw = ["race"]
    parser = build_parser()
    args = parser.parse_args(raw)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
