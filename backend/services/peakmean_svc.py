# -*- coding: utf-8 -*-
"""钟表游丝校准台 · 孔泰走字封账：峰值边 / 均值边 × 封账态 绑定。

铁律（watchhair-13）：
1. 封账是一笔事务：rate_run 状态改写（->已封）+ 峰值边 + 均值边
   + 不可变分布归档快照 + 正式封账档，同生共死。缺任一边（无记录或零行）
   整笔回滚：封账态不落、rate_seal 不增、归档不写；拒因另落 rate_seal_reject
   供走字详情/联查读取。
2. 同批双封只一路：rate_seal.rate_no UNIQUE 硬约束 + BEGIN IMMEDIATE 内复核，
   并发抢写负方收到 SealConflict（HTTP 409），绝无两条正式档。
3. 检定链路只认正式封账内钉死的分布集合快照（rate_dist_archive /
   rate_seal.dist_snapshot），不认单独拨过去的「已封/已签发」完结态位；
   残封账（有态位无分布档）一律 CertDistributionEmpty 拒签。
4. 封账后分布边锁定；活日差只能追加进只读归档层（live_delta），不改钉死快照。
"""
from __future__ import annotations

import json
import secrets
import sqlite3
from typing import Any

from db import audit, connect, now_iso

EDGE_PEAK = "peak"   # 峰值边
EDGE_MEAN = "mean"   # 均值边
EDGE_KINDS = (EDGE_PEAK, EDGE_MEAN)
EDGE_LABEL = {EDGE_PEAK: "峰值边", EDGE_MEAN: "均值边"}

RATE_SEALED_STATUS = "已封"   # rate_run 封账态（policy.ALLOWED 已含）
SEAL_OFFICIAL_STATUS = "正式"  # rate_seal 正式档状态
ARCHIVE_SEAL_SNAPSHOT = "seal_snapshot"
ARCHIVE_LIVE_DELTA = "live_delta"


class PeakMeanError(ValueError):
    """峰值/均值封账链路业务错误基类。"""

    code = "peakmean_error"


class SealRejected(PeakMeanError):
    """缺边等封账前置不满足：整笔回滚后的业务拒因。"""

    code = "seal_rejected"

    def __init__(self, reason: str, missing: list[str] | None = None):
        super().__init__(reason)
        self.missing = list(missing or [])


class SealConflict(PeakMeanError):
    """同批重复/并发封账抢写：只允许一路。"""

    code = "seal_conflict"

    def __init__(self, reason: str, seal_no: str | None = None):
        super().__init__(reason)
        self.seal_no = seal_no


class SealLocked(PeakMeanError):
    """批次已正式封账，分布边已锁，禁止改写钉死档。"""

    code = "seal_locked"


class CertDistributionEmpty(PeakMeanError):
    """检定读到空分布集合（残封账/未封账）：禁止签发。"""

    code = "distribution_empty"


# ---------------------------------------------------------------------------
# 连接 / 通用读取
# ---------------------------------------------------------------------------

def _tx_conn() -> sqlite3.Connection:
    """显式事务连接：autocommit 关闭隐式事务，由调用方 BEGIN IMMEDIATE。"""
    conn = connect()
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None
    conn.execute("PRAGMA busy_timeout=8000")
    return conn


def _loads(payload: Any) -> dict[str, Any]:
    if isinstance(payload, dict):
        return payload
    try:
        return json.loads(payload or "{}")
    except Exception:
        return {}


def get_rate(rate_no: str) -> dict[str, Any] | None:
    with connect() as conn:
        r = conn.execute(
            "SELECT * FROM rate_run WHERE rate_no=? ORDER BY id DESC LIMIT 1", (rate_no,)
        ).fetchone()
    return dict(r) if r else None


def get_edge(rate_no: str, edge_kind: str) -> dict[str, Any] | None:
    with connect() as conn:
        r = conn.execute(
            "SELECT * FROM rate_dist_edge WHERE rate_no=? AND edge_kind=?",
            (rate_no, edge_kind),
        ).fetchone()
    return dict(r) if r else None


def get_seal_by_rate_no(rate_no: str) -> dict[str, Any] | None:
    with connect() as conn:
        r = conn.execute("SELECT * FROM rate_seal WHERE rate_no=?", (rate_no,)).fetchone()
    return dict(r) if r else None


def latest_reject(rate_no: str) -> dict[str, Any] | None:
    with connect() as conn:
        r = conn.execute(
            "SELECT * FROM rate_seal_reject WHERE rate_no=? ORDER BY id DESC LIMIT 1",
            (rate_no,),
        ).fetchone()
    return dict(r) if r else None


# ---------------------------------------------------------------------------
# 分布边：钉边 / 状态
# ---------------------------------------------------------------------------

def _aggregate(kind: str, values: list[float]) -> dict[str, Any]:
    vals = [float(v) for v in values]
    if not vals:
        return {"value": None, "count": 0, "mean": None, "max": None,
                "min": None, "abs_peak": None}
    mean = sum(vals) / len(vals)
    abs_peak = max(abs(v) for v in vals)
    # 峰值边钉峰值偏差（绝对值最大）；均值边钉算术平均
    primary = round(abs_peak, 6) if kind == EDGE_PEAK else round(mean, 6)
    return {
        "value": primary,
        "count": len(vals),
        "mean": round(mean, 6),
        "max": max(vals),
        "min": min(vals),
        "abs_peak": round(abs_peak, 6),
    }


def _edge_is_ok(edge: dict[str, Any] | sqlite3.Row | None) -> bool:
    if edge is None:
        return False
    row_count = int(edge["row_count"] or 0) if not isinstance(edge, dict) else int(edge.get("row_count") or 0)
    value = edge["edge_value"] if not isinstance(edge, dict) else edge.get("edge_value")
    return row_count > 0 and value is not None


def distribution_status(rate_no: str) -> dict[str, Any]:
    """峰值/均值两边的挂红/钉齐状态（读模型，不看 rate_run 完结态位）。"""
    edges_out: dict[str, Any] = {}
    missing: list[str] = []
    with connect() as conn:
        rows = {
            r["edge_kind"]: r
            for r in conn.execute(
                "SELECT * FROM rate_dist_edge WHERE rate_no=?", (rate_no,)
            ).fetchall()
        }
    for kind in EDGE_KINDS:
        row = rows.get(kind)
        present = row is not None
        row_count = int(row["row_count"] or 0) if present else 0
        value = row["edge_value"] if present else None
        ok = row_count > 0 and value is not None
        edges_out[kind] = {
            "kind": kind,
            "label": EDGE_LABEL[kind],
            "present": present,
            "row_count": row_count,
            "value": value,
            "status": (row["status"] if present else "未钉"),
            "ok": ok,
        }
        if not ok:
            missing.append(kind)
    return {
        "rate_no": rate_no,
        "edges": edges_out,
        "missing": missing,
        "complete": not missing,
    }


def upsert_edge(
    rate_no: str,
    edge_kind: str,
    rows: list[float] | None = None,
    value: float | None = None,
    actor: str = "system",
    note: str = "",
) -> dict[str, Any]:
    """钉/刷新一条分布边（峰值或均值）。

    rows 显式给空列表表示「零行边」（仍落 edge 记录但 gate 判空）；
    只给 value 时按单行钉值处理。已正式封账的批次锁边，禁止改写。
    """
    rate_no = str(rate_no or "").strip()
    edge_kind = str(edge_kind or "").strip()
    if not rate_no:
        raise ValueError("rate_no不能为空")
    if edge_kind not in EDGE_KINDS:
        raise ValueError(f"edge_kind 必须是 {EDGE_PEAK}/{EDGE_MEAN}")
    if get_rate(rate_no) is None:
        raise ValueError(f"走字批次不存在: {rate_no}")
    sealed = get_seal_by_rate_no(rate_no)
    if sealed is not None:
        raise SealLocked(
            f"{rate_no} 已正式封账（{sealed['seal_no']}），峰值/均值分布档已锁；"
            "活日差请走 live-delta 沉入只读归档层"
        )

    if rows is not None:
        try:
            values = [float(v) for v in rows]
        except (TypeError, ValueError) as e:
            raise ValueError("分布行必须全部是数值") from e
    elif value is not None:
        values = [float(value)]
    else:
        raise ValueError("分布边数据不能为空：提供 rows（可为空列表表示零行）或 value")

    agg = _aggregate(edge_kind, values)
    now = now_iso()
    conn = _tx_conn()
    edge_id = None
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "DELETE FROM rate_dist_row WHERE rate_no=? AND edge_kind=?",
            (rate_no, edge_kind),
        )
        cur = conn.execute(
            """
            INSERT INTO rate_dist_edge(
                rate_no, edge_kind, edge_value, row_count, payload,
                status, actor, note, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(rate_no, edge_kind) DO UPDATE SET
                edge_value=excluded.edge_value,
                row_count=excluded.row_count,
                payload=excluded.payload,
                status=excluded.status,
                actor=excluded.actor,
                note=excluded.note,
                updated_at=excluded.updated_at
            """,
            (
                rate_no, edge_kind, agg["value"], len(values),
                json.dumps(agg, ensure_ascii=False),
                "钉齐" if values else "挂红", actor or "system", note or "", now, now,
            ),
        )
        edge_id = int(cur.lastrowid)
        for seq, v in enumerate(values, start=1):
            conn.execute(
                "INSERT INTO rate_dist_row(rate_no, edge_kind, seq, value, note, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (rate_no, edge_kind, seq, v, note or "", now),
            )
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()

    audit("rate_dist_edge", edge_id or 0, "edge_upsert",
          f"{rate_no} {EDGE_LABEL[edge_kind]} 钉边 {len(values)} 行 value={agg['value']}",
          actor or "system")
    edge = get_edge(rate_no, edge_kind)
    if edge is None:  # 理论不可达
        raise PeakMeanError("钉边后读取失败")
    return edge


def record_live_delta(rate_no: str, edge_kind: str, rows: list[float] | None,
                      actor: str = "system") -> dict[str, Any]:
    """封账后的活日差：只追加进只读归档层，不改钉死分布档。"""
    rate_no = str(rate_no or "").strip()
    edge_kind = str(edge_kind or "").strip()
    if edge_kind not in EDGE_KINDS:
        raise ValueError(f"edge_kind 必须是 {EDGE_PEAK}/{EDGE_MEAN}")
    if get_rate(rate_no) is None:
        raise ValueError(f"走字批次不存在: {rate_no}")
    values = [float(v) for v in (rows or [])]
    now = now_iso()
    archive_no = "DELTA-" + secrets.token_hex(8)
    payload = {
        "rate_no": rate_no,
        "edge_kind": edge_kind,
        "edge_label": EDGE_LABEL[edge_kind],
        "rows": values,
        "recorded_at": now,
    }
    with connect() as conn:
        cur = conn.execute(
            "INSERT INTO rate_dist_archive(archive_no, rate_no, kind, payload, actor, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (archive_no, rate_no, ARCHIVE_LIVE_DELTA,
             json.dumps(payload, ensure_ascii=False), actor or "system", now),
        )
        conn.commit()
        archive_id = int(cur.lastrowid)
    audit("rate_dist_archive", archive_id, "live_delta",
          f"{rate_no} {EDGE_LABEL[edge_kind]} 活日差 {len(values)} 行沉入归档", actor or "system")
    return {"id": archive_id, "archive_no": archive_no,
            "kind": ARCHIVE_LIVE_DELTA, "payload": payload}


# ---------------------------------------------------------------------------
# 拒因留档
# ---------------------------------------------------------------------------

def _record_reject(rate_no: str, reason: str, missing: list[str], actor: str) -> int:
    now = now_iso()
    with connect() as conn:
        cur = conn.execute(
            "INSERT INTO rate_seal_reject(rate_no, reason, missing_edges, actor, created_at)"
            " VALUES (?, ?, ?, ?, ?)",
            (rate_no, reason, json.dumps(missing, ensure_ascii=False), actor or "system", now),
        )
        conn.commit()
        reject_id = int(cur.lastrowid)
    audit("rate_seal_reject", reject_id, "seal_reject", reason, actor or "system")
    return reject_id


def _missing_reason(rate_no: str, missing: list[str]) -> str:
    labels = "、".join(EDGE_LABEL[k] for k in missing)
    return (
        f"封账拒因：{rate_no} 峰值边与均值边未一起钉上（缺{labels}；"
        "每边须有非零测量行）。整笔封账回滚，封账正式不增，请在走字详情补钉后再封。"
    )


# ---------------------------------------------------------------------------
# 封账：状态改写 + 两边 + 快照 + 正式档 同事务
# ---------------------------------------------------------------------------

def _build_snapshot(rate_no: str, conn: sqlite3.Connection) -> dict[str, Any]:
    edge_rows = {
        r["edge_kind"]: r
        for r in conn.execute(
            "SELECT * FROM rate_dist_edge WHERE rate_no=?", (rate_no,)
        ).fetchall()
    }
    snapshot_edges: dict[str, Any] = {}
    for kind in EDGE_KINDS:
        erow = edge_rows.get(kind)
        detail = conn.execute(
            "SELECT value FROM rate_dist_row WHERE rate_no=? AND edge_kind=? ORDER BY seq",
            (rate_no, kind),
        ).fetchall()
        values = [float(r["value"]) for r in detail]
        agg = _aggregate(kind, values)
        snapshot_edges[kind] = {
            "kind": kind,
            "label": EDGE_LABEL[kind],
            "edge_id": int(erow["id"]) if erow else None,
            "value": agg["value"],
            "row_count": len(values),
            "rows": values,
            "aggregate": agg,
        }
    return {
        "schema": "watchhair-peakmean-v1",
        "rate_no": rate_no,
        "sealed_at": now_iso(),
        "edges": snapshot_edges,
    }


def _snapshot_complete(snap: dict[str, Any] | None) -> bool:
    if not isinstance(snap, dict):
        return False
    edges = snap.get("edges") or {}
    for kind in EDGE_KINDS:
        e = edges.get(kind) or {}
        if int(e.get("row_count") or 0) <= 0 or e.get("value") is None:
            return False
    return True


def seal_batch(rate_no: str, actor: str = "dispatcher",
               seal_no: str | None = None) -> dict[str, Any]:
    """对一个走字批执行封账（钉死峰值/均值边）。

    成功返回 {"seal": 正式封账行, "distribution": 边状态, "snapshot": 分布档}；
    缺边抛 SealRejected（已回滚并记拒因）；重复/并发抛 SealConflict。
    """
    rate_no = str(rate_no or "").strip()
    actor = actor or "system"
    if not rate_no:
        raise ValueError("rate_no不能为空")
    rate = get_rate(rate_no)
    if rate is None:
        raise ValueError(f"走字批次不存在: {rate_no}")

    seal_no = seal_no or f"SEAL-{rate_no}-{secrets.token_hex(4)}"
    conn = _tx_conn()
    seal_id: int | None = None
    snap: dict[str, Any] | None = None
    try:
        # 立即拿写锁：并发双封在此串行化，负方随后能读到正方略已提交的正式档
        conn.execute("BEGIN IMMEDIATE")

        existing = conn.execute(
            "SELECT * FROM rate_seal WHERE rate_no=?", (rate_no,)
        ).fetchone()
        if existing is not None:
            conn.rollback()
            raise SealConflict(
                f"同批双封只一路：{rate_no} 已有正式封账 {existing['seal_no']}",
                existing["seal_no"],
            )

        edge_rows = {
            r["edge_kind"]: r
            for r in conn.execute(
                "SELECT * FROM rate_dist_edge WHERE rate_no=?", (rate_no,)
            ).fetchall()
        }
        missing = [
            kind for kind in EDGE_KINDS
            if not _edge_is_ok(edge_rows.get(kind))
        ]
        if missing:
            reason = _missing_reason(rate_no, missing)
            conn.rollback()  # 封账事务内尚无任何正式写入，整笔回滚
            _record_reject(rate_no, reason, missing, actor)
            raise SealRejected(reason, missing=missing)

        snap = _build_snapshot(rate_no, conn)
        now = now_iso()
        archive_no = "ARCH-" + secrets.token_hex(8)
        payload = json.dumps(snap, ensure_ascii=False)

        cur = conn.execute(
            "INSERT INTO rate_dist_archive(archive_no, rate_no, kind, payload, actor, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (archive_no, rate_no, ARCHIVE_SEAL_SNAPSHOT, payload, actor, now),
        )
        cur = conn.execute(
            """
            INSERT INTO rate_seal(
                seal_no, rate_no, archive_no, status, dist_snapshot,
                edge_peak_value, edge_mean_value, peak_rows, mean_rows,
                reject_reason, actor, created_at, sealed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                seal_no, rate_no, archive_no, SEAL_OFFICIAL_STATUS, payload,
                snap["edges"][EDGE_PEAK]["value"],
                snap["edges"][EDGE_MEAN]["value"],
                snap["edges"][EDGE_PEAK]["row_count"],
                snap["edges"][EDGE_MEAN]["row_count"],
                None, actor, now, now,
            ),
        )
        seal_id = int(cur.lastrowid)

        # 状态改写与分布钉死同事务：不可能出现「态已封、边空窗」
        conn.execute(
            "UPDATE rate_run SET status=?, updated_at=? WHERE rate_no=?",
            (RATE_SEALED_STATUS, now, rate_no),
        )
        conn.commit()
    except sqlite3.IntegrityError as e:
        try:
            conn.rollback()
        except Exception:
            pass
        existing = get_seal_by_rate_no(rate_no)
        if existing is not None:
            raise SealConflict(
                f"同批双封抢写被唯一约束拦截：{rate_no} 已有正式封账 {existing['seal_no']}",
                existing["seal_no"],
            ) from e
        raise PeakMeanError(f"封账写入冲突: {e}") from e
    except SealRejected:
        raise
    except SealConflict:
        raise
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()

    audit(
        "rate_seal", seal_id or 0, "seal",
        f"封账正式 {rate_no} {seal_no}：峰值{snap['edges'][EDGE_PEAK]['row_count']}行/"
        f"均值{snap['edges'][EDGE_MEAN]['row_count']}行 同事务钉死",
        actor,
    )
    return {
        "seal": get_seal_by_rate_no(rate_no),
        "distribution": distribution_status(rate_no),
        "snapshot": snap,
    }


# ---------------------------------------------------------------------------
# 检定链路读档：只认正式封账的不可变分布集合
# ---------------------------------------------------------------------------

def read_sealed_distribution(rate_no: str) -> dict[str, Any]:
    """certs 签发闸调用：返回封账时钉死的分布集合快照。

    残封账（rate_run 态位已是已封但无 rate_seal/快照）与未封账一律拒。
    """
    rate_no = str(rate_no or "").strip()
    seal = get_seal_by_rate_no(rate_no)
    if seal is None:
        rate = get_rate(rate_no)
        if rate is None:
            raise CertDistributionEmpty(
                f"分布集合为空：走字批次不存在 {rate_no}，检定禁止签发"
            )
        if str(rate.get("status") or "") == RATE_SEALED_STATUS:
            raise CertDistributionEmpty(
                f"残封账：{rate_no} 只有「已封」完结态位，"
                "无正式封账与不可变分布档（峰值/均值集合空），检定不得签发"
            )
        st = distribution_status(rate_no)
        missing_labels = "、".join(EDGE_LABEL[k] for k in st["missing"]) or "峰值边/均值边"
        raise CertDistributionEmpty(
            f"分布集合为空：{rate_no} 尚未正式封账（缺{missing_labels}），检定禁止签发"
        )
    snap = _loads(seal.get("dist_snapshot"))
    if not _snapshot_complete(snap):
        raise CertDistributionEmpty(
            f"分布集合空窗：{rate_no} 正式封账 {seal['seal_no']} 快照缺峰值/均值边，检定禁止签发"
        )
    snap["seal_no"] = seal["seal_no"]
    snap["sealed_at"] = seal.get("sealed_at") or snap.get("sealed_at")
    return snap


# ---------------------------------------------------------------------------
# 联查读模型：分布边 × 封账态 账实核对 + 检定待办
# ---------------------------------------------------------------------------

def _seal_brief(seal: dict[str, Any]) -> dict[str, Any]:
    return {
        "seal_no": seal.get("seal_no"),
        "status": seal.get("status"),
        "archive_no": seal.get("archive_no"),
        "peak_value": seal.get("edge_peak_value"),
        "mean_value": seal.get("edge_mean_value"),
        "peak_rows": int(seal.get("peak_rows") or 0),
        "mean_rows": int(seal.get("mean_rows") or 0),
        "created_at": seal.get("created_at"),
        "sealed_at": seal.get("sealed_at"),
        "actor": seal.get("actor"),
    }


def joint_row(rate: dict[str, Any]) -> dict[str, Any]:
    """单批联查行：边状态、封账档、拒因、账实一致性与问题清单。"""
    rate_no = rate["rate_no"]
    dist = distribution_status(rate_no)
    seal = get_seal_by_rate_no(rate_no)
    reject = latest_reject(rate_no)
    rate_status = str(rate.get("status") or "")
    issues: list[str] = []

    if seal is None and rate_status == RATE_SEALED_STATUS:
        issues.append("残封账：走字态已拨「已封」但无正式封账档与不可变分布集合")
    if seal is not None:
        snap = _loads(seal.get("dist_snapshot"))
        if not _snapshot_complete(snap):
            issues.append(f"正式封账 {seal['seal_no']} 的分布快照缺峰值/均值边")
        if rate_status != RATE_SEALED_STATUS:
            issues.append(
                f"账实撕裂：封账档为正式（{seal['seal_no']}）但走字态为「{rate_status}」"
            )
    if not dist["complete"] and seal is None:
        missing_labels = "、".join(EDGE_LABEL[k] for k in dist["missing"])
        issues.append(f"分布空窗：缺{missing_labels}（未钉边或零行）")

    return {
        "rate_id": rate.get("id"),
        "rate_no": rate_no,
        "bal_no": rate.get("bal_no"),
        "spd_s": rate.get("spd_s"),
        "rate_status": rate_status,
        "peak": dist["edges"][EDGE_PEAK],
        "mean": dist["edges"][EDGE_MEAN],
        "distribution_complete": dist["complete"],
        "missing_edges": dist["missing"],
        "seal": _seal_brief(seal) if seal else None,
        "last_reject": reject,
        "consistent": not issues,
        "issues": issues,
    }


def _summarize(rows: list[dict[str, Any]]) -> dict[str, int]:
    return {
        "batches": len(rows),
        "sealed": sum(1 for r in rows if r["seal"] is not None),
        "distribution_complete": sum(1 for r in rows if r["distribution_complete"]),
        "incomplete": sum(1 for r in rows if not r["distribution_complete"]),
        "residual": sum(
            1 for r in rows
            if r["seal"] is None and r["rate_status"] == RATE_SEALED_STATUS
        ),
        "consistent": sum(1 for r in rows if r["consistent"]),
        "mismatch": sum(1 for r in rows if not r["consistent"]),
    }


def overview(limit: int = 500) -> dict[str, Any]:
    """封账看板：全部走字批的边/封账联查（列表 + 进度灯同源）。"""
    with connect() as conn:
        rates = conn.execute(
            "SELECT * FROM rate_run ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    items = [joint_row(dict(r)) for r in rates]
    return {
        "title": "峰值边/均值边 × 走字封账联查",
        "items": items,
        "summary": _summarize(items),
        "generated_at": now_iso(),
    }


def reconcile() -> dict[str, Any]:
    """分布边与封账态联查核对账实（rows/items 双键便于不同调用方）。"""
    ov = overview()
    return {
        "title": ov["title"],
        "rows": ov["items"],
        "items": ov["items"],
        "summary": ov["summary"],
        "reconciled_at": now_iso(),
    }


def cert_todo() -> dict[str, Any]:
    """检定待办：signable 只收正式封账且分布集合完整的批；其余进 blocked 带原因。"""
    ov = overview()
    signable: list[dict[str, Any]] = []
    blocked: list[dict[str, Any]] = []
    for r in ov["items"]:
        if r["seal"] is not None and r["distribution_complete"] \
                and r["rate_status"] == RATE_SEALED_STATUS:
            snap = read_sealed_distribution(r["rate_no"])
            signable.append({
                "rate_no": r["rate_no"],
                "rate_id": r["rate_id"],
                "bal_no": r.get("bal_no"),
                "seal_no": r["seal"]["seal_no"],
                "sealed_at": r["seal"].get("sealed_at") or r["seal"].get("created_at"),
                "distribution_set": {
                    EDGE_PEAK: {
                        "value": snap["edges"][EDGE_PEAK]["value"],
                        "row_count": snap["edges"][EDGE_PEAK]["row_count"],
                    },
                    EDGE_MEAN: {
                        "value": snap["edges"][EDGE_MEAN]["value"],
                        "row_count": snap["edges"][EDGE_MEAN]["row_count"],
                    },
                },
                "cert_ready": True,
            })
        else:
            reasons = list(r["issues"])
            if not reasons:
                reasons = ["分布未齐或尚未封账，检定待办暂不可签发"]
            blocked.append({
                "rate_no": r["rate_no"],
                "rate_id": r["rate_id"],
                "bal_no": r.get("bal_no"),
                "rate_status": r["rate_status"],
                "reasons": reasons,
                "distribution_complete": r["distribution_complete"],
                "has_seal": r["seal"] is not None,
                "last_reject": r.get("last_reject"),
            })
    return {
        "title": "出厂检定签 · 分布集合闸待办",
        "signable": signable,
        "blocked": blocked,
        "summary": {"signable": len(signable), "blocked": len(blocked)},
        "generated_at": now_iso(),
    }


def bundle(rate_no: str) -> dict[str, Any]:
    """走字详情 + 分布附页聚合包。"""
    rate_no = str(rate_no or "").strip()
    rate = get_rate(rate_no)
    if rate is None:
        raise ValueError(f"走字批次不存在: {rate_no}")
    with connect() as conn:
        detail_rows = {
            kind: [
                dict(x) for x in conn.execute(
                    "SELECT seq, value, note, created_at FROM rate_dist_row"
                    " WHERE rate_no=? AND edge_kind=? ORDER BY seq",
                    (rate_no, kind),
                ).fetchall()
            ]
            for kind in EDGE_KINDS
        }
        archives = [
            dict(x) for x in conn.execute(
                "SELECT archive_no, kind, actor, created_at FROM rate_dist_archive"
                " WHERE rate_no=? ORDER BY id",
                (rate_no,),
            ).fetchall()
        ]
    return {
        "rate_no": rate_no,
        "rate": rate,
        "distribution": distribution_status(rate_no),
        "rows": detail_rows,
        "seal": get_seal_by_rate_no(rate_no),
        "last_reject": latest_reject(rate_no),
        "archives": archives,
    }
