# -*- coding: utf-8 -*-
from __future__ import annotations
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

DATA = Path(os.environ.get("WATCHHAIR_DATA") or "/data")
DB_PATH = DATA / "watchhair.sqlite3"

SCHEMA = """
CREATE TABLE IF NOT EXISTS movement_in(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  move_no TEXT NOT NULL,
  caliber TEXT NOT NULL,
  qty REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS hairspring_pick(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  hair_no TEXT NOT NULL,
  move_no TEXT NOT NULL,
  spring_code TEXT NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS balance_fit(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  bal_no TEXT NOT NULL,
  hair_no TEXT NOT NULL,
  amp_deg REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS isochron_test(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  iso_no TEXT NOT NULL,
  bal_no TEXT NOT NULL,
  delta_s REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS position_test(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  pos_no TEXT NOT NULL,
  bal_no TEXT NOT NULL,
  pos_delta REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS temp_comp(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  temp_no TEXT NOT NULL,
  bal_no TEXT NOT NULL,
  comp_ppm REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS rate_run(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  rate_no TEXT NOT NULL,
  bal_no TEXT NOT NULL,
  spd_s REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS final_cert(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  cert_no TEXT NOT NULL,
  rate_no TEXT NOT NULL,
  seal_code TEXT NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  username TEXT UNIQUE NOT NULL,
  password TEXT NOT NULL,
  role TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS audit_log(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  table_name TEXT, row_id INTEGER, action TEXT, detail TEXT, actor TEXT, created_at TEXT
);
-- watchhair-13 · 峰值边/均值边分布档与封账绑定
-- 分布边：每批(rate_no)每边(peak/mean)一行钉边记录，row_count=0 即零行空窗
CREATE TABLE IF NOT EXISTS rate_dist_edge(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  rate_no TEXT NOT NULL,
  edge_kind TEXT NOT NULL,
  edge_value REAL,
  row_count INTEGER NOT NULL DEFAULT 0,
  payload TEXT,
  status TEXT NOT NULL DEFAULT '挂红',
  actor TEXT,
  note TEXT,
  created_at TEXT,
  updated_at TEXT,
  UNIQUE(rate_no, edge_kind)
);
-- 分布边明细行（峰值边/均值边各自的测量行）
CREATE TABLE IF NOT EXISTS rate_dist_row(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  rate_no TEXT NOT NULL,
  edge_kind TEXT NOT NULL,
  seq INTEGER NOT NULL,
  value REAL NOT NULL,
  note TEXT,
  created_at TEXT
);
-- 不可变分布归档层：封账快照(seal_snapshot) 与 封账后活日差(live_delta) 只追加
CREATE TABLE IF NOT EXISTS rate_dist_archive(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  archive_no TEXT NOT NULL UNIQUE,
  rate_no TEXT NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  actor TEXT,
  created_at TEXT
);
-- 正式封账档：同批 rate_no 唯一，双封抢写由 UNIQUE + BEGIN IMMEDIATE 兜底只一路
CREATE TABLE IF NOT EXISTS rate_seal(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  seal_no TEXT NOT NULL UNIQUE,
  rate_no TEXT NOT NULL UNIQUE,
  archive_no TEXT,
  status TEXT NOT NULL,
  dist_snapshot TEXT NOT NULL,
  edge_peak_value REAL,
  edge_mean_value REAL,
  peak_rows INTEGER NOT NULL DEFAULT 0,
  mean_rows INTEGER NOT NULL DEFAULT 0,
  reject_reason TEXT,
  actor TEXT,
  created_at TEXT,
  sealed_at TEXT
);
-- 封账拒因档：缺边整笔回滚后留痕，供走字详情/联查读取（不属正式封账）
CREATE TABLE IF NOT EXISTS rate_seal_reject(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  rate_no TEXT NOT NULL,
  reason TEXT NOT NULL,
  missing_edges TEXT NOT NULL,
  actor TEXT,
  created_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_rate_dist_row_rate ON rate_dist_row(rate_no, edge_kind);
CREATE INDEX IF NOT EXISTS idx_rate_seal_reject_rate ON rate_seal_reject(rate_no, id);
CREATE INDEX IF NOT EXISTS idx_rate_dist_archive_rate ON rate_dist_archive(rate_no, kind);
"""


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def connect() -> sqlite3.Connection:
    DATA.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    # 并发封账抢写时让锁等待在超时内重试，而不是立刻 SQLITE_BUSY
    conn.execute("PRAGMA busy_timeout=8000")
    # 实验室台架：NORMAL 在 WAL 下安全且显著降低逐提交 fsync 开销
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def ensure_db() -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    conn = connect()
    try:
        # WAL 提升双封并发读写；journal_mode 是库级持久属性
        conn.execute("PRAGMA journal_mode=WAL")
        # 全部 DDL 包进一个事务：新库只产生一次提交/fsync
        conn.executescript("BEGIN IMMEDIATE;\n" + SCHEMA + "\nCOMMIT;")
        conn.commit()
    finally:
        conn.close()


def audit(table: str, row_id: int, action: str, detail: str, actor: str) -> None:
    with connect() as conn:
        conn.execute(
            "INSERT INTO audit_log(table_name, row_id, action, detail, actor, created_at) VALUES (?,?,?,?,?,?)",
            (table, row_id, action, detail, actor, now_iso()),
        )
        conn.commit()
