# -*- coding: utf-8 -*-
"""watchhair-13 · 峰值边/均值边 × 封账绑定 测试支撑。

提供 wh_world 夹具：每个测试拿到独立的 WATCHHAIR_DATA 目录，
后端模块通过 db 模块全局的 DB_PATH 重定向到该目录（无需重启进程）。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1] / "backend"
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))


class WhWorld:
    """单测世界：独立 sqlite、服务层句柄、HTTP 句柄、登录令牌。"""

    def __init__(self, data_dir: Path):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        import os
        os.environ["WATCHHAIR_DATA"] = str(self.data_dir)

        import db
        # 重定向 db 全局路径；所有 services 里 `from db import connect`
        # 持有的 connect 函数其 __globals__ 就是 db 模块字典，会读到新路径。
        db.DATA = self.data_dir
        db.DB_PATH = self.data_dir / "watchhair.sqlite3"
        self.db = db
        db.ensure_db()

        import auth
        auth.ensure_users()
        self.auth = auth

        from services import peakmean_svc as pm
        from services import rates_svc as rates
        from services import certs_svc as certs
        from services import hair_gate
        import http_core
        self.pm = pm
        self.rates = rates
        self.certs = certs
        self.hair_gate = hair_gate
        self.http = http_core
        self._token = None

    # ---- 身份 / HTTP ----
    def token(self, username: str = "dispatcher", password: str = "watchhair") -> str:
        tok = self.auth.login(username, password)
        assert tok, "登录失败"
        self._token = tok
        return tok

    def call(self, method: str, path: str, body=None, token: str | None = None):
        tok = token if token is not None else self._token
        headers = {"X-Watchhair-Token": tok} if tok else {}
        cookies = {"watchhair_session": tok} if tok else {}
        st, raw, ct, _set_c, _del_c, _redir = self.http.handle(
            method, path, body if body is not None else {}, cookies, headers
        )
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            data = {"_raw": raw.decode("utf-8", "replace")}
        return st, data

    # ---- 业务夹具 ----
    def make_rate(self, rate_no: str, status: str = "待走", spd_s: float = 1.25,
                   bal_no: str | None = None, note: str = "wh-fixture") -> dict:
        return self.rates.create_item({
            "rate_no": rate_no,
            "bal_no": bal_no or ("BAL-" + rate_no),
            "spd_s": spd_s,
            "status": status,
            "note": note,
        }, "dispatcher")

    def add_edge(self, rate_no: str, kind: str, rows=None, value=None,
                 actor: str = "dispatcher"):
        return self.pm.upsert_edge(rate_no, kind, rows=rows, value=value, actor=actor)

    def seal(self, rate_no: str, actor: str = "dispatcher", seal_no: str | None = None):
        return self.pm.seal_batch(rate_no, actor=actor, seal_no=seal_no)

    # ---- 联查 / 裸 SQL（模拟残封账等撕裂态）----
    def count(self, table: str, where: str = "1=1", args=()) -> int:
        with self.db.connect() as conn:
            return int(conn.execute(f"SELECT COUNT(*) AS c FROM {table} WHERE {where}", args).fetchone()["c"])

    def exec_sql(self, sql: str, args=()) -> None:
        conn = self.db.connect()
        try:
            conn.execute(sql, args)
            conn.commit()
        finally:
            conn.close()

    def fetchone(self, sql: str, args=()):
        with self.db.connect() as conn:
            r = conn.execute(sql, args).fetchone()
            return dict(r) if r else None


@pytest.fixture()
def wh_world(tmp_path) -> WhWorld:
    return WhWorld(tmp_path / "whdb")
