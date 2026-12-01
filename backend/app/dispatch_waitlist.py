"""额度候补：时段额度用尽后的排队、放行机会与单次兑现。

候补只在两个条件同时成立时建立：队列里确实有待领的投递，且该时段额度已经
用尽。主管追加额度时，最早登记的候补先获得一份放行机会；机会带截止时间，
一份机会最多兑现一次。机会逾期或交回后，尚未消费的那份额度顺延给下一位候
补，并记下实际接手人。时段停用只冻结新的登记与兑现，历史候补仍然可查。
"""
from __future__ import annotations

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

from app import dispatch_feature as dispatch
from app.store import store

router = APIRouter(prefix="/api/dispatch", tags=["额度候补"])

WAITING = "候补中"
OFFERED = "已放行"
CLAIMED = "已领取"
EXPIRED = "已逾期"
RETURNED = "已交回"
STOPPED = "已停止"

OPEN = "待领取"
REDEEMED = "已兑现"
OPP_EXPIRED = "已逾期"
OPP_RETURNED = "已交回"
OPP_STOPPED = "已停止"

OFFER_TTL = 60
NOTICE_KIND = "额度候补放行"

_TABLES = (
    "CREATE TABLE IF NOT EXISTS quota_windows ("
    "name TEXT PRIMARY KEY, quota INTEGER NOT NULL DEFAULT 0,"
    "consumed INTEGER NOT NULL DEFAULT 0, active INTEGER NOT NULL DEFAULT 1,"
    "created REAL NOT NULL)",
    "CREATE TABLE IF NOT EXISTS quota_waitlist ("
    "id INTEGER PRIMARY KEY, window TEXT NOT NULL, node TEXT NOT NULL,"
    "seq INTEGER NOT NULL, status TEXT NOT NULL, created REAL NOT NULL,"
    "updated REAL NOT NULL, delivery_id INTEGER, reason TEXT NOT NULL DEFAULT '')",
    "CREATE TABLE IF NOT EXISTS quota_opportunities ("
    "id INTEGER PRIMARY KEY, window TEXT NOT NULL, waitlist_id INTEGER NOT NULL,"
    "node TEXT NOT NULL, token TEXT UNIQUE NOT NULL, status TEXT NOT NULL,"
    "issued_at REAL NOT NULL, deadline REAL NOT NULL, closed_at REAL,"
    "delivery_id INTEGER, notice_id INTEGER, successor_id INTEGER)",
    "CREATE TABLE IF NOT EXISTS quota_claims ("
    "waitlist_id INTEGER NOT NULL, delivery_id INTEGER NOT NULL,"
    "claimed_at REAL NOT NULL, PRIMARY KEY (waitlist_id, delivery_id))",
    "CREATE TABLE IF NOT EXISTS quota_releases ("
    "window TEXT NOT NULL, event TEXT NOT NULL, origin TEXT NOT NULL DEFAULT '',"
    "amount INTEGER NOT NULL, received REAL NOT NULL,"
    " PRIMARY KEY (window, event))",
    "CREATE INDEX IF NOT EXISTS quota_waitlist_open"
    " ON quota_waitlist(window, status, seq)",
)


@contextmanager
def quota_database():
    """与投递队列共用数据库文件，额度判定与投递读取看到同一快照。

    放行机会与投递提醒在同一段事务逻辑里写入：队列事务成功提交后提醒才
    对外可见；若事务回滚，已登记的提醒会被撤销，不留孤立记录。
    """
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY,"
            " reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT,"
            " token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
        )
        for statement in _TABLES:
            conn.execute(statement)
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            write_notices(conn)
        except BaseException:
            conn.rollback()
            rollback_notices(conn)
            raise
        conn.commit()
    finally:
        conn.close()


def write_notices(conn) -> None:
    """在队列事务内为新机会登记投递提醒，并回写提醒编号。"""
    queued = conn.execute(
        "SELECT id,window,waitlist_id,node,token,issued_at"
        " FROM quota_opportunities WHERE notice_id IS NULL ORDER BY id"
    ).fetchall()
    if not queued:
        return
    with store.edit("notice"):
        rows = store.rows("notice")
        known = {
            str(item.get("登记编号")): item for item in rows
            if item.get("异常类别") == NOTICE_KIND
        }
        for row in queued:
            reference = f"WAIT-{row['waitlist_id']:04d}-{row['token'][:8]}"
            entry = known.get(reference)
            if entry is None:
                entry = {
                    "id": max((int(item.get("id", 0)) for item in rows), default=0) + 1,
                    "异常类别": NOTICE_KIND,
                    "接收岗位": row["node"],
                    "提醒时限": f"{row['issued_at'] + OFFER_TTL:.0f}",
                    "登记编号": reference,
                    "负责人": "调度值守",
                    "生效版本": row["window"],
                    "附注": (
                        f"{row['window']} 额度放行，候补 {row['waitlist_id']}，"
                        "凭机会 token 领取"
                    ),
                    "status": "待确认",
                    "pending": True,
                    "abnormal": False,
                    "window": row["window"],
                    "waitlist_id": row["waitlist_id"],
                    "token": row["token"],
                }
                rows.append(entry)
                known[reference] = entry
            conn.execute(
                "UPDATE quota_opportunities SET notice_id=? WHERE id=?",
                (int(entry["id"]), row["id"]),
            )


def rollback_notices(conn) -> None:
    """撤销本次事务里登记、但机会没有落库的提醒，避免孤立记录。"""
    try:
        tokens = {
            row["token"]
            for row in conn.execute("SELECT token FROM quota_opportunities")
        }
    except sqlite3.Error:
        return
    with store.edit("notice"):
        rows = store.rows("notice")
        removed = [
            item for item in rows
            if item.get("异常类别") == NOTICE_KIND
            and str(item.get("登记编号", "")).startswith("WAIT-")
            and item.get("token") not in tokens
        ]
        if removed:
            rows[:] = [item for item in rows if item not in removed]


def read_window(conn, name: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM quota_windows WHERE name=?", (name,)
    ).fetchone()


def ensure_window(conn, name: str, quota: int | None = None,
                  active: bool | None = None) -> sqlite3.Row:
    """读取时段额度；写入类入口在没有记录时才建档，保留已消费额度。"""
    row = read_window(conn, name)
    if row is None:
        conn.execute(
            "INSERT INTO quota_windows(name,quota,consumed,active,created)"
            " VALUES (?,?,0,?,?)",
            (name, quota or 0, 1 if active is not False else 0, time.time()),
        )
    elif quota is not None or active is not None:
        conn.execute(
            "UPDATE quota_windows SET quota=COALESCE(?,quota),"
            " active=COALESCE(?,active) WHERE name=?",
            (quota, None if active is None else int(active), name),
        )
    return read_window(conn, name)


def available_delivery(conn, now: float) -> sqlite3.Row | None:
    """队列里当前确实待领的投递：未完成且没有生效中的租约。"""
    return conn.execute(
        "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=?"
        " ORDER BY id LIMIT 1",
        (now,),
    ).fetchone()


def queue_state(conn, now: float) -> dict[str, Any]:
    """区分「没有来件」和「有来件但已被领走或额度不够」。"""
    pending = conn.execute(
        "SELECT COUNT(*) FROM deliveries WHERE done=0"
    ).fetchone()[0]
    available = conn.execute(
        "SELECT COUNT(*) FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=?",
        (now,),
    ).fetchone()[0]
    return dict(pending=pending, available=available, leased=pending - available)


def open_opportunities(conn, window: str):
    return conn.execute(
        "SELECT * FROM quota_opportunities WHERE window=? AND status=? ORDER BY id",
        (window, OPEN),
    ).fetchall()


def unused_quota(conn, window: str) -> int:
    """可再放行的额度 = 总额度 - 已消费 - 仍在有效期内、尚未兑现的机会。"""
    row = ensure_window(conn, window)
    held = conn.execute(
        "SELECT COUNT(*) FROM quota_opportunities WHERE window=? AND status=?",
        (window, OPEN),
    ).fetchone()[0]
    return max(0, row["quota"] - row["consumed"] - held)


def next_waiting(conn, window: str, exclude: int | None = None) -> sqlite3.Row | None:
    sql = "SELECT * FROM quota_waitlist WHERE window=? AND status=?"
    params: list[Any] = [window, WAITING]
    if exclude is not None:
        sql += " AND id<>?"
        params.append(exclude)
    sql += " ORDER BY seq, id LIMIT 1"
    return conn.execute(sql, params).fetchone()


def issue(conn, window: str, waitlist_entry: sqlite3.Row, now: float,
          successor_id: int | None = None) -> sqlite3.Row:
    """为一位候补发一份放行机会，并立即登记对应的投递提醒。"""
    token = uuid4().hex
    cursor = conn.execute(
        "INSERT INTO quota_opportunities"
        "(window,waitlist_id,node,token,status,issued_at,deadline,successor_id)"
        " VALUES (?,?,?,?,?,?,?,?)",
        (window, waitlist_entry["id"], waitlist_entry["node"], token, OPEN, now,
         now + OFFER_TTL, successor_id),
    )
    conn.execute(
        "UPDATE quota_waitlist SET status=?,updated=? WHERE id=?",
        (OFFERED, now, waitlist_entry["id"]),
    )
    write_notices(conn)
    return conn.execute(
        "SELECT * FROM quota_opportunities WHERE id=?", (cursor.lastrowid,)
    ).fetchone()


def promote(conn, window: str, now: float, exclude: int | None = None):
    """把尚未占用的额度按登记先后发放给仍在候补中的节点。

    返回第一份新发出的机会，方便调用方记录实际接手人。
    """
    first = None
    while unused_quota(conn, window) > 0:
        candidate = next_waiting(conn, window, exclude=exclude)
        if candidate is None:
            break
        held = issue(conn, window, candidate, now)
        first = first or held
        exclude = None
    return first


def expire_opportunities(conn, now: float) -> None:
    """关闭逾期机会，把释放出来的额度交给下一位候补并记录接手人。"""
    rows = conn.execute(
        "SELECT * FROM quota_opportunities WHERE status=? AND deadline<=?",
        (OPEN, now),
    ).fetchall()
    for row in rows:
        conn.execute(
            "UPDATE quota_opportunities SET status=?,closed_at=? WHERE id=?",
            (OPP_EXPIRED, now, row["id"]),
        )
        conn.execute(
            "UPDATE quota_waitlist SET status=?,updated=? WHERE id=? AND status=?",
            (EXPIRED, now, row["waitlist_id"], OFFERED),
        )
        successor = promote(conn, row["window"], now, exclude=row["waitlist_id"])
        if successor is not None:
            conn.execute(
                "UPDATE quota_opportunities SET successor_id=? WHERE id=?",
                (successor["waitlist_id"], row["id"]),
            )


def opportunity_view(row: sqlite3.Row, now: float) -> dict[str, Any]:
    status = row["status"]
    if status == OPEN and row["deadline"] <= now:
        status = OPP_EXPIRED
    return dict(
        id=row["id"],
        window=row["window"],
        node=row["node"],
        token=row["token"],
        status=status,
        issued_at=row["issued_at"],
        deadline=row["deadline"],
        delivery_id=row["delivery_id"],
        notice_id=row["notice_id"],
        successor_id=row["successor_id"],
    )


def waitlist_view(row: sqlite3.Row) -> dict[str, Any]:
    return dict(
        id=row["id"],
        window=row["window"],
        node=row["node"],
        seq=row["seq"],
        status=row["status"],
        created=row["created"],
        updated=row["updated"],
        delivery_id=row["delivery_id"],
        reason=row["reason"],
    )


def window_state(conn, window: str, now: float) -> dict[str, Any]:
    row = ensure_window(conn, window)
    waiting = conn.execute(
        "SELECT * FROM quota_waitlist WHERE window=? AND status IN (?,?)"
        " ORDER BY seq,id",
        (window, WAITING, OFFERED),
    ).fetchall()
    opportunities = conn.execute(
        "SELECT * FROM quota_opportunities WHERE window=? ORDER BY id", (window,)
    ).fetchall()
    releases = conn.execute(
        "SELECT event,origin,amount,received FROM quota_releases"
        " WHERE window=? ORDER BY received, event",
        (window,),
    ).fetchall()
    return dict(
        window=window,
        quota=row["quota"],
        consumed=row["consumed"],
        held=len(open_opportunities(conn, window)),
        available=unused_quota(conn, window),
        active=bool(row["active"]),
        queue=queue_state(conn, now),
        waiting=[waitlist_view(item) for item in waiting],
        opportunities=[opportunity_view(item, now) for item in opportunities],
        releases=[dict(record) for record in releases],
    )


class WindowQuota(BaseModel):
    model_config = ConfigDict(extra="forbid")
    quota: int = Field(ge=0)
    active: bool = True
    event: str | None = Field(default=None, max_length=100)


class WaitlistEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    window: str = Field(min_length=1, max_length=100, pattern=r"\S")
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    note: str | None = Field(default=None, max_length=500)


class RedeemPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    node: str | None = Field(default=None, max_length=100, pattern=r"\S")


class ReturnPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    node: str = Field(min_length=1, max_length=100, pattern=r"\S")
    reason: str | None = Field(default=None, max_length=500)


class ReleasePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event: str = Field(min_length=1, max_length=100, pattern=r"\S")
    amount: int = Field(default=1, ge=1)
    origin: str = Field(default="", max_length=100)


@router.put("/windows/{window}/quota")
def set_quota(window: str, payload: WindowQuota) -> dict[str, Any]:
    """主管设置或追加时段额度；新增额度按登记先后放给候补。

    额度的变化可以带事件编号：同一事件重复提交只入账一次，总额度保持幂等。
    """
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        row = read_window(conn, window)
        consumed = row["consumed"] if row else 0
        target = max(payload.quota, consumed)
        if payload.event and row is not None:
            recorded = conn.execute(
                "SELECT 1 FROM quota_releases WHERE window=? AND event=?",
                (window, payload.event),
            ).fetchone()
            if recorded is not None:
                target = row["quota"]
            elif target > row["quota"]:
                conn.execute(
                    "INSERT INTO quota_releases(window,event,origin,amount,received)"
                    " VALUES (?,?,?,?,?)",
                    (window, payload.event, "额度调整", target - row["quota"], now),
                )
        ensure_window(conn, window, quota=target, active=payload.active)
        if payload.active:
            promote(conn, window, now)
        return window_state(conn, window, now)


@router.get("/windows/{window}")
def get_window(window: str) -> dict[str, Any]:
    """额度与候补总览；时段停用后历史候补仍在这里可见。"""
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        if read_window(conn, window) is None:
            return dict(window=window, quota=0, consumed=0, held=0, available=0,
                        active=True, queue=queue_state(conn, now), waiting=[],
                        opportunities=[], releases=[])
        return window_state(conn, window, now)


@router.post("/windows/{window}/release")
def release_quota(window: str, payload: ReleasePayload) -> dict[str, Any]:
    """接收释放记录。

    额度只加到记录所指的时段：上一时段的释放即使迟到，也不会被当成当前
    时段的额度；同一释放事件重复到达只入账一次。
    """
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        row = read_window(conn, window)
        existed = conn.execute(
            "SELECT 1 FROM quota_releases WHERE window=? AND event=?",
            (window, payload.event),
        ).fetchone()
        if existed is None:
            conn.execute(
                "INSERT INTO quota_releases(window,event,origin,amount,received)"
                " VALUES (?,?,?,?,?)",
                (window, payload.event, payload.origin, payload.amount, now),
            )
            ensure_window(conn, window,
                          quota=(row["quota"] if row else 0) + payload.amount)
            if row is None or row["active"]:
                promote(conn, window, now)
            return dict(duplicate=False, late=bool(payload.origin) and payload.origin != window,
                        **window_state(conn, window, now))
        return dict(duplicate=True, late=False, **window_state(conn, window, now))


@router.post("/waitlist")
def register(item: WaitlistEntry) -> dict[str, Any]:
    """登记额度候补。

    只有队列里确实有待领投递、且该时段额度已经用尽时才受理；空队列或仍有
    额度时直接拒绝，不产生候补记录。
    """
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        row = read_window(conn, item.window)
        if row is not None and not row["active"]:
            raise HTTPException(409, "时段已停用，不能登记候补")
        if available_delivery(conn, now) is None:
            raise HTTPException(409, "队列没有待领投递，不建立候补")
        if row is not None and unused_quota(conn, item.window) > 0:
            raise HTTPException(409, "时段仍有可用额度，请直接领取")
        if conn.execute(
            "SELECT 1 FROM quota_waitlist WHERE window=? AND node=? AND status IN (?,?)",
            (item.window, item.node, WAITING, OFFERED),
        ).fetchone():
            raise HTTPException(409, "该节点已在该时段候补")
        ensure_window(conn, item.window)
        seq = conn.execute(
            "SELECT COALESCE(MAX(seq),0)+1 FROM quota_waitlist WHERE window=?",
            (item.window,),
        ).fetchone()[0]
        cursor = conn.execute(
            "INSERT INTO quota_waitlist(window,node,seq,status,created,updated,reason)"
            " VALUES (?,?,?,?,?,?,?)",
            (item.window, item.node, seq, WAITING, now, now, item.note or ""),
        )
        return waitlist_view(
            conn.execute(
                "SELECT * FROM quota_waitlist WHERE id=?", (cursor.lastrowid,)
            ).fetchone()
        )


@router.get("/waitlist")
def list_waitlist(
    window: str | None = Query(default=None),
    status: str | None = Query(default=None),
) -> list[dict[str, Any]]:
    """候补清单；任一值班节点都能看到谁在等候、谁已放行、谁已领取。"""
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        sql = "SELECT * FROM quota_waitlist"
        params: list[Any] = []
        if window:
            sql += " WHERE window=?"
            params.append(window)
        sql += " ORDER BY window,seq,id"
        rows = conn.execute(sql, params).fetchall()
        return [
            waitlist_view(row) for row in rows
            if not status or row["status"] == status
        ]


@router.get("/waitlist/{waitlist_id}")
def get_waitlist(waitlist_id: int) -> dict[str, Any]:
    """按编号查看候补及其机会续接情况，包括已经停用的时段。"""
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        row = conn.execute(
            "SELECT * FROM quota_waitlist WHERE id=?", (waitlist_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "候补记录不存在")
        opportunities = conn.execute(
            "SELECT * FROM quota_opportunities WHERE waitlist_id=? ORDER BY id",
            (waitlist_id,),
        ).fetchall()
        successor = None
        latest = conn.execute(
            "SELECT successor_id FROM quota_opportunities WHERE waitlist_id=?"
            " AND successor_id IS NOT NULL ORDER BY id DESC LIMIT 1",
            (waitlist_id,),
        ).fetchone()
        if latest:
            successor = conn.execute(
                "SELECT * FROM quota_waitlist WHERE id=?", (latest["successor_id"],)
            ).fetchone()
        return dict(
            entry=waitlist_view(row),
            opportunities=[opportunity_view(item, now) for item in opportunities],
            successor=waitlist_view(successor) if successor else None,
        )


@router.get("/opportunities")
def list_opportunities(
    window: str | None = Query(default=None),
    node: str | None = Query(default=None),
) -> list[dict[str, Any]]:
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        sql = "SELECT * FROM quota_opportunities"
        clauses, params = [], []
        if window:
            clauses.append("window=?")
            params.append(window)
        if node:
            clauses.append("node=?")
            params.append(node)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY id"
        return [opportunity_view(row, now) for row in conn.execute(sql, params)]


@router.get("/opportunities/{token}")
def get_opportunity(token: str) -> dict[str, Any]:
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        row = conn.execute(
            "SELECT * FROM quota_opportunities WHERE token=?", (token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "放行机会不存在")
        return opportunity_view(row, now)


@router.post("/opportunities/{token}/redeem")
def redeem(token: str, item: RedeemPayload) -> dict[str, Any]:
    """节点用有效机会领取一份投递；一份放行机会最多兑现一次。"""
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        row = conn.execute(
            "SELECT * FROM quota_opportunities WHERE token=?", (token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "放行机会不存在")
        if item.node and item.node != row["node"]:
            raise HTTPException(409, "该放行机会不属于此节点")
        if row["status"] != OPEN:
            raise HTTPException(409, f"放行机会{row['status']}，不能领取")
        window = ensure_window(conn, row["window"])
        if not window["active"]:
            raise HTTPException(409, "时段已停用，放行机会不可用")
        job = available_delivery(conn, now)
        if job is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        if conn.execute(
            "SELECT 1 FROM quota_claims WHERE waitlist_id=? AND delivery_id=?",
            (row["waitlist_id"], job["id"]),
        ).fetchone():
            raise HTTPException(409, "该投递已被同一候补领取")
        lease = dispatch.acquire(conn, row["node"], now)
        conn.execute(
            "UPDATE quota_opportunities SET status=?,closed_at=?,delivery_id=? WHERE id=?",
            (REDEEMED, now, lease["id"], row["id"]),
        )
        conn.execute(
            "UPDATE quota_waitlist SET status=?,updated=?,delivery_id=? WHERE id=?",
            (CLAIMED, now, lease["id"], row["waitlist_id"]),
        )
        conn.execute(
            "UPDATE quota_windows SET consumed=consumed+1 WHERE name=?", (row["window"],)
        )
        conn.execute(
            "INSERT INTO quota_claims(waitlist_id,delivery_id,claimed_at) VALUES (?,?,?)",
            (row["waitlist_id"], lease["id"], now),
        )
        return dict(
            opportunity=opportunity_view(
                conn.execute(
                    "SELECT * FROM quota_opportunities WHERE id=?", (row["id"],)
                ).fetchone(),
                now,
            ),
            lease=lease,
            waitlist=waitlist_view(
                conn.execute(
                    "SELECT * FROM quota_waitlist WHERE id=?", (row["waitlist_id"],)
                ).fetchone()
            ),
        )


@router.post("/opportunities/{token}/return")
def return_opportunity(token: str, item: ReturnPayload) -> dict[str, Any]:
    """交回尚未兑现的机会；额度顺延给下一位候补并记录实际接手人。"""
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        row = conn.execute(
            "SELECT * FROM quota_opportunities WHERE token=?", (token,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "放行机会不存在")
        if item.node != row["node"]:
            raise HTTPException(409, "只有获得放行的节点可以交回")
        if row["status"] != OPEN:
            raise HTTPException(409, f"放行机会{row['status']}，不能交回")
        conn.execute(
            "UPDATE quota_opportunities SET status=?,closed_at=? WHERE id=?",
            (OPP_RETURNED, now, row["id"]),
        )
        conn.execute(
            "UPDATE quota_waitlist SET status=?,updated=?,reason=? WHERE id=?",
            (RETURNED, now, item.reason or "", row["waitlist_id"]),
        )
        successor = next_waiting(conn, row["window"], exclude=row["waitlist_id"])
        handle = None
        if successor is not None:
            handle = issue(conn, row["window"], successor, now,
                           successor_id=successor["id"])
            conn.execute(
                "UPDATE quota_opportunities SET successor_id=? WHERE id=?",
                (successor["id"], row["id"]),
            )
        return dict(
            opportunity=opportunity_view(
                conn.execute(
                    "SELECT * FROM quota_opportunities WHERE id=?", (row["id"],)
                ).fetchone(),
                now,
            ),
            successor=waitlist_view(successor) if successor else None,
            successor_opportunity=opportunity_view(handle, now) if handle else None,
        )


@router.post("/windows/{window}/stop")
def stop_window(window: str) -> dict[str, Any]:
    """停用时段：关闭未兑现机会，不再放行；历史候补只读可查。"""
    with quota_database() as conn:
        now = time.time()
        expire_opportunities(conn, now)
        ensure_window(conn, window, active=False)
        conn.execute(
            "UPDATE quota_opportunities SET status=?,closed_at=? WHERE window=? AND status=?",
            (OPP_STOPPED, now, window, OPEN),
        )
        conn.execute(
            "UPDATE quota_waitlist SET status=?,updated=? WHERE window=? AND status IN (?,?)",
            (STOPPED, now, window, WAITING, OFFERED),
        )
        return window_state(conn, window, now)
