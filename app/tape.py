"""磁带卷模拟层。

每卷是本地 ``volumes/<id>.tape`` 只追加文件：
- 容量上限 = ``capacity_bytes``，按文件实际大小核算占用（故障残片也占容量）；
- 所有写入都以 ``ab`` 追加，并 fsync，模拟磁带顺序写；
- 可预设 ``fault_at_offset``：当某次写入跨越该绝对偏移时，只持久化到达
  故障点之前的字节（残片），随后卷状态变为 failed（只读），故障点之后的
  字节不落盘。残片写入同样计入 write_count / 占用。
"""

from __future__ import annotations

import hashlib
import os
import secrets
import sqlite3
from dataclasses import dataclass
from typing import Any

from . import db
from .errors import APIError, BadRequestError, ConflictError, NotFoundError


@dataclass
class AppendResult:
    volume: sqlite3.Row
    offset: int          # 本次写入在卷文件中的起始偏移
    length: int          # 实际持久化字节数（故障时为残片长度）
    sha256: str          # 实际持久化字节的摘要
    faulted: bool        # 本次写入是否触发了定点故障
    fault_at: int | None


# --------------------------------------------------------------------------- #
# 查询与序列化
# --------------------------------------------------------------------------- #

def get_volume_row(volume_id: str) -> sqlite3.Row:
    with db.connect() as conn:
        row = conn.execute(
            "SELECT * FROM volumes WHERE id = ?", (volume_id,)
        ).fetchone()
    if row is None:
        raise NotFoundError("卷", volume_id)
    return row


def list_volume_rows() -> list[sqlite3.Row]:
    with db.connect() as conn:
        return list(
            conn.execute("SELECT * FROM volumes ORDER BY created_at, rowid").fetchall()
        )


def actual_used_bytes(rel_path: str) -> int:
    """卷文件的真实占用（字节）。文件缺失视为 0。"""
    path = db.tape_path(rel_path)
    try:
        return os.path.getsize(path)
    except FileNotFoundError:
        return 0


def derive_state(row: sqlite3.Row) -> str:
    """对外展示的卷状态：failed（故障只读）/ full（写满）/ writable。"""
    if row["fault_triggered"] or row["status"] == "failed":
        return "failed"
    if actual_used_bytes(row["rel_path"]) >= row["capacity_bytes"]:
        return "full"
    return "writable"


def volume_stats(row: sqlite3.Row) -> dict[str, Any]:
    used = actual_used_bytes(row["rel_path"])
    state = derive_state(row)
    return {
        "id": row["id"],
        "name": row["name"],
        "capacity_bytes": row["capacity_bytes"],
        "used_bytes": used,
        "free_bytes": max(0, row["capacity_bytes"] - used),
        "state": state,
        "read_only": state == "failed",
        "fault_at_offset": row["fault_at_offset"],
        "fault_triggered": bool(row["fault_triggered"]),
        "fault_message": row["fault_message"],
        "write_count": row["write_count"],
        "append_bytes": row["append_bytes"],
        "continued_bytes": row["continued_bytes"],
        "path": row["rel_path"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def list_volume_stats() -> list[dict[str, Any]]:
    return [volume_stats(r) for r in list_volume_rows()]


# --------------------------------------------------------------------------- #
# 卷管理
# --------------------------------------------------------------------------- #

def create_volume(
    capacity_bytes: int,
    name: str | None = None,
    fault_at_offset: int | None = None,
) -> dict[str, Any]:
    if capacity_bytes < 1:
        raise BadRequestError("INVALID_CAPACITY", "capacity_bytes 必须大于 0")
    if fault_at_offset is not None and not (0 <= fault_at_offset <= capacity_bytes):
        raise BadRequestError(
            "INVALID_FAULT_OFFSET",
            f"fault_at_offset 必须在 [0, {capacity_bytes}] 区间内",
        )

    volume_id = "vol_" + secrets.token_hex(4)
    if not name or not name.strip():
        name = volume_id
    name = name.strip()[:128]

    rel_path = f"volumes/{volume_id}.tape"
    tape_file = db.tape_path(rel_path)
    tape_file.parent.mkdir(parents=True, exist_ok=True)
    # 创建空带（空文件）。
    tape_file.touch(exist_ok=True)

    ts = db.now_iso()
    try:
        with db.connect() as conn:
            conn.execute(
                """
                INSERT INTO volumes
                    (id, name, capacity_bytes, rel_path, status,
                     fault_at_offset, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'active', ?, ?, ?)
                """,
                (volume_id, name, capacity_bytes, rel_path, fault_at_offset, ts, ts),
            )
            row = conn.execute(
                "SELECT * FROM volumes WHERE id = ?", (volume_id,)
            ).fetchone()
    except sqlite3.IntegrityError as exc:
        raise ConflictError("VOLUME_NAME_DUPLICATE", f"卷名已存在: {name}") from exc

    return volume_stats(row)


def set_fault(volume_id: str, fail_at_offset: int) -> dict[str, Any]:
    row = get_volume_row(volume_id)
    if row["fault_triggered"] or row["status"] == "failed":
        raise ConflictError(
            "VOLUME_READ_ONLY",
            f"卷 {volume_id} 已发生故障并转为只读，不能再设置故障点；请补入空带",
        )
    if fail_at_offset < 0 or fail_at_offset > row["capacity_bytes"]:
        raise BadRequestError(
            "INVALID_FAULT_OFFSET",
            f"故障偏移必须在 [0, {row['capacity_bytes']}] 区间内",
        )
    used = actual_used_bytes(row["rel_path"])
    if fail_at_offset < used:
        raise BadRequestError(
            "FAULT_OFFSET_IN_PAST",
            f"故障偏移 {fail_at_offset} 已小于当前实际占用 {used}，"
            "故障点必须是尚未写到的位置",
        )

    ts = db.now_iso()
    with db.connect() as conn:
        conn.execute(
            "UPDATE volumes SET fault_at_offset = ?, updated_at = ? WHERE id = ?",
            (fail_at_offset, ts, volume_id),
        )
        row = conn.execute(
            "SELECT * FROM volumes WHERE id = ?", (volume_id,)
        ).fetchone()
    return volume_stats(row)


# --------------------------------------------------------------------------- #
# 选卷与写入
# --------------------------------------------------------------------------- #

def pick_writable_volume(length: int) -> sqlite3.Row | None:
    """按建卷顺序选第一块仍能放下本次 chunk 的可写卷。

    预设故障点不影响选卷——故障本来就应在写入途中触发；只有容量放不下时才
    顺延到下一卷。
    """
    for row in list_volume_rows():
        if row["fault_triggered"] or row["status"] == "failed":
            continue
        used = actual_used_bytes(row["rel_path"])
        if used + length <= row["capacity_bytes"]:
            return row
    return None


def append_chunk(
    volume: sqlite3.Row,
    data: bytes,
    *,
    continuation: bool,
) -> AppendResult:
    """向卷追加一个完整 chunk（或故障时的残片），并更新卷统计。

    调用方需持有归档级串行锁；本函数只负责单卷写入与记账。
    """
    volume_id = volume["id"]
    if volume["fault_triggered"] or volume["status"] == "failed":
        raise ConflictError(
            "VOLUME_READ_ONLY", f"卷 {volume_id} 已故障只读，拒绝写入"
        )

    path = db.tape_path(volume["rel_path"])
    pos = os.path.getsize(path) if path.exists() else 0
    total = len(data)
    capacity = volume["capacity_bytes"]
    if pos + total > capacity:
        # 理论上 pick_writable_volume 已过滤；兜底防止越界写。
        raise ConflictError(
            "VOLUME_CAPACITY_EXCEEDED",
            f"卷 {volume_id} 剩余容量不足：offset={pos}, len={total}, cap={capacity}",
        )

    fail_at: int | None = volume["fault_at_offset"]
    written = total
    faulted = False
    if fail_at is not None:
        if pos >= fail_at:
            # 故障点恰好在当前 EOF：本次写入立即故障，落盘 0 字节残片。
            written = 0
            faulted = True
        elif pos + total >= fail_at:
            # 写入跨越故障点：仅故障点之前的字节成为持久残片。
            written = fail_at - pos
            faulted = True

    payload = data[:written]
    if payload:
        with open(path, "ab") as tape:
            tape.write(payload)
            tape.flush()
            os.fsync(tape.fileno())

    # 读回校验：确认落盘字节与本次持久化的字节完全一致，
    # 此后该片段的 sha256 才作为“已验片段”的依据。
    with open(path, "rb") as reader:
        reader.seek(pos)
        on_disk = reader.read(written)
    if on_disk != payload:
        raise APIError(
            500,
            "TAPE_WRITE_VERIFY_FAILED",
            f"卷 {volume_id} 偏移 {pos} 写入读回校验失败",
        )

    digest = hashlib.sha256(payload).hexdigest()
    ts = db.now_iso()
    cont_bytes = written if continuation else 0

    with db.connect() as conn:
        if faulted:
            message = (
                f"模拟故障：写入到达指定位置 {fail_at} 字节时磁带故障，"
                f"本次持久化残片 {written} 字节，卷已转为只读"
            )
            conn.execute(
                """
                UPDATE volumes
                   SET status = 'failed',
                       fault_triggered = 1,
                       fault_message = ?,
                       write_count = write_count + 1,
                       append_bytes = append_bytes + ?,
                       continued_bytes = continued_bytes + ?,
                       updated_at = ?
                 WHERE id = ?
                """,
                (message, written, cont_bytes, ts, volume_id),
            )
        else:
            conn.execute(
                """
                UPDATE volumes
                   SET write_count = write_count + 1,
                       append_bytes = append_bytes + ?,
                       continued_bytes = continued_bytes + ?,
                       updated_at = ?
                 WHERE id = ?
                """,
                (written, cont_bytes, ts, volume_id),
            )
        updated = conn.execute(
            "SELECT * FROM volumes WHERE id = ?", (volume_id,)
        ).fetchone()

    return AppendResult(
        volume=updated,
        offset=pos,
        length=written,
        sha256=digest,
        faulted=faulted,
        fault_at=fail_at,
    )
