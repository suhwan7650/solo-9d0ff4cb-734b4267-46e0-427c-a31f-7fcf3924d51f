"""SQLite 持久层。

三张表：
- volumes：模拟磁带卷。每卷对应 data/volumes/<id>.tape 一个只追加文件，
  capacity_bytes 是磁带容量；fault_at_offset 是预设的故障偏移（卷文件内绝对偏移）。
- archives：归档号对应的整份文件记录（大小、整份 SHA-256、状态、已连续验过的分片序号）。
- segments：归档分片在某卷上的落盘记录。一个逻辑 chunk 每次尝试一行；
  status='complete' 表示完整写入且片段摘要已核对，可在续写时复用；
  status='partial' 是故障时留下的残片，占容量但不参与还原。

批次归属：
- volumes.batch_no 是卷的归属批号；NULL 表示尚未被任何批占用的共用空带。
  一卷一旦写入过字节，其归属批号就不再改变；空卷的预留会在服务重启时释放。
- archives.batch_no 是该归档所属的交接批；续写必须沿用原批。
  旧库升级时，已有字节的旧卷和全部旧归档都补记为默认批（ARCHIVE_DEFAULT_BATCH）。

服务重启后 SQLite 与磁带文件都在 ARCHIVE_DATA_DIR 中，状态自然延续。
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from .config import settings

SCHEMA = """
CREATE TABLE IF NOT EXISTS volumes (
    id                TEXT PRIMARY KEY,
    name              TEXT NOT NULL UNIQUE,
    capacity_bytes    INTEGER NOT NULL CHECK (capacity_bytes > 0),
    rel_path          TEXT NOT NULL,
    status            TEXT NOT NULL DEFAULT 'active',   -- active | failed
    batch_no          TEXT,                             -- 归属批号；NULL=共用空带
    fault_at_offset   INTEGER,                          -- 卷文件内绝对偏移
    fault_triggered   INTEGER NOT NULL DEFAULT 0,
    fault_message     TEXT,
    write_count       INTEGER NOT NULL DEFAULT 0,       -- 写盘（append）次数
    append_bytes      INTEGER NOT NULL DEFAULT 0,       -- 累计追加字节
    continued_bytes   INTEGER NOT NULL DEFAULT 0,       -- 续写请求中追加的字节
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS archives (
    archive_no        TEXT PRIMARY KEY,
    filename          TEXT NOT NULL,
    size_bytes        INTEGER NOT NULL,
    sha256            TEXT NOT NULL,
    chunk_size        INTEGER NOT NULL,
    batch_no          TEXT NOT NULL,                    -- 所属交接批（续写必须沿用）
    status            TEXT NOT NULL,                    -- paused | completed
    verified_seq      INTEGER NOT NULL DEFAULT 0,       -- 已连续完整验证的 chunk 数
    reused_segments   INTEGER NOT NULL DEFAULT 0,       -- 最近一次请求复用的片段数
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    completed_at      TEXT
);

CREATE TABLE IF NOT EXISTS segments (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    archive_no      TEXT NOT NULL REFERENCES archives(archive_no),
    seq             INTEGER NOT NULL,                   -- 归档内逻辑分片序号，从 0 开始
    attempt         INTEGER NOT NULL DEFAULT 1,         -- 同一 seq 的第几次落盘尝试
    volume_id       TEXT NOT NULL REFERENCES volumes(id),
    offset_in_volume INTEGER NOT NULL,                 -- 在卷文件中的起始偏移
    length          INTEGER NOT NULL,                   -- 实际落盘字节数（残片可能小于 chunk）
    logical_offset  INTEGER NOT NULL,                   -- 在原文件中的起始偏移
    sha256          TEXT,                              -- 落盘字节的 SHA-256
    status          TEXT NOT NULL,                      -- complete | partial
    is_continuation INTEGER NOT NULL DEFAULT 0,          -- 是否发生在续写请求中
    created_at      TEXT NOT NULL,
    UNIQUE (archive_no, seq, attempt)
);

CREATE INDEX IF NOT EXISTS idx_segments_archive_seq
    ON segments (archive_no, seq);
CREATE INDEX IF NOT EXISTS idx_segments_volume
    ON segments (volume_id);
CREATE INDEX IF NOT EXISTS idx_archives_status
    ON archives (status);
"""


def _ensure_columns(conn: sqlite3.Connection, table: str, columns: dict[str, str]) -> None:
    """给已有旧库补列（SQLite 没有 ADD COLUMN IF NOT EXISTS）。"""
    existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    for name, decl in columns.items():
        if name not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")


def migrate(conn: sqlite3.Connection) -> None:
    """升级旧库并完成批次归属的启动修正。

    1. 旧 volumes 表补 batch_no；旧 archives 表补 batch_no。
    2. 升级时“已有字节的旧卷 + 全部旧归档”归默认批；空旧卷保持无归属，
       仍是可给任意批使用的共用空带。
    3. 重启修正：volumes 表里登记为某批、但磁带文件仍为 0 字节的可写空卷
       （进程在预留后、写入前退出），释放为无归属空带，可再给其他批使用。
       只要卷上已留有字节，无论该批的分片是否已登记，归属都保留。
    """
    _ensure_columns(conn, "volumes", {"batch_no": "TEXT"})
    _ensure_columns(conn, "archives", {"batch_no": "TEXT"})
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_volumes_batch ON volumes (batch_no)"
    )

    default_batch = settings.default_batch

    # 旧归档补默认批（新库此时还没有归档行，语句自然不命中）。
    conn.execute(
        "UPDATE archives SET batch_no = ? WHERE batch_no IS NULL", (default_batch,)
    )

    # 升级时已有字节的旧卷归默认批；空卷保持 NULL（共用空带）。
    rows = conn.execute(
        "SELECT id, rel_path, batch_no FROM volumes WHERE batch_no IS NULL"
    ).fetchall()
    for row in rows:
        path = tape_path(row["rel_path"])
        try:
            used = path.stat().st_size
        except FileNotFoundError:
            used = 0
        if used > 0:
            conn.execute(
                "UPDATE volumes SET batch_no = ? WHERE id = ?",
                (default_batch, row["id"]),
            )

    # 重启释放“有预留归属、但一个字节都没写过的可写空带”。
    reserved = conn.execute(
        """
        SELECT id, rel_path, batch_no FROM volumes
         WHERE batch_no IS NOT NULL AND status = 'active' AND fault_triggered = 0
        """
    ).fetchall()
    for row in reserved:
        path = tape_path(row["rel_path"])
        try:
            used = path.stat().st_size
        except FileNotFoundError:
            used = 0
        if used == 0:
            conn.execute(
                "UPDATE volumes SET batch_no = NULL WHERE id = ?", (row["id"],)
            )


def now_iso() -> str:
    """UTC 秒级 ISO 时间戳。"""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def init_db() -> None:
    settings.ensure_dirs()
    with sqlite3.connect(settings.db_path, timeout=30) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript(SCHEMA)
        migrate(conn)
        conn.commit()


@contextmanager
def connect() -> Iterator[sqlite3.Connection]:
    """每请求/每操作一个短连接；提交或回滚后关闭。"""
    settings.ensure_dirs()
    conn = sqlite3.connect(settings.db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def tape_path(rel_path: str) -> Path:
    return settings.data_dir / rel_path
