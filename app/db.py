"""SQLite 持久层。

三张表：
- volumes：模拟磁带卷。每卷对应 data/volumes/<id>.tape 一个只追加文件，
  capacity_bytes 是磁带容量；fault_at_offset 是预设的故障偏移（卷文件内绝对偏移）。
- archives：归档号对应的整份文件记录（大小、整份 SHA-256、状态、已连续验过的分片序号）。
- segments：归档分片在某卷上的落盘记录。一个逻辑 chunk 每次尝试一行；
  status='complete' 表示完整写入且片段摘要已核对，可在续写时复用；
  status='partial' 是故障时留下的残片，占容量但不参与还原。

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
