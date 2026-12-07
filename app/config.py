"""运行配置：全部可通过环境变量覆盖。

- ARCHIVE_DATA_DIR：本地模拟磁带库的数据目录（SQLite + 磁带文件都在这里）。
- ARCHIVE_CHUNK_SIZE：归档分片（chunk）的逻辑大小，字节。一个 chunk 对应
  磁带卷上的一个完整片段（segment），chunk 不会跨卷。
- ARCHIVE_HOST / ARCHIVE_PORT：监听地址（直接用 uvicorn 启动时也可用）。
- ARCHIVE_DEFAULT_BATCH：默认交接批号。未填批号的新归档、旧归档，以及已有
  字节但尚无归属的旧卷都归入此批；可用环境变量改名。
"""

from __future__ import annotations

import os
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value >= 1 else default


class Settings:
    def __init__(self) -> None:
        self.data_dir: Path = Path(os.environ.get("ARCHIVE_DATA_DIR", "./data")).resolve()
        self.volumes_dir: Path = self.data_dir / "volumes"
        self.tmp_dir: Path = self.data_dir / "tmp"
        self.db_path: Path = self.data_dir / "archive.db"
        self.chunk_size: int = _env_int("ARCHIVE_CHUNK_SIZE", 1024 * 1024)
        self.host: str = os.environ.get("ARCHIVE_HOST", "0.0.0.0")
        self.port: int = _env_int("ARCHIVE_PORT", 8000)
        self.default_batch: str = (
            os.environ.get("ARCHIVE_DEFAULT_BATCH", "").strip() or "DEFAULT"
        )

    def ensure_dirs(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.volumes_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)


settings = Settings()
