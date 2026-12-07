"""纯逻辑测试：不改环境变量，直接用临时 settings 实例验证批归属规则。

运行：.venv/bin/python scripts/logic_test.py
（不启动 uvicorn；端到端场景见 selftest.py / batch_selftest.py）
"""

from __future__ import annotations

import hashlib
import sqlite3
import sys
import tempfile
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import db, tape  # noqa: E402
from app.config import settings  # noqa: E402

FOUNDED = 0
FAILED = 0


def check(cond: bool, label: str, detail: str = "") -> None:
    global FOUNDED, FAILED
    if cond:
        FOUNDED += 1
        print(f"  [PASS] {label}")
    else:
        FAILED += 1
        print(f"  [FAIL] {label} | {detail}")


def reset_settings(tmp: Path, chunk: int = 8192) -> None:
    settings.data_dir = tmp
    settings.volumes_dir = tmp / "volumes"
    settings.tmp_dir = tmp / "tmp"
    settings.db_path = tmp / "archive.db"
    settings.chunk_size = chunk
    settings.default_batch = "DEFAULT"


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="archive-logic-"))
    reset_settings(tmp)
    db.init_db()

    print("=== 创建卷默认为共用空带 ===")
    v1 = tape.create_volume(8192, name="V1")
    check(v1["batch_no"] is None, "新卷 batch_no=None", str(v1["batch_no"]))

    print("=== 本批能放下的卷优先，不改领新空带 ===")
    picked = tape.pick_chunk_volume("B1", 4096, continuation=False)
    check(picked is not None and picked["id"] == v1["id"], "首次领取 V1")
    v1b = tape.get_volume_row(v1["id"])
    check(v1b["batch_no"] == "B1", "领取后归属 B1", str(v1b["batch_no"]))
    v2 = tape.create_volume(8192, name="V2")
    picked2 = tape.pick_chunk_volume("B1", 4096, continuation=True)
    check(picked2 is not None and picked2["id"] == v1["id"],
          "B1 的 V1 还能放 → 优先 V1 而不是新空带 V2", str(picked2["id"] if picked2 else None))
    check(tape.get_volume_row(v2["id"])["batch_no"] is None,
          "V2 未被领取，仍为共用", str(tape.get_volume_row(v2["id"])["batch_no"]))

    print("=== 本批卷放不下时领取共用空带 ===")
    tape.append_chunk(tape.get_volume_row(v1["id"]), b"a" * 8192,
                      continuation=False, batch_no="B1")
    picked3 = tape.pick_chunk_volume("B1", 8192, continuation=False)
    check(picked3 is not None and picked3["id"] == v2["id"],
          "V1 已满 → 领 V2", str(picked3["id"] if picked3 else None))
    check(tape.get_volume_row(v2["id"])["batch_no"] == "B1",
          "V2 领取后归 B1", str(tape.get_volume_row(v2["id"])["batch_no"]))

    print("=== 其他批不能写本批卷；无空带时暂停 ===")
    # 先建 V3 并归给另一批，制造“没有共用空带”的局面
    v3 = tape.create_volume(8192, name="V3")
    with db.connect() as conn:
        conn.execute("UPDATE volumes SET batch_no='B9' WHERE id=?", (v3["id"],))
    check(tape.pick_chunk_volume("B2", 8192, continuation=False) is None,
          "B2 没有可领空带 → None（暂停）")
    try:
        tape.append_chunk(tape.get_volume_row(v1["id"]), b"x", continuation=False,
                          batch_no="B2")
        check(False, "跨批写入应被拒绝")
    except Exception as exc:  # noqa: BLE001
        check(getattr(exc, "code", "") == "VOLUME_BATCH_CONFLICT"
              or "BATCH" in str(exc), "跨批直接写卷被拒", repr(exc))

    print("=== 重启释放 0 字节预留，保留有字节归属 ===")
    # 模拟预留后崩溃：V3 归属 B2 但 0 字节；V4 归属 B3 且已有 1 字节
    with db.connect() as conn:
        conn.execute("UPDATE volumes SET batch_no='B2' WHERE id=?", (v3["id"],))
    v4 = tape.create_volume(8192, name="V4")
    tape.append_chunk(tape.get_volume_row(v4["id"]), b"y" * 4096,
                      continuation=False, batch_no="B3")
    db.init_db()  # 等价于重启时的 migrate
    check(tape.get_volume_row(v3["id"])["batch_no"] is None,
          "V3（0 字节）重启后释放", str(tape.get_volume_row(v3["id"])["batch_no"]))
    check(tape.get_volume_row(v4["id"])["batch_no"] == "B3",
          "V4（有字节）重启后仍归 B3", str(tape.get_volume_row(v4["id"])["batch_no"]))
    # 让 V3 重新成为“有字节的 B2 卷”，避免它作为空带干扰后面的并发领取测试
    tape.append_chunk(tape.get_volume_row(v3["id"]), b"z" * 4096,
                      continuation=False, batch_no="B2")

    print("=== 并发领取只发生一次 ===")
    v5 = tape.create_volume(4096 * 4, name="V5")
    barrier = threading.Barrier(3)
    results: dict[str, str | None] = {}

    def claim(b: str) -> None:
        barrier.wait()
        r = tape.pick_chunk_volume(b, 4096, continuation=False)
        results[b] = r["id"] if r is not None else None

    ts = [threading.Thread(target=claim, args=(b,)) for b in ("C1", "C2", "C3")]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    won = [b for b, vid in results.items() if vid == v5["id"]]
    # 未获胜的批可能领到本轮其他未归属空卷（历史遗留的空带），
    # 关键是 V5 只能有一个得主且失败方不会写 V5。
    check(len(won) == 1, "三个并发批只有一个领到 V5",
          f"won={won} results={results}")
    losers_claimed_v5 = [
        b for b, vid in results.items() if b not in won and vid == v5["id"]
    ]
    check(not losers_claimed_v5,
          "其余批都没有领到 V5", str(losers_claimed_v5))
    check(tape.get_volume_row(v5["id"])["batch_no"] == won[0],
          "V5 归属唯一获胜批", str(tape.get_volume_row(v5["id"])["batch_no"]))

    print("=== 迁移：旧库补默认批 ===")
    tmp2 = Path(tempfile.mkdtemp(prefix="archive-logic-legacy-"))
    (tmp2 / "volumes").mkdir(parents=True)
    (tmp2 / "volumes" / "vused.tape").write_bytes(b"abc")
    (tmp2 / "volumes" / "vempty.tape").touch()
    conn = sqlite3.connect(tmp2 / "archive.db")
    conn.executescript("""
        CREATE TABLE volumes (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,
          capacity_bytes INTEGER NOT NULL, rel_path TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'active', fault_at_offset INTEGER,
          fault_triggered INTEGER NOT NULL DEFAULT 0, fault_message TEXT,
          write_count INTEGER NOT NULL DEFAULT 0,
          append_bytes INTEGER NOT NULL DEFAULT 0,
          continued_bytes INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
        CREATE TABLE archives (archive_no TEXT PRIMARY KEY, filename TEXT NOT NULL,
          size_bytes INTEGER NOT NULL, sha256 TEXT NOT NULL,
          chunk_size INTEGER NOT NULL, status TEXT NOT NULL,
          verified_seq INTEGER NOT NULL DEFAULT 0,
          reused_segments INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL, completed_at TEXT);
        CREATE TABLE segments (id INTEGER PRIMARY KEY AUTOINCREMENT,
          archive_no TEXT NOT NULL, seq INTEGER NOT NULL,
          attempt INTEGER NOT NULL DEFAULT 1, volume_id TEXT NOT NULL,
          offset_in_volume INTEGER NOT NULL, length INTEGER NOT NULL,
          logical_offset INTEGER NOT NULL, sha256 TEXT, status TEXT NOT NULL,
          is_continuation INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
          UNIQUE (archive_no, seq, attempt));
    """)
    conn.execute("INSERT INTO volumes VALUES ('vused','u',99,'volumes/vused.tape',"
                 "'active',NULL,0,NULL,0,0,0,'t','t')")
    conn.execute("INSERT INTO volumes VALUES ('vempty','e',99,'volumes/vempty.tape',"
                 "'active',NULL,0,NULL,0,0,0,'t','t')")
    conn.execute("INSERT INTO archives VALUES ('OLD','f',10,?,8192,'completed',"
                 "1,0,'t','t','t')", (hashlib.sha256(b"0123456789").hexdigest(),))
    conn.commit()
    conn.close()
    reset_settings(tmp2)
    db.init_db()
    cols = tape.list_volume_stats()
    by_id = {v["id"]: v for v in cols}
    check(by_id["vused"]["batch_no"] == "DEFAULT", "旧库有字节卷归默认批",
          str(by_id["vused"]["batch_no"]))
    check(by_id["vempty"]["batch_no"] is None, "旧库空卷仍共用",
          str(by_id["vempty"]["batch_no"]))
    with db.connect() as c:
        check(c.execute("SELECT batch_no FROM archives WHERE archive_no='OLD'")
              .fetchone()["batch_no"] == "DEFAULT", "旧归档归默认批")

    print("\n--------------------------------------------------")
    print(f"断言通过 {FOUNDED}，失败 {FAILED}")
    import shutil
    shutil.rmtree(tmp, ignore_errors=True)
    shutil.rmtree(tmp2, ignore_errors=True)
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
