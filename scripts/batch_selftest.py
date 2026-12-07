#!/usr/bin/env python3
"""交接批（batch）语义端到端自测（仅用 Python 标准库）。

覆盖本批需求：
1. 新档可选填批号；未填批号的新档、旧档、已有字节的旧卷归默认批；
2. 续写沿用原批；显式改批 → 409 BATCH_MISMATCH；
3. 本批有可写卷能放下当前分片时优先用本批卷，放不下再领共用空带；
4. 两批抢同一空带，卷上只留下其中一批的字节（顺序竞争 + 直接并发领取）；
5. 首写中断：卷上留有字节就归实际写入的批，即使分片未登记；重启后
   没写过字节的预留空带释放回共用池；
6. 卷查询（GET /volumes、GET /volumes/{id}）显示 batch_no。

用法：
    .venv/bin/python scripts/batch_selftest.py

退出码：0 全部断言通过；1 有失败；2 环境/启动问题。
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
CHUNK = 4096
DEFAULT_BATCH = "DEFAULT"

LEGACY_SCHEMA = """
CREATE TABLE volumes (
    id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,
    capacity_bytes INTEGER NOT NULL CHECK (capacity_bytes > 0),
    rel_path TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
    fault_at_offset INTEGER, fault_triggered INTEGER NOT NULL DEFAULT 0,
    fault_message TEXT, write_count INTEGER NOT NULL DEFAULT 0,
    append_bytes INTEGER NOT NULL DEFAULT 0,
    continued_bytes INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE archives (
    archive_no TEXT PRIMARY KEY, filename TEXT NOT NULL,
    size_bytes INTEGER NOT NULL, sha256 TEXT NOT NULL,
    chunk_size INTEGER NOT NULL, status TEXT NOT NULL,
    verified_seq INTEGER NOT NULL DEFAULT 0,
    reused_segments INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, completed_at TEXT
);
CREATE TABLE segments (
    id INTEGER PRIMARY KEY AUTOINCREMENT, archive_no TEXT NOT NULL,
    seq INTEGER NOT NULL, attempt INTEGER NOT NULL DEFAULT 1,
    volume_id TEXT NOT NULL, offset_in_volume INTEGER NOT NULL,
    length INTEGER NOT NULL, logical_offset INTEGER NOT NULL,
    sha256 TEXT, status TEXT NOT NULL,
    is_continuation INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
    UNIQUE (archive_no, seq, attempt)
);
"""


# --------------------------------------------------------------------------- #
# 断言与 HTTP
# --------------------------------------------------------------------------- #

class Checker:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: list[tuple[str, str]] = []

    def check(self, cond: bool, label: str, detail: str = "") -> bool:
        if cond:
            self.passed += 1
            print(f"  [PASS] {label}")
        else:
            self.failed += 1
            self.failures.append((label, detail))
            print(f"  [FAIL] {label} | {detail}")
        return cond

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===")

    def summary(self) -> int:
        print("\n--------------------------------------------------")
        print(f"断言通过 {self.passed}，失败 {self.failed}")
        for label, detail in self.failures:
            print(f"  - FAIL: {label} | {detail}")
        return 1 if self.failed else 0


def call(method: str, url: str, *, json_body: dict[str, Any] | None = None,
         raw: bytes | None = None, headers: dict[str, str] | None = None,
         timeout: int = 60) -> tuple[int, dict[str, str], bytes]:
    hdrs = {"Accept": "application/json"}
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    if raw is not None:
        data = raw
        hdrs.update(headers or {})
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers or {}), exc.read()
    except urllib.error.URLError as exc:
        return 0, {}, str(exc.reason).encode()


def jbody(status: int, body: bytes) -> dict[str, Any]:
    try:
        parsed = json.loads(body.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise AssertionError(f"响应不是 JSON: status={status} body={body[:300]!r}") from exc
    return parsed if isinstance(parsed, dict) else {"_": parsed}


def upload(base: str, archive_no: str, content: bytes,
           batch: str | None = None, filename: str = "batch.bin",
           ) -> tuple[int, bytes]:
    boundary = "----batchtest" + secrets.token_hex(12)
    parts: list[bytes] = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"archive_no\"\r\n\r\n"
        f"{archive_no}\r\n".encode("utf-8")
    ]
    if batch is not None:
        parts.append(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"batch_no\"\r\n\r\n"
            f"{batch}\r\n".encode("utf-8")
        )
    parts += [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; "
        f"filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
        .encode("utf-8"),
        content,
        f"\r\n--{boundary}--\r\n".encode("utf-8"),
    ]
    return call_status(f"{base}/archives", b"".join(parts), boundary)


def call_status(url: str, body: bytes, boundary: str) -> tuple[int, bytes]:
    status, _h, resp = call(
        "POST", url, raw=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    return status, resp


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def payload(nbytes: int, tag: bytes = b"B") -> bytes:
    pattern = (tag + bytes(range(1, 256))) * (nbytes // 256 + 1)
    return pattern[:nbytes]


def volumes(base: str) -> dict[str, dict[str, Any]]:
    status, _h, body = call("GET", f"{base}/volumes")
    assert status == 200, f"GET /volumes {status} {body[:200]!r}"
    return {v["id"]: v for v in jbody(status, body)["items"]}


def create_volume(base: str, name: str, capacity: int) -> dict[str, Any]:
    status, _h, body = call("POST", f"{base}/volumes",
                            json_body={"name": name, "capacity_bytes": capacity})
    assert status == 201, f"create volume {name}: {status} {body[:300]!r}"
    return jbody(status, body)["volume"]


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_server(data_dir: Path, port: int) -> tuple[subprocess.Popen, Any]:
    env = os.environ.copy()
    env["ARCHIVE_DATA_DIR"] = str(data_dir)
    env["ARCHIVE_CHUNK_SIZE"] = str(CHUNK)
    env["ARCHIVE_DEFAULT_BATCH"] = DEFAULT_BATCH
    env["PYTHONUNBUFFERED"] = "1"
    log = open(data_dir / "server.log", "wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    wait_health(f"http://127.0.0.1:{port}", proc)
    return proc, log


def wait_health(base: str, proc: subprocess.Popen, timeout: float = 45.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"uvicorn 提前退出 code={proc.returncode}")
        status, _h, _b = call("GET", f"{base}/health", timeout=2)
        if status == 200:
            return
        time.sleep(0.3)
    raise RuntimeError("等待 /health 超时")


def stop_server(proc: subprocess.Popen, log: Any, *, kill: bool = False) -> None:
    if proc.poll() is None:
        if kill:
            proc.kill()
        else:
            proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
    try:
        log.close()
    except Exception:
        pass


def restart(data_dir: Path, port: int, proc: subprocess.Popen, log: Any,
            *, kill: bool = False) -> tuple[subprocess.Popen, Any]:
    stop_server(proc, log, kill=kill)
    time.sleep(0.7)
    return start_server(data_dir, port)


# --------------------------------------------------------------------------- #
# 场景 1：默认批 + 本批卷优先 + 卷查询显示归属
# --------------------------------------------------------------------------- #

def scenario_default_and_priority(base: str, chk: Checker, tag: str) -> dict[str, Any]:
    chk.section("场景 1：未填批号归默认批；本批卷优先，放不下再领共用空带")
    health = jbody(*call("GET", f"{base}/health")[::2])
    chk.check(health.get("default_batch") == DEFAULT_BATCH,
              f"/health 暴露默认批 {DEFAULT_BATCH}", str(health.get("default_batch")))

    # 先建共用空带 SHARED-1（4C），再上传未填批号的新档 3C → 应领 SHARED-1
    shared1 = create_volume(base, f"SHARED-1-{tag}", 4 * CHUNK)
    arc1 = f"ARC-DEF-{tag}"
    data1 = payload(3 * CHUNK, b"1")
    status, body = upload(base, arc1, data1)
    chk.check(status == 200, "默认批新档上传 200", f"{status} {body[:200]!r}")
    resp = jbody(status, body)
    chk.check(resp["archive"]["batch_no"] == DEFAULT_BATCH,
              "未填批号的新档归默认批", str(resp["archive"].get("batch_no")))
    chk.check(resp["archive"]["status"] == "completed", "3C 归档完成")
    v1 = volumes(base)[shared1["id"]]
    chk.check(v1["batch_no"] == DEFAULT_BATCH,
              "领取后的共用空带归属默认批", str(v1["batch_no"]))
    chk.check(v1["used_bytes"] == 3 * CHUNK, "SHARED-1 写入 3C", str(v1["used_bytes"]))

    # 再建共用空带 SHARED-2（8C）。默认批已有 SHARED-1（剩 1C）可写。
    shared2 = create_volume(base, f"SHARED-2-{tag}", 8 * CHUNK)
    arc2 = f"ARC-PRIO-{tag}"
    data2 = payload(3 * CHUNK, b"2")
    status, body = upload(base, arc2, data2)
    resp = jbody(status, body)
    chk.check(status == 200 and resp["archive"]["status"] == "completed",
              "优先场景归档完成", f"{status} {body[:200]!r}")
    detail = jbody(*call("GET", f"{base}/archives/{arc2}")[::2])
    seg = {s["seq"]: s for s in detail["segments"] if s["status"] == "complete"}
    chk.check(seg[0]["volume_id"] == shared1["id"],
              "seq0 优先写本批已有卷 SHARED-1（剩余 1C）",
              f"seq0={seg[0]['volume_id']} want={shared1['id']}")
    chk.check(seg[1]["volume_id"] == shared2["id"] and seg[2]["volume_id"] == shared2["id"],
              "本批卷放不下后续分片 → 领取共用空带 SHARED-2",
              f"seq1/2={seg[1]['volume_id']}/{seg[2]['volume_id']}")
    v2 = volumes(base)[shared2["id"]]
    chk.check(v2["batch_no"] == DEFAULT_BATCH,
              "新领的共用空带也归默认批", str(v2["batch_no"]))
    chk.check(v1["id"] in volumes(base) and volumes(base)[v1["id"]]["batch_no"] == DEFAULT_BATCH,
              "GET /volumes 显示卷归属")
    single = jbody(*call("GET", f"{base}/volumes/{shared1['id']}")[::2])
    chk.check(single["volume"]["batch_no"] == DEFAULT_BATCH,
              "GET /volumes/{id} 显示卷归属", str(single["volume"].get("batch_no")))

    # 已完成的默认批归档显式填默认批重试 → 幂等，仍沿用原批
    status, body = upload(base, arc1, data1, batch=DEFAULT_BATCH)
    retry = jbody(status, body)
    chk.check(status == 200 and retry["outcome"] == "idempotent_retry",
              "显式原批重试 → idempotent_retry", f"{status} {retry.get('outcome')}")
    # 显式其他批 → 409
    status, body = upload(base, arc1, data1, batch=f"OTHER-{tag}")
    chk.check(status == 409 and jbody(status, body)["error"]["code"] == "BATCH_MISMATCH",
              "已完成归档显式改批 → 409 BATCH_MISMATCH",
              f"{status} {body[:200]!r}")

    return {"shared1": shared1, "shared2": shared2, "arc_prio": arc2,
            "data_prio": data2}


# --------------------------------------------------------------------------- #
# 场景 2：显式批、续写改批拒绝、无故不能跨批
# --------------------------------------------------------------------------- #

def scenario_explicit_and_continuation(base: str, chk: Checker, tag: str) -> None:
    chk.section("场景 2：显式批、续写沿用原批、显式改批 409")
    name_b = f"B-BATCH-{tag}"
    batch_b = f"BATCH-B-{tag}"
    vol_b = create_volume(base, name_b, 2 * CHUNK)
    arc_b = f"ARC-B-{tag}"
    data_b = payload(3 * CHUNK + 100, b"b")

    status, body = upload(base, arc_b, data_b, batch=batch_b)
    resp = jbody(status, body)
    chk.check(status == 200, "显式批上传 200", f"{status} {body[:200]!r}")
    chk.check(resp["archive"]["batch_no"] == batch_b,
              "新档归显式批", str(resp["archive"].get("batch_no")))
    chk.check(resp["archive"]["status"] == "paused",
              "2C 卷放不下 3C+100 → 暂停", f"{resp['archive']['status']}")

    vb = volumes(base)[vol_b["id"]]
    chk.check(vb["batch_no"] == batch_b, "卷归属显式批", str(vb["batch_no"]))
    chk.check(vb["used_bytes"] == 2 * CHUNK, "显式批卷被写满 2C", str(vb["used_bytes"]))

    # 补一块共用空带；不带 batch 的续写沿用原批
    shared = create_volume(base, f"SHARE-B-{tag}", 4 * CHUNK)
    status, body = upload(base, arc_b, data_b)  # 不填批号
    resp = jbody(status, body)
    chk.check(status == 200 and resp["outcome"] == "resumed_completed",
              "不填批号的续写沿用原批并完成",
              f"{status} {resp.get('outcome')} {body[:200]!r}")
    chk.check(resp["archive"]["batch_no"] == batch_b,
              "续写后归档仍属原批", str(resp["archive"].get("batch_no")))
    vs = volumes(base)[shared["id"]]
    chk.check(vs["batch_no"] == batch_b, "续写领取的空带归原批", str(vs["batch_no"]))

    # 断开后续写显式同批 OK（这里用幂等重试验证同批）
    status, body = upload(base, arc_b, data_b, batch=batch_b)
    chk.check(status == 200 and jbody(status, body)["outcome"] == "idempotent_retry",
              "显式同批重试 OK", f"{status} {body[:200]!r}")

    # 另一个暂停归档，显式改批 → 409 且不写盘
    arc_c = f"ARC-C-{tag}"
    vol_c = create_volume(base, f"VOL-C-{tag}", CHUNK)
    data_c = payload(2 * CHUNK, b"c")
    status, body = upload(base, arc_c, data_c, batch=f"BATCH-C-{tag}")
    chk.check(status == 200 and jbody(status, body)["archive"]["status"] == "paused",
              "C 批归档因 1C 卷不足暂停", f"{status}")
    used_before = volumes(base)[vol_c["id"]]["used_bytes"]
    status, body = upload(base, arc_c, data_c, batch=f"BATCH-X-{tag}")
    chk.check(status == 409 and jbody(status, body)["error"]["code"] == "BATCH_MISMATCH",
              "暂停归档显式改批 → 409 BATCH_MISMATCH", f"{status} {body[:200]!r}")
    chk.check(volumes(base)[vol_c["id"]]["used_bytes"] == used_before,
              "改批被拒后未追加字节")


# --------------------------------------------------------------------------- #
# 场景 3：两批抢同一空带（顺序竞争 + 直接并发领取）
# --------------------------------------------------------------------------- #

def scenario_competition(base: str, chk: Checker, tag: str, data_dir: Path) -> None:
    chk.section("场景 3：两批抢同一空带，卷上只留下其中一批的字节")
    shared = create_volume(base, f"SHARED-RACE-{tag}", 2 * CHUNK)
    batch_x, batch_y = f"RACE-X-{tag}", f"RACE-Y-{tag}"
    arc_x, arc_y = f"ARC-RX-{tag}", f"ARC-RY-{tag}"
    data_x = payload(2 * CHUNK, b"x")
    data_y = payload(2 * CHUNK, b"y")

    status, body = upload(base, arc_x, data_x, batch=batch_x)
    chk.check(status == 200 and jbody(status, body)["archive"]["status"] == "completed",
              "X 批先上传完成并占用空带", f"{status} {body[:150]!r}")

    status, body = upload(base, arc_y, data_y, batch=batch_y)
    resp = jbody(status, body)
    chk.check(status == 200 and resp["archive"]["status"] == "paused",
              "Y 批无空带可用 → 暂停", f"{status} {resp.get('outcome')}")
    chk.check(resp.get("pause_reason") == "no_writable_volume",
              "暂停原因 no_writable_volume", str(resp.get("pause_reason")))

    v = volumes(base)[shared["id"]]
    chk.check(v["batch_no"] == batch_x, "空带只归先到的 X 批", str(v["batch_no"]))
    tape = data_dir / v["path"]
    chk.check(tape.read_bytes() == data_x,
              "卷上字节全部属于 X 批，没有混入 Y 批")

    # Y 批补入自己的空带后续写；X 的卷不被改动
    vol_y = create_volume(base, f"VOL-Y-{tag}", 2 * CHUNK)
    status, body = upload(base, arc_y, data_y, batch=batch_y)
    chk.check(status == 200 and jbody(status, body)["archive"]["status"] == "completed",
              "Y 批补带后完成", f"{status} {body[:150]!r}")
    chk.check(volumes(base)[vol_y["id"]]["batch_no"] == batch_y,
              "Y 批新卷归 Y 批")
    chk.check(volumes(base)[shared["id"]]["batch_no"] == batch_x
              and tape.read_bytes() == data_x,
              "X 批卷归属与字节保持不变")


def scenario_claim_race_direct(chk: Checker) -> None:
    chk.section("场景 3b：直接并发领取同一空带（SQLite 事务级互斥）")
    tmp = Path(tempfile.mkdtemp(prefix="archive-batch-race-"))
    env_backup = {k: os.environ.get(k) for k in
                  ("ARCHIVE_DATA_DIR", "ARCHIVE_CHUNK_SIZE", "ARCHIVE_DEFAULT_BATCH")}
    os.environ["ARCHIVE_DATA_DIR"] = str(tmp)
    os.environ["ARCHIVE_CHUNK_SIZE"] = str(CHUNK)
    os.environ["ARCHIVE_DEFAULT_BATCH"] = DEFAULT_BATCH
    sys.path.insert(0, str(ROOT))
    try:
        from app import db, tape  # noqa: PLC0415
        db.init_db()
        tape.create_volume(CHUNK * 2, name="RACE-SHARED")
        barrier = threading.Barrier(2)
        results: dict[str, Any] = {}

        def claim(batch: str) -> None:
            barrier.wait()
            results[batch] = tape.pick_chunk_volume(batch, CHUNK, continuation=False)

        threads = [threading.Thread(target=claim, args=(b,))
                   for b in ("RACE-A", "RACE-B")]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        claimed = [b for b, r in results.items() if r is not None]
        chk.check(len(claimed) == 1,
              "并发两批只有一批领到同一空带",
              f"claimed={claimed} results={ {k: (v['id'] if v else None) for k,v in results.items()} }")
        row = bandit = tape.list_volume_rows()[0]
        chk.check(row["batch_no"] == claimed[0],
              "卷归属与唯一领到它的批一致", f"{row['batch_no']} vs {claimed}")
        chk.check(all(results[b] is None for b in results if b not in claimed),
              "另一批未拿到任何卷", str({k: v for k, v in results.items()}))
    finally:
        for key, val in env_backup.items():
            if val is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = val
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)


# --------------------------------------------------------------------------- #
# 场景 4：首写中断 → 字节在卷上就归实际写入的批；未写字节的预留重启释放
# --------------------------------------------------------------------------- #

def scenario_first_write_crash(chk: Checker, tag: str) -> None:
    chk.section("场景 4：首写中断归属（杀进程）+ 重启释放未写预留空带")
    tmp = Path(tempfile.mkdtemp(prefix="archive-batch-crash-"))
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    proc = log = None
    try:
        proc, log = start_server(tmp, port)
        batch = f"CRASH-{tag}"
        vol = create_volume(base, f"CRASH-VOL-{tag}", 6 * CHUNK)
        arc = f"ARC-CRASH-{tag}"
        big = payload(400 * CHUNK, b"z")  # 远大于卷容量，写几个分片后必暂停
        box: dict[str, Any] = {}

        def do_upload() -> None:
            try:
                box["resp"] = upload(base, arc, big, batch=batch, filename="crash.bin")
            except Exception as exc:  # noqa: BLE001
                box["err"] = repr(exc)

        th = threading.Thread(target=do_upload, daemon=True)
        th.start()
        tape_file = tmp / "volumes" / f"{vol['id']}.tape"
        deadline = time.time() + 20
        killed = False
        while time.time() < deadline:
            try:
                size = tape_file.stat().st_size
            except FileNotFoundError:
                size = 0
            if size > 0:
                # 首写已落字节；立刻 SIGKILL，模拟“首写中断，分片尚未登记”
                stop_server(proc, log, kill=True)
                killed = True
                break
            if not th.is_alive():
                break
            time.sleep(0.002)
        proc = log = None
        th.join(timeout=10)
        chk.check(killed and size > 0,
              "已在磁带落字节后中断服务进程", f"killed={killed} size={size}")

        # 模拟“分片尚未登记”：删掉该归档的分片行（字节仍在卷上）
        conn = sqlite3.connect(tmp / "archive.db")
        conn.execute("DELETE FROM segments WHERE archive_no = ?", (arc,))
        conn.execute("UPDATE archives SET verified_seq = 0 WHERE archive_no = ?", (arc,))
        conn.commit()
        segs = conn.execute("SELECT COUNT(*) FROM segments WHERE archive_no = ?",
                            (arc,)).fetchone()[0]
        conn.close()
        chk.check(segs == 0, "分片登记已清空（字节仍在磁带文件上）",
                  f"segments={segs} tape_size={tape_file.stat().st_size}")

        # 另建一块“已预留但 0 字节”的卷，模拟领取后、写首字节前中断
        proc, log = start_server(tmp, port)  # 中断后重新起来再建空卷
        empty_vol = create_volume(base, f"EMPTY-RESERVED-{tag}", 2 * CHUNK)
        inserted = False
        conn = sqlite3.connect(tmp / "archive.db")
        conn.execute("UPDATE volumes SET batch_no = ? WHERE id = ?",
                     (f"EMPTY-{tag}", empty_vol["id"]))
        conn.commit()
        conn.close()
        inserted = True
        proc, log = restart(tmp, port, proc, log)
        chk.check(inserted, "已模拟“预留归属但 0 字节”的空带")
        v_empty = volumes(base)[empty_vol["id"]]
        chk.check(v_empty["batch_no"] is None,
              "重启后未写字节的预留空带释放回共用池",
              f"batch_no={v_empty['batch_no']} used={v_empty['used_bytes']}")
        v_crash = volumes(base)[vol["id"]]
        chk.check(v_crash["batch_no"] == batch,
              "重启后已有字节的卷仍归实际写入的批（即使分片未登记）",
              f"batch_no={v_crash['batch_no']} used={v_crash['used_bytes']}")
        chk.check(v_crash["used_bytes"] == tape_file.stat().st_size > 0,
              "卷上字节保留", f"used={v_crash['used_bytes']}")

        # 释放后的空带可被另一批领取
        other = f"OTHER-{tag}"
        arc_o = f"ARC-OTHER-{tag}"
        data_o = payload(2 * CHUNK, b"o")
        status, body = upload(base, arc_o, data_o, batch=other)
        chk.check(status == 200 and jbody(status, body)["archive"]["status"] == "completed",
              "其他批可领取重启后释放的空带", f"{status} {body[:150]!r}")
        chk.check(volumes(base)[empty_vol["id"]]["batch_no"] == other,
              "释放的空带被其他批成功领取",
              str(volumes(base)[empty_vol["id"]]["batch_no"]))

        # 原批可继续续写：中断遗留的未登记字节在卷首，新分片只能追加在其后；
        # 空带已被其他批领走，因此本次续写会因本批卷满而暂停（不再 409）。
        status, body = upload(base, arc, big, batch=batch)
        resp = jbody(status, body) if status == 200 else {}
        chk.check(status == 200 and resp.get("archive", {}).get("batch_no") == batch,
              "首写中断归档可按原批再次上传（不要求原分片登记）",
              f"{status} {body[:200]!r}")
        chk.check(resp.get("outcome") in ("paused", "resumed_completed"),
              "续写结果为暂停或完成（未误判为冲突）", str(resp.get("outcome")))
        detail = jbody(*call("GET", f"{base}/archives/{arc}")[::2])
        new_segs = [s for s in detail["segments"] if s["status"] == "complete"]
        chk.check(all(s["offset_in_volume"] >= size for s in new_segs)
              if new_segs else True,
              "新分片追加在中断遗留字节之后（未覆盖/复用过未登记字节）",
              str([(s["seq"], s["offset_in_volume"]) for s in new_segs[:3]]) + f" crash_size={size}")
    finally:
        if proc is not None:
            stop_server(proc, log)
        import shutil
        # 失败时保留现场，成功时清理
        if chk.failed:
            print(f"[INFO] 失败现场保留: {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)


# --------------------------------------------------------------------------- #
# 场景 5：旧库升级 —— 旧档、已有字节的旧卷归默认批；空旧卷仍可共用
# --------------------------------------------------------------------------- #

def scenario_legacy_migration(chk: Checker, tag: str) -> None:
    chk.section("场景 5：旧库升级迁移（旧档/有字节旧卷归默认批，空旧卷共用）")
    tmp = Path(tempfile.mkdtemp(prefix="archive-batch-legacy-"))
    (tmp / "volumes").mkdir(parents=True)
    (tmp / "tmp").mkdir(parents=True)
    db_path = tmp / "archive.db"

    used_vol_id = f"vol_old_used_{tag}"
    empty_vol_id = f"vol_old_empty_{tag}"
    old_data = payload(2 * CHUNK, b"l")
    # 旧库：一卷已有字节（旧档写在其上），一卷是空带
    with open(tmp / "volumes" / f"{used_vol_id}.tape", "wb") as f:
        f.write(old_data)
    (tmp / "volumes" / f"{empty_vol_id}.tape").touch()

    conn = sqlite3.connect(db_path)
    conn.executescript(LEGACY_SCHEMA)
    ts = "2026-12-01T00:00:00Z"
    conn.execute(
        "INSERT INTO volumes (id,name,capacity_bytes,rel_path,status,created_at,updated_at)"
        " VALUES (?,?,?,?, 'active', ?, ?)",
        (used_vol_id, "OLD-USED", 4 * CHUNK, f"volumes/{used_vol_id}.tape", ts, ts),
    )
    conn.execute(
        "INSERT INTO volumes (id,name,capacity_bytes,rel_path,status,created_at,updated_at)"
        " VALUES (?,?,?,?, 'active', ?, ?)",
        (empty_vol_id, "OLD-EMPTY", 4 * CHUNK, f"volumes/{empty_vol_id}.tape", ts, ts),
    )
    old_no = f"OLD-ARC-{tag}"
    conn.execute(
        "INSERT INTO archives (archive_no,filename,size_bytes,sha256,chunk_size,"
        "status,verified_seq,reused_segments,created_at,updated_at,completed_at)"
        " VALUES (?,?,?,?,?, 'completed',2,0,?,?,?)",
        (old_no, "old.bin", len(old_data), sha(old_data), CHUNK, ts, ts, ts),
    )
    conn.execute(
        "INSERT INTO segments (archive_no,seq,attempt,volume_id,offset_in_volume,"
        "length,logical_offset,sha256,status,is_continuation,created_at)"
        " VALUES (?,0,1,?,0,?,0,?, 'complete',0,?)",
        (old_no, used_vol_id, CHUNK, sha(old_data[:CHUNK]), ts),
    )
    conn.execute(
        "INSERT INTO segments (archive_no,seq,attempt,volume_id,offset_in_volume,"
        "length,logical_offset,sha256,status,is_continuation,created_at)"
        " VALUES (?,1,1,?,?,?,?,?, 'complete',0,?)",
        (old_no, used_vol_id, CHUNK, CHUNK, CHUNK, sha(old_data[CHUNK:]), ts),
    )
    conn.commit()
    conn.close()

    port = free_port()
    base = f"http://127.0.0.1:{port}"
    proc = log = None
    try:
        proc, log = start_server(tmp, port)
        v_used = volumes(base)[used_vol_id]
        v_empty = volumes(base)[empty_vol_id]
        chk.check(v_used["batch_no"] == DEFAULT_BATCH,
              "升级后已有字节的旧卷归默认批", str(v_used["batch_no"]))
        chk.check(v_empty["batch_no"] is None,
              "升级时空旧卷保持共用（无归属）", str(v_empty["batch_no"]))
        arc = jbody(*call("GET", f"{base}/archives/{old_no}")[::2])["archive"]
        chk.check(arc["batch_no"] == DEFAULT_BATCH,
              "旧归档归默认批", str(arc["batch_no"]))

        # 旧归档续写/重试必须沿用默认批；显式他批 → 409
        status, body = upload(base, old_no, old_data, batch=f"NEW-{tag}")
        chk.check(status == 409 and jbody(status, body)["error"]["code"] == "BATCH_MISMATCH",
              "旧档显式改批 → 409 BATCH_MISMATCH", f"{status} {body[:200]!r}")
        status, body = upload(base, old_no, old_data)  # 不填批号
        chk.check(status == 200 and jbody(status, body)["outcome"] == "idempotent_retry",
              "旧档不填批号重试沿用默认批", f"{status} {body[:200]!r}")

        # 新档未填批号也走默认批；默认批已有旧卷（剩 2C）可放下，故优先用它，
        # 不领取共用空旧卷
        no2 = f"NEW-ARC-{tag}"
        data2 = payload(2 * CHUNK, b"n")
        status, body = upload(base, no2, data2)
        resp = jbody(status, body)
        chk.check(status == 200 and resp["archive"]["batch_no"] == DEFAULT_BATCH,
              "升级后未填批号的新档归默认批", f"{status} {resp['archive'].get('batch_no')}")
        detail = jbody(*call("GET", f"{base}/archives/{no2}")[::2])
        chk.check({s["volume_id"] for s in detail["segments"]} == {used_vol_id},
              "优先使用本批已有旧卷，未领取共用空旧卷",
              str([s["volume_id"] for s in detail["segments"]]))
        chk.check(volumes(base)[empty_vol_id]["batch_no"] is None,
              "共用空旧卷仍保持无归属，可留给其他批",
              str(volumes(base)[empty_vol_id]["batch_no"]))
    finally:
        if proc is not None:
            stop_server(proc, log)
        import shutil
        if chk.failed:
            print(f"[INFO] 失败现场保留: {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)


# --------------------------------------------------------------------------- #

def main() -> int:
    try:
        import fastapi  # noqa: F401
        import uvicorn  # noqa: F401
    except ImportError as exc:
        print(f"[ERROR] 缺少依赖 {exc}；请用 .venv/bin/python 运行")
        return 2

    chk = Checker()
    tag = secrets.token_hex(4)
    tmp = Path(tempfile.mkdtemp(prefix="archive-batch-main-"))
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    print(f"[INFO] 临时数据目录: {tmp}")
    proc = log = None
    try:
        proc, log = start_server(tmp, port)
        scenario_default_and_priority(base, chk, tag)
        scenario_explicit_and_continuation(base, chk, tag)
        scenario_competition(base, chk, tag, tmp)
        stop_server(proc, log)
        proc = log = None
        scenario_claim_race_direct(chk)
        scenario_first_write_crash(chk, tag)
        scenario_legacy_migration(chk, tag)
    finally:
        if proc is not None:
            stop_server(proc, log)
        import shutil
        if chk.failed:
            print(f"[INFO] 失败现场保留: {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)

    rc = chk.summary()
    if rc == 0:
        print("[INFO] 全部通过")
    return rc


if __name__ == "__main__":
    sys.exit(main())
