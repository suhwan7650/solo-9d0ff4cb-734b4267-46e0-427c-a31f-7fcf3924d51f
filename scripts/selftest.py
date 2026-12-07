#!/usr/bin/env python3
"""跨卷归档 API 端到端自测（仅用 Python 标准库）。

三种用法：

1) 默认 spawn 模式（最完整，含“服务重启后续写”）：
       python scripts/selftest.py
   自动在临时目录建 ARCHIVE_DATA_DIR、以 ARCHIVE_CHUNK_SIZE=8192 启动
   uvicorn，完成“跨卷归档 → 定点故障 → 无卷暂停 → 杀进程重启 → 补空带 →
   凭原号原文件续写 → 幂等/冲突 → 下载摘要校验 → 篡改负例”全流程。

2) 对已运行的服务（如 docker compose 启动的 archive-api）跑同一场景：
       python scripts/selftest.py --base-url http://127.0.0.1:8000 \
           [--manifest /tmp/selftest-manifest.json]
   可加 --data-dir <本地数据目录> 以启用磁带文件直查与篡改负例。

3) 服务重启后，按 manifest 核验持久化与下载：
       python scripts/selftest.py --base-url http://127.0.0.1:8000 \
           --verify-manifest /tmp/selftest-manifest.json

退出码：0 全部断言通过；1 有失败；2 环境/启动问题。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SEED = 20261207
SPAWN_CHUNK = 8192

# 场景规模（以分片 C 为单位，保证与 chunk 大小解耦）：
#   文件 = 24*C + C/2（共 25 个 chunk，末片 C/2）
#   A 卷容量 12*C，故障点 7*C + C/2（落在 seq=7 分片内部，残片 C/2）
#   B 卷容量 8*C（正好承接 seq=7..14 共 8 片，写满）
#   暂停点 verified_seq=15；剩余 seq=15..24 = 9*C + C/2
#   C 卷容量 16*C（补入的空带，承接全部剩余）
FILE_FULL_CHUNKS = 24
FILE_TAIL = "half"          # 末片长度 = C//2
A_CAP_CHUNKS = 12
A_FAULT_CHUNKS = 7          # 故障起点在 7C
A_FAULT_INNER = "half"      # 故障点 = 7C + C/2
B_CAP_CHUNKS = 8
PAUSE_SEQ = 15
C_CAP_CHUNKS = 16


# --------------------------------------------------------------------------- #
# 轻量断言与 HTTP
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
        print(f"\n--------------------------------------------------")
        print(f"断言通过 {self.passed}，失败 {self.failed}")
        for label, detail in self.failures:
            print(f"  - FAIL: {label} | {detail}")
        return 1 if self.failed else 0


def call(
    method: str,
    url: str,
    *,
    json_body: dict[str, Any] | None = None,
    raw: bytes | None = None,
    headers: dict[str, str] | None = None,
    timeout: int = 60,
) -> tuple[int, dict[str, str], bytes]:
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
        raise AssertionError(f"响应不是 JSON: status={status}, body={body[:300]!r}") from exc
    if not isinstance(parsed, dict):
        raise AssertionError(f"响应 JSON 不是对象: {parsed!r}")
    return parsed


def multipart_upload(
    base: str, archive_no: str, filename: str, content: bytes
) -> tuple[int, bytes]:
    boundary = "----selftest" + secrets.token_hex(12)
    parts: list[bytes] = []
    parts.append(
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="archive_no"\r\n\r\n'
        f"{archive_no}\r\n".encode("utf-8")
    )
    parts.append(
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: application/octet-stream\r\n\r\n".encode("utf-8")
    )
    parts.append(content)
    parts.append(f"\r\n--{boundary}--\r\n".encode("utf-8"))
    body = b"".join(parts)
    status, _hdrs, resp = call(
        "POST",
        f"{base}/archives",
        raw=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    return status, resp


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def get_header(headers: dict[str, str], name: str) -> str:
    """urllib 返回的头名在不同平台可能是小写或首字母大写，做大小写无关读取。"""
    target = name.lower()
    for key, value in headers.items():
        if key.lower() == target:
            return value
    return ""


def make_file_data(chunk: int) -> bytes:
    tail = chunk // 2
    rng = random.Random(SEED)
    return rng.randbytes(FILE_FULL_CHUNKS * chunk + tail)


# --------------------------------------------------------------------------- #
# 场景
# --------------------------------------------------------------------------- #

def volume_map(base: str) -> dict[str, dict[str, Any]]:
    status, _h, body = call("GET", f"{base}/volumes")
    assert status == 200, f"GET /volumes status={status} body={body[:200]!r}"
    items = jbody(status, body)["items"]
    return {v["id"]: v for v in items}


def find_volume_by_name(base: str, name: str) -> dict[str, Any] | None:
    for v in volume_map(base).values():
        if v["name"] == name:
            return v
    return None


def run_phase_a(
    base: str, chk: Checker, state: dict[str, Any], data: bytes,
    data_dir: Path | None,
) -> None:
    chk.section("阶段 A：建卷、设故障、首次跨卷上传并触发暂停")

    status, _h, body = call("GET", f"{base}/health")
    chk.check(status == 200, "GET /health 200", f"status={status}")
    health = jbody(status, body)
    C = int(health["chunk_size"])
    state["C"] = C
    chk.check(C > 0, f"服务 chunk_size={C}")

    tag = state["tag"]
    name_a = f"TAPE-A-{tag}"
    name_b = f"TAPE-B-{tag}"

    # /docs 可访问
    status, _h, body = call("GET", f"{base}/docs")
    chk.check(status == 200 and b"swagger" in body.lower(),
              "GET /docs 返回 Swagger UI", f"status={status}")
    status, _h, body = call("GET", f"{base}/openapi.json")
    spec = jbody(status, body)
    chk.check(
        status == 200 and "/archives/{archive_no}/download" in spec.get("paths", {}),
        "OpenAPI 包含下载接口", f"status={status}",
    )

    # 创建 A（12C），随后通过故障接口设置定点故障 7C + C/2
    cap_a = A_CAP_CHUNKS * C
    fault_a = A_FAULT_CHUNKS * C + C // 2
    status, _h, body = call("POST", f"{base}/volumes",
                            json_body={"name": name_a, "capacity_bytes": cap_a})
    chk.check(status == 201, "创建 A 卷 201", f"status={status} body={body[:200]!r}")
    vol_a = jbody(status, body)["volume"]
    id_a = vol_a["id"]
    state["vols"]["A"] = {"id": id_a, "name": name_a}

    status, _h, body = call("POST", f"{base}/volumes/{id_a}/fault",
                            json_body={"fail_at_offset": fault_a})
    chk.check(status == 200, "为 A 卷设置定点故障 200", f"status={status} body={body[:200]!r}")
    vol_a = jbody(status, body)["volume"]
    chk.check(vol_a["fault_at_offset"] == fault_a, "故障偏移已记录",
              f"got={vol_a['fault_at_offset']} want={fault_a}")

    # 故障偏移越界 → 400
    status, _h, _b = call("POST", f"{base}/volumes/{id_a}/fault",
                          json_body={"fail_at_offset": cap_a + 1})
    chk.check(status == 400, "故障偏移超过容量被拒 400", f"status={status}")
    # 给不存在的卷设故障 → 404
    status, _h, _b = call("POST", f"{base}/volumes/vol_nope/fault",
                          json_body={"fail_at_offset": 1})
    chk.check(status == 404, "未知卷设故障返回 404", f"status={status}")

    # 创建 B（8C，无故障）
    cap_b = B_CAP_CHUNKS * C
    status, _h, body = call("POST", f"{base}/volumes",
                            json_body={"name": name_b, "capacity_bytes": cap_b})
    chk.check(status == 201, "创建 B 卷 201", f"status={status} body={body[:200]!r}")
    vol_b = jbody(status, body)["volume"]
    state["vols"]["B"] = {"id": vol_b["id"], "name": name_b}

    # 同名卷 → 409
    status, _h, _b = call("POST", f"{base}/volumes",
                          json_body={"name": name_b, "capacity_bytes": 1024})
    chk.check(status == 409, "重复卷名被拒 409", f"status={status}")

    # 首次上传（24C + C/2）
    status, body = multipart_upload(base, state["archive_no"], state["filename"], data)
    chk.check(status == 200, "首次上传返回 200", f"status={status} body={body[:300]!r}")
    resp = jbody(status, body)
    arc = resp["archive"]
    chk.check(resp.get("outcome") == "paused", "上传结果 outcome=paused",
              f"outcome={resp.get('outcome')}")
    chk.check(resp.get("pause_reason") == "no_writable_volume",
              "暂停原因 no_writable_volume", f"reason={resp.get('pause_reason')}")
    chk.check(resp.get("fault_events") == 1, "记录到 1 次故障事件",
              f"fault_events={resp.get('fault_events')}")
    chk.check(arc["status"] == "paused", "归档状态 paused", arc["status"])
    chk.check(arc["verified_seq"] == PAUSE_SEQ,
              f"连续已验分片到 seq={PAUSE_SEQ}", f"verified_seq={arc['verified_seq']}")
    chk.check(arc["total_chunks"] == FILE_FULL_CHUNKS + 1, "总分片数 25",
              f"total={arc['total_chunks']}")
    chk.check(arc["verified_bytes"] == PAUSE_SEQ * C,
              f"已验字节={PAUSE_SEQ*C}", f"got={arc['verified_bytes']}")
    chk.check(arc["size_bytes"] == len(data), "归档大小正确",
              f"{arc['size_bytes']} != {len(data)}")
    chk.check(arc["sha256"] == sha256_hex(data), "整份 SHA-256 已记录", arc["sha256"])

    # 归档详情与分片明细
    status, _h, body = call("GET", f"{base}/archives/{state['archive_no']}")
    detail = jbody(status, body)
    segs = detail["segments"]
    partial = [s for s in segs if s["status"] == "partial"]
    complete = [s for s in segs if s["status"] == "complete"]
    chk.check(status == 200 and len(segs) == 16,
              "分片记录共 16 行（A 8 含残片 + B 8）", f"len={len(segs)}")
    chk.check(len(partial) == 1 and partial[0]["length"] == C // 2,
              "A 卷故障残片长度 C/2",
              f"partial={[(s['seq'], s['length']) for s in partial]}")
    chk.check(len(complete) == 15, "完整片段 15 个（seq 0..14）",
              f"complete={len(complete)}")
    seq7 = [s for s in complete if s["seq"] == 7]
    chk.check(len(seq7) == 1 and seq7[0]["volume_id"] == state["vols"]["B"]["id"],
              "seq=7 在 B 卷上完整重写",
              f"seq7={[(s['volume_id'], s['attempt']) for s in seq7]}")

    # 卷统计（需求核心指标）
    vols = volume_map(base)
    va = vols[id_a]
    vb = vols[state["vols"]["B"]["id"]]
    chk.check(va["used_bytes"] == fault_a,
              f"A 卷实际占用=故障点 {fault_a}（残片占容）",
              f"used={va['used_bytes']}")
    chk.check(va["write_count"] == 8, "A 卷写盘次数=8（7 完整 + 1 故障写）",
              f"write_count={va['write_count']}")
    chk.check(va["continued_bytes"] == 0, "A 卷续写新增字节=0（首传阶段）",
              f"continued={va['continued_bytes']}")
    chk.check(va["batch_no"] == "DEFAULT", "A 卷归默认批（未填批号）",
              str(va["batch_no"]))
    chk.check(va["state"] == "failed" and va["read_only"] is True,
              "A 卷状态 failed 且只读", f"state={va['state']}")
    chk.check(va["fault_triggered"] is True and bool(va["fault_message"]),
              "A 卷故障信息已记录")
    chk.check(vb["used_bytes"] == cap_b, f"B 卷实际占用={cap_b}（写满）",
              f"used={vb['used_bytes']}")
    chk.check(vb["write_count"] == B_CAP_CHUNKS, "B 卷写盘次数=8",
              f"write_count={vb['write_count']}")
    chk.check(vb["continued_bytes"] == 0, "B 卷续写新增字节=0",
              f"continued={vb['continued_bytes']}")
    chk.check(vb["state"] == "full", "B 卷状态 full", f"state={vb['state']}")

    # 故障后再设故障 → 409（卷已只读）
    status, _h, body = call("POST", f"{base}/volumes/{id_a}/fault",
                            json_body={"fail_at_offset": 1})
    chk.check(status == 409, "已故障卷不能再设故障 409",
              f"status={status} body={body[:160]!r}")

    # 本地数据目录直查磁带文件（spawn 模式）
    if data_dir is not None:
        tape_a = data_dir / va["path"]
        chk.check(tape_a.exists(), f"A 磁带文件存在: {tape_a}")
        raw_a = tape_a.read_bytes()
        chk.check(len(raw_a) == fault_a, "A 磁带文件大小=故障偏移（实际占用）",
                  f"file_size={len(raw_a)}")
        chk.check(raw_a == data[:fault_a],
                  "A 磁带文件内容 == 原文件前 fault_a 字节（含 C/2 残片）")
        state["data_dir"] = str(data_dir)
        state["expected_c_used"] = (FILE_FULL_CHUNKS - PAUSE_SEQ) * C + C // 2
        # 剩余 = seq15..23 共 9 个整片 + seq24 半片
        chk.check(state["expected_c_used"] == 9 * C + C // 2,
                  "C 卷预计续写字节=9C+C/2", str(state["expected_c_used"]))


def run_phase_b(
    base: str, chk: Checker, state: dict[str, Any], data: bytes,
    data_dir: Path | None,
) -> None:
    chk.section("阶段 B：（模拟重启后）补空带 C、凭原号原文件续写并校验下载")

    C = int(state["C"])
    tag = state["tag"]
    id_a = state["vols"]["A"]["id"]
    id_b = state["vols"]["B"]["id"]

    status, _h, body = call("GET", f"{base}/health")
    chk.check(status == 200, "重启后 /health 200", f"status={status}")

    # 重启持久化：A/B 统计原样
    vols = volume_map(base)
    va = vols.get(id_a)
    vb = vols.get(id_b)
    chk.check(va is not None and va["state"] == "failed"
              and va["used_bytes"] == A_FAULT_CHUNKS * C + C // 2
              and va["write_count"] == 8,
              "重启后 A 卷故障状态与统计仍在（SQLite+文件持久化）",
              f"A={va}")
    chk.check(vb is not None and vb["state"] == "full"
              and vb["used_bytes"] == B_CAP_CHUNKS * C
              and vb["write_count"] == 8,
              "重启后 B 卷写满状态与统计仍在", f"B={vb}")

    # 补入空带 C（16C）
    name_c = f"TAPE-C-{tag}"
    cap_c = C_CAP_CHUNKS * C
    status, _h, body = call("POST", f"{base}/volumes",
                            json_body={"name": name_c, "capacity_bytes": cap_c})
    chk.check(status == 201, "补入空带 C 201", f"status={status} body={body[:200]!r}")
    vc = jbody(status, body)["volume"]
    id_c = vc["id"]
    state["vols"]["C"] = {"id": id_c, "name": name_c}
    chk.check(vc["state"] == "writable" and vc["used_bytes"] == 0,
              "新 C 卷为空且可写", f"C={vc['state']} used={vc['used_bytes']}")

    # 重启后归档记录仍是 paused / next seq=15
    status, _h, body = call("GET", f"{base}/archives/{state['archive_no']}")
    detail = jbody(status, body)
    chk.check(detail["archive"]["status"] == "paused"
              and detail["archive"]["verified_seq"] == PAUSE_SEQ,
              "重启后归档仍为 paused 且进度 seq=15",
              f"arc={detail['archive']}")

    # 凭原号 + 原文件续写
    status, body = multipart_upload(base, state["archive_no"],
                                    state["filename"], data)
    chk.check(status == 200, "续写上传返回 200", f"status={status} body={body[:300]!r}")
    resp = jbody(status, body)
    arc = resp["archive"]
    chk.check(resp.get("outcome") == "resumed_completed",
              "续写结果 outcome=resumed_completed", f"outcome={resp.get('outcome')}")
    chk.check(arc["status"] == "completed", "归档 completed", arc["status"])
    chk.check(arc["verified_seq"] == FILE_FULL_CHUNKS + 1,
              "verified_seq=25", f"got={arc['verified_seq']}")
    chk.check(resp.get("reused_segments") == PAUSE_SEQ,
              "复用 15 个已验完整片段", f"reused={resp.get('reused_segments')}")
    chk.check(resp.get("written_segments") == 10,
              "本次新写 10 个片段（seq15..24）",
              f"written={resp.get('written_segments')}")

    # 完成记录
    status, _h, body = call("GET", f"{base}/archives/{state['archive_no']}")
    detail = jbody(status, body)
    chk.check(detail["archive"]["sha256"] == sha256_hex(data),
              "归档记录 SHA-256 与原文件一致")
    chk.check(detail["archive"]["completed_at"] is not None, "completed_at 已写入")
    segs = detail["segments"]
    chk.check(len([s for s in segs if s["status"] == "complete"]) == 25,
              "完整片段总数 25", str(len(segs)))
    chk.check(len(segs) == 26, "分片行总数 26（seq7 两次尝试 + 其余）",
              f"rows={len(segs)}")

    # 已完成同号重试 → 原记录，且不新增写盘
    vols_before = volume_map(base)[id_c]
    status, body = multipart_upload(base, state["archive_no"],
                                    state["filename"], data)
    chk.check(status == 200, "完成后同号重试 200", f"status={status}")
    retry = jbody(status, body)
    chk.check(retry.get("outcome") == "idempotent_retry",
              "同号同内容重试返回 idempotent_retry（原记录）",
              f"outcome={retry.get('outcome')}")
    vols_after_retry = volume_map(base)[id_c]
    chk.check(vols_after_retry["write_count"] == vols_before["write_count"] == 10,
              "幂等重试未增加 C 卷写盘次数",
              f"before={vols_before['write_count']} after={vols_after_retry['write_count']}")

    # 同号换内容 → 409
    status, body = multipart_upload(
        base, state["archive_no"], "different.bin", b"this-is-different-content-!!"
    )
    chk.check(status == 409, "同号换内容被拒 409", f"status={status} body={body[:200]!r}")
    err = jbody(status, body)
    chk.check(err["error"]["code"] == "ARCHIVE_NO_CONTENT_MISMATCH",
              "错误码 ARCHIVE_NO_CONTENT_MISMATCH", str(err))

    # 下载还原 + 整份摘要
    status, headers, body = call("GET", f"{base}/archives/{state['archive_no']}/download")
    chk.check(status == 200, "下载接口 200", f"status={status} body={body[:120]!r}")
    chk.check(body == data, "下载正文与原文件逐字节一致（跨卷按序还原）",
              f"len={len(body)} want={len(data)}")
    cd = get_header(headers, "Content-Disposition")
    chk.check(state["filename"] in cd, "Content-Disposition 带原文件名", cd)

    # 各卷最终指标
    vols = volume_map(base)
    va, vb, vc = vols[id_a], vols[id_b], vols[id_c]
    expect_c_used = 9 * C + C // 2
    chk.check(vc["used_bytes"] == expect_c_used,
              f"C 卷实际占用={expect_c_used}（续写新增）", f"used={vc['used_bytes']}")
    chk.check(vc["write_count"] == 10, "C 卷写盘次数=10",
              f"write_count={vc['write_count']}")
    chk.check(vc["continued_bytes"] == expect_c_used,
              f"C 卷续写新增字节={expect_c_used}",
              f"continued={vc['continued_bytes']}")
    chk.check(vc["append_bytes"] == expect_c_used,
              "C 卷累计追加字节=实际占用", f"append={vc['append_bytes']}")
    chk.check(vc["state"] == "writable", "C 卷仍可写（容量 16C > 已用 9.5C）",
              vc["state"])
    chk.check(va["used_bytes"] == A_FAULT_CHUNKS * C + C // 2
              and va["write_count"] == 8 and va["continued_bytes"] == 0,
              "A 卷指标在续写后保持不变")
    chk.check(vb["used_bytes"] == B_CAP_CHUNKS * C
              and vb["write_count"] == 8 and vb["continued_bytes"] == 0,
              "B 卷指标在续写后保持不变")

    # 归档列表可见
    status, _h, body = call("GET", f"{base}/archives")
    items = jbody(status, body)["items"]
    chk.check(any(a["archive_no"] == state["archive_no"]
                   and a["status"] == "completed" for a in items),
              "GET /archives 包含已完成归档")

    # 未完成归档下载 → 409（用一个只上传到暂停的新号：构造无卷? 现有卷都还能写，
    # 改为直接验证不存在归档 → 404）
    status, _h, _b = call("GET", f"{base}/archives/NO-SUCH-ARC/download")
    chk.check(status == 404, "下载未知归档 404", f"status={status}")

    # ---- 篡改负例：直接破坏 C 卷上另一个归档的字节，下载必须 500 且不返回正文 ----
    if data_dir is not None:
        run_corruption_negative(base, chk, state, data_dir, C, vc["path"])

    # manifest 供重启后核验（必须在篡改负例之后取快照，负例会继续往 C 卷写）
    if state.get("manifest"):
        vols = volume_map(base)
        va, vb, vc = vols[id_a], vols[id_b], vols[id_c]
        manifest = {
            "base_url": base,
            "archive_no": state["archive_no"],
            "filename": state["filename"],
            "size_bytes": len(data),
            "sha256": sha256_hex(data),
            "chunk_size": C,
            "volumes": {
                "A": {"id": id_a, "used_bytes": va["used_bytes"],
                      "write_count": va["write_count"],
                      "continued_bytes": va["continued_bytes"], "state": va["state"]},
                "B": {"id": id_b, "used_bytes": vb["used_bytes"],
                      "write_count": vb["write_count"],
                      "continued_bytes": vb["continued_bytes"], "state": vb["state"]},
                "C": {"id": id_c, "used_bytes": vc["used_bytes"],
                      "write_count": vc["write_count"],
                      "continued_bytes": vc["continued_bytes"], "state": vc["state"]},
            },
        }
        Path(state["manifest"]).write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n[INFO] manifest 已写入 {state['manifest']}")


def run_corruption_negative(
    base: str, chk: Checker, state: dict[str, Any],
    data_dir: Path, C: int, c_rel_path: str,
) -> None:
    chk.section("负例：篡改磁带字节后，整份摘要校验必须拒绝下载")
    tag = state["tag"]
    no2 = f"SELFTEST-CORRUPT-{tag}"
    payload2 = bytes((i * 7 + 3) % 251 for i in range(C + 123))
    status, body = multipart_upload(base, no2, "corrupt-me.bin", payload2)
    chk.check(status == 200, "负例归档上传完成", f"status={status} body={body[:200]!r}")
    resp = jbody(status, body)
    chk.check(resp["archive"]["status"] == "completed", "负例归档 completed")

    # 该归档 seq0 占 C 卷当前 EOF 起 C 字节，seq1 为 123 字节；破坏 seq1 内一个字节
    c_used_before = state.get("expected_c_used", 9 * C + C // 2)
    corrupt_offset = c_used_before + C + 7
    tape_c = data_dir / c_rel_path
    with open(tape_c, "r+b") as f:
        f.seek(corrupt_offset)
        original = f.read(1)
        f.seek(corrupt_offset)
        f.write(bytes([original[0] ^ 0xFF]))
        f.flush()
        os.fsync(f.fileno())
    chk.check(original != b"", f"已篡改 C 卷偏移 {corrupt_offset} 处 1 字节")

    status, _h, body = call("GET", f"{base}/archives/{no2}/download")
    chk.check(status == 500, "被篡改归档下载返回 500（摘要校验失败）",
              f"status={status} body={body[:200]!r}")
    try:
        err = jbody(status, body)
        chk.check(err["error"]["code"] == "DIGEST_MISMATCH",
                  "错误码 DIGEST_MISMATCH", str(err))
    except AssertionError:
        chk.check(False, "500 响应为 JSON 错误体", body[:200].decode("utf-8", "replace"))

    # 原归档 1 的数据区域未受影响，仍可正确下载
    status, _h, body = call("GET", f"{base}/archives/{state['archive_no']}/download")
    chk.check(status == 200 and body == state["_data"],
              "篡改隔离：原归档仍能按序还原且摘要正确",
              f"status={status} len={len(body)}")


def run_verify_manifest(base: str, manifest_path: str, chk: Checker) -> int:
    chk.section(f"按 manifest 核验（重启后）: {manifest_path}")
    manifest = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    no = manifest["archive_no"]
    status, _h, body = call("GET", f"{base}/archives/{no}")
    chk.check(status == 200, "归档记录仍可查询",
              f"status={status} body={body[:200]!r}")
    if status != 200:
        return chk.summary()
    arc = jbody(status, body)["archive"]
    chk.check(arc["status"] == "completed", "归档仍为 completed", arc["status"])
    chk.check(arc["sha256"] == manifest["sha256"], "归档 SHA-256 不变")

    status, _h, body = call("GET", f"{base}/archives/{no}/download")
    chk.check(status == 200, "重启后下载 200", f"status={status}")
    chk.check(sha256_hex(body) == manifest["sha256"],
              "重启后下载正文整份摘要仍正确", f"len={len(body)}")

    vols = volume_map(base)
    for key, expect in manifest["volumes"].items():
        v = vols.get(expect["id"])
        chk.check(v is not None, f"{key} 卷仍存在")
        if v:
            for field in ("used_bytes", "write_count", "continued_bytes", "state"):
                chk.check(v[field] == expect[field],
                          f"{key} 卷 {field}={expect[field]}（重启持久化）",
                          f"got={v[field]}")
    status, _h, _b = call("GET", f"{base}/docs")
    chk.check(status == 200, "/docs 仍可访问", f"status={status}")
    return chk.summary()


# --------------------------------------------------------------------------- #
# 服务器进程管理（spawn 模式）
# --------------------------------------------------------------------------- #

def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_health(base: str, proc: subprocess.Popen | None = None,
                timeout: float = 45.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last = "not started"
    while time.time() < deadline:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"uvicorn 进程提前退出 code={proc.returncode}")
        status, _h, body = call("GET", f"{base}/health", timeout=3)
        if status == 200:
            return jbody(status, body)
        last = f"status={status} body={body[:200]!r}"
        time.sleep(0.5)
    raise RuntimeError(f"等待 /health 超时: {last}")


def start_server(data_dir: Path, port: int) -> tuple[subprocess.Popen, Any]:
    env = os.environ.copy()
    env["ARCHIVE_DATA_DIR"] = str(data_dir)
    env["ARCHIVE_CHUNK_SIZE"] = str(SPAWN_CHUNK)
    env["PYTHONUNBUFFERED"] = "1"
    log = open(data_dir / "server.log", "wb")
    cmd = [
        sys.executable, "-m", "uvicorn", "app.main:app",
        "--host", "127.0.0.1", "--port", str(port),
    ]
    proc = subprocess.Popen(cmd, cwd=str(ROOT), env=env,
                            stdout=log, stderr=subprocess.STDOUT)
    try:
        wait_health(f"http://127.0.0.1:{port}", proc=proc)
    except Exception:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
        tail = (data_dir / "server.log").read_bytes()[-3000:].decode("utf-8", "replace")
        raise RuntimeError(f"服务器启动失败，日志尾部:\n{tail}")
    return proc, log


def stop_server(proc: subprocess.Popen, log: Any) -> None:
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


def run_spawn() -> int:
    try:
        import fastapi  # noqa: F401
        import uvicorn  # noqa: F401
    except ImportError as exc:
        print(f"[ERROR] 当前解释器 {sys.executable} 缺少依赖 {exc}")
        print("        请先安装: pip install -r requirements.txt")
        print("        或使用项目虚拟环境: /workspace/.venv/bin/python scripts/selftest.py")
        return 2

    chk = Checker()
    tmpdir = Path(tempfile.mkdtemp(prefix="archive-selftest-"))
    print(f"[INFO] 临时数据目录: {tmpdir}")
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    tag = secrets.token_hex(4)
    state: dict[str, Any] = {
        "tag": tag,
        "archive_no": f"SELFTEST-{tag}",
        "filename": "cross-volume-demo.bin",
        "vols": {},
        "manifest": None,
    }
    data = make_file_data(SPAWN_CHUNK)
    state["_data"] = data

    proc = log = None
    try:
        print(f"[INFO] 启动 uvicorn（首次）port={port}")
        proc, log = start_server(tmpdir, port)
        run_phase_a(base, chk, state, data, tmpdir)

        print("\n[INFO] 模拟服务重启：终止 uvicorn 进程（数据目录与 SQLite 保留）")
        stop_server(proc, log)
        proc = log = None
        time.sleep(1)

        print("[INFO] 用同一数据目录重新启动 uvicorn")
        proc, log = start_server(tmpdir, port)
        run_phase_b(base, chk, state, data, tmpdir)
    finally:
        if proc is not None:
            stop_server(proc, log)

    rc = chk.summary()
    if rc == 0:
        import shutil
        shutil.rmtree(tmpdir, ignore_errors=True)
        print("[INFO] 全部通过，临时目录已清理")
    else:
        print(f"[INFO] 失败现场保留在: {tmpdir}（含 server.log 与磁带文件）")
    return rc


def run_client(base: str, manifest: str | None, data_dir: str | None) -> int:
    chk = Checker()
    status, _h, body = call("GET", f"{base}/health", timeout=10)
    if status != 200:
        print(f"[ERROR] 无法连接 {base}/health: status={status} body={body[:200]!r}")
        return 2
    C = int(jbody(status, body)["chunk_size"])
    tag = secrets.token_hex(4)
    state: dict[str, Any] = {
        "tag": tag,
        "archive_no": f"SELFTEST-{tag}",
        "filename": "cross-volume-demo.bin",
        "vols": {},
        "manifest": manifest,
    }
    data = make_file_data(C)
    state["_data"] = data
    run_phase_a(base, chk, state, data, Path(data_dir) if data_dir else None)
    run_phase_b(base, chk, state, data, Path(data_dir) if data_dir else None)
    return chk.summary()


def main() -> int:
    parser = argparse.ArgumentParser(description="跨卷归档 API 端到端自测")
    parser.add_argument("--base-url", help="对已运行服务测试，如 http://127.0.0.1:8000")
    parser.add_argument("--manifest", help="把场景结果写入 manifest JSON（配合 --base-url）")
    parser.add_argument("--verify-manifest", help="重启后按 manifest 核验持久化与下载")
    parser.add_argument("--data-dir", help="服务的 ARCHIVE_DATA_DIR（启用磁带直查/篡改负例）")
    args = parser.parse_args()

    if args.verify_manifest:
        if not args.base_url:
            parser.error("--verify-manifest 必须与 --base-url 一起使用")
        return run_verify_manifest(args.base_url, args.verify_manifest, Checker())
    if args.base_url:
        return run_client(args.base_url, args.manifest, args.data_dir)
    return run_spawn()


if __name__ == "__main__":
    sys.exit(main())
