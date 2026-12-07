"""归档编排：上传、跨卷分片、故障暂停、重启后续写、片段复用、下载还原。

关键语义：
1. 归档号唯一标识一份逻辑文件；同号且内容摘要/大小一致时：
   - 已完成 → 直接返回原记录（幂等重试，不再写盘）；
   - 暂停中 → 校验并复用连续的已验完整片段，只写剩余分片（续写）。
2. 同号但内容不同（大小或 SHA-256 不一致）→ 409 拒绝。
3. 交接批（batch_no）：
   - 新归档上传时填了批号就用该批；未填批号的新档归默认批
     （ARCHIVE_DEFAULT_BATCH，缺省 DEFAULT）；旧归档（升级前已有记录的）
     同样归默认批。
   - 续写一律沿用归档记录的原批；显式传入不同批号 → 409 拒绝。
   - 选卷：本批有可写卷且放得下当前分片就优先用本批卷；放不下再领取
     共用空带（领取后归本批，见 tape.pick_chunk_volume）。
4. 每个逻辑 chunk 固定大小（沿用归档首次上传时的 chunk_size，重启改配置也安全），
   chunk 只落在一卷上；故障产生的 partial 残片不参与还原。
5. 下载时按 seq 顺序从各卷读取完整片段，逐片校验并最终校验整份 SHA-256，
   全部正确才把临时还原文件作为响应正文返回。
"""

from __future__ import annotations

import hashlib
import secrets
import threading
from pathlib import Path
from typing import Any

from . import db, tape
from .config import settings
from .errors import ConflictError, DigestMismatchError, NotFoundError

# 单进程内串行化归档写入（模拟单磁带库），保证选卷/记账/落盘的不变量。
INGEST_LOCK = threading.RLock()


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def archive_brief(row: Any) -> dict[str, Any]:
    total_chunks = (row["size_bytes"] + row["chunk_size"] - 1) // row["chunk_size"]
    if row["status"] == "completed":
        verified_bytes = row["size_bytes"]
    else:
        # 暂停时 verified_seq 之前都是完整的定长 chunk。
        verified_bytes = row["verified_seq"] * row["chunk_size"]
    return {
        "archive_no": row["archive_no"],
        "filename": row["filename"],
        "size_bytes": row["size_bytes"],
        "sha256": row["sha256"],
        "chunk_size": row["chunk_size"],
        "batch_no": row["batch_no"],
        "status": row["status"],
        "verified_seq": row["verified_seq"],
        "total_chunks": total_chunks,
        "verified_bytes": verified_bytes,
        "reused_segments": row["reused_segments"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "completed_at": row["completed_at"],
    }


def list_archives() -> list[dict[str, Any]]:
    with db.connect() as conn:
        rows = conn.execute(
            "SELECT * FROM archives ORDER BY created_at, rowid"
        ).fetchall()
    return [archive_brief(r) for r in rows]


def get_archive_detail(archive_no: str) -> dict[str, Any]:
    with db.connect() as conn:
        arc = conn.execute(
            "SELECT * FROM archives WHERE archive_no = ?", (archive_no,)
        ).fetchone()
        if arc is None:
            raise NotFoundError("归档号", archive_no)
        seg_rows = conn.execute(
            """
            SELECT s.*, v.name AS volume_name
              FROM segments s
              LEFT JOIN volumes v ON v.id = s.volume_id
             WHERE s.archive_no = ?
             ORDER BY s.seq, s.attempt
            """,
            (archive_no,),
        ).fetchall()
    segments = [dict(s) for s in seg_rows]
    return {"archive": archive_brief(arc), "segments": segments}


def _fetch_brief(archive_no: str) -> dict[str, Any]:
    with db.connect() as conn:
        arc = conn.execute(
            "SELECT * FROM archives WHERE archive_no = ?", (archive_no,)
        ).fetchone()
    return archive_brief(arc)


def _mark_completed(archive_no: str, total_chunks: int, reused: int) -> None:
    ts = db.now_iso()
    with db.connect() as conn:
        conn.execute(
            """
            UPDATE archives
               SET status = 'completed',
                   verified_seq = ?,
                   reused_segments = ?,
                   completed_at = COALESCE(completed_at, ?),
                   updated_at = ?
             WHERE archive_no = ?
            """,
            (total_chunks, reused, ts, ts, archive_no),
        )


def _resolve_new_batch(requested: str | None) -> str:
    """新归档的批号：显式填写即采用，未填写归默认批。"""
    return requested or settings.default_batch


def _resolve_archive_batch(arc: Any, requested: str | None) -> str:
    """续写/重试的批号：沿用原批；显式给了不同批号就拒绝。"""
    original = arc["batch_no"]
    if requested is not None and requested != original:
        raise ConflictError(
            "BATCH_MISMATCH",
            f"归档号 {arc['archive_no']} 属于批 {original}，"
            f"本次显式批号 {requested} 不一致；续写必须沿用原批。",
        )
    return original


def ingest_upload(
    archive_no: str,
    filename: str,
    data: bytes,
    batch_no: str | None = None,
) -> dict[str, Any]:
    """处理一次上传（首次上传或凭原号原文件的续写/重试）。

    ``batch_no`` 为请求里显式填写的批号；None 表示未填。
    - 新归档：采用填写的批号，未填则归默认批；
    - 已有归档：必须沿用原批，显式不同批号一律 409。
    """
    with INGEST_LOCK:
        settings.ensure_dirs()
        digest = sha256_hex(data)
        size = len(data)

        # ---- 1. 归档号判定：已存在则做内容一致性与幂等处理 -----------------
        with db.connect() as conn:
            arc = conn.execute(
                "SELECT * FROM archives WHERE archive_no = ?", (archive_no,)
            ).fetchone()

            if arc is not None:
                if arc["sha256"] != digest or arc["size_bytes"] != size:
                    raise ConflictError(
                        "ARCHIVE_NO_CONTENT_MISMATCH",
                        f"归档号 {archive_no} 已存在且内容不同"
                        f"（已有 size={arc['size_bytes']} sha256={arc['sha256'][:16]}…；"
                        f"本次 size={size} sha256={digest[:16]}…）。同号换内容必须拒绝。",
                    )
                batch = _resolve_archive_batch(arc, batch_no)
                if arc["status"] == "completed":
                    return {
                        "outcome": "idempotent_retry",
                        "pause_reason": None,
                        "fault_events": 0,
                        "reused_segments": arc["verified_seq"],
                        "written_segments": 0,
                        "archive": archive_brief(arc),
                        "message": (
                            "该归档号已完成，返回原记录；本次重试未重复写盘。"
                            f"沿用原批 {batch}。"
                        ),
                    }
                chunk_size = arc["chunk_size"]
                continuation = True
            else:
                batch = _resolve_new_batch(batch_no)
                chunk_size = settings.chunk_size
                ts = db.now_iso()
                conn.execute(
                    """
                    INSERT INTO archives
                        (archive_no, filename, size_bytes, sha256, chunk_size,
                         batch_no, status, verified_seq, reused_segments,
                         created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, 'paused', 0, 0, ?, ?)
                    """,
                    (archive_no, filename, size, digest, chunk_size,
                     batch, ts, ts),
                )
                continuation = False

        total_chunks = (size + chunk_size - 1) // chunk_size

        # ---- 2. 复用已验过的完整连续片段 -----------------------------------
        with db.connect() as conn:
            complete_rows = conn.execute(
                """
                SELECT * FROM segments
                 WHERE archive_no = ? AND status = 'complete'
                 ORDER BY seq
                """,
                (archive_no,),
            ).fetchall()
        complete_by_seq = {r["seq"]: r for r in complete_rows}

        reused = 0
        for seq in range(total_chunks):
            start = seq * chunk_size
            expected = data[start : start + chunk_size]
            row = complete_by_seq.get(seq)
            if (
                row is not None
                and row["length"] == len(expected)
                and row["sha256"] == sha256_hex(expected)
            ):
                reused += 1
            else:
                break

        if reused >= total_chunks:
            # 所有分片都已有验证过的完整记录（例如完成标记前进程退出）。
            _mark_completed(archive_no, total_chunks, reused)
            return {
                "outcome": "completed",
                "pause_reason": None,
                "fault_events": 0,
                "reused_segments": reused,
                "written_segments": 0,
                "archive": _fetch_brief(archive_no),
                "message": f"全部 {reused} 个片段均为已验完整片段，直接完成归档。",
            }

        with db.connect() as conn:
            conn.execute(
                "UPDATE archives SET verified_seq = ?, reused_segments = ?, updated_at = ? "
                "WHERE archive_no = ?",
                (reused, reused, db.now_iso(), archive_no),
            )

        # ---- 3. 顺序写剩余分片；遇故障残片后顺延下一卷；无卷则暂停 ----------
        seq = reused
        written = 0
        fault_events = 0

        while seq < total_chunks:
            start = seq * chunk_size
            chunk = data[start : start + chunk_size]

            volume = tape.pick_chunk_volume(batch, len(chunk), continuation=continuation)
            if volume is None:
                break  # 本批无合适卷、也无可领共用空带 → 暂停

            result = tape.append_chunk(
                volume, chunk, continuation=continuation, batch_no=batch
            )
            if result.faulted:
                fault_events += 1

            with db.connect() as conn:
                attempt = conn.execute(
                    "SELECT COALESCE(MAX(attempt), 0) + 1 AS a "
                    "FROM segments WHERE archive_no = ? AND seq = ?",
                    (archive_no, seq),
                ).fetchone()["a"]
                conn.execute(
                    """
                    INSERT INTO segments
                        (archive_no, seq, attempt, volume_id, offset_in_volume,
                         length, logical_offset, sha256, status,
                         is_continuation, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        archive_no,
                        seq,
                        attempt,
                        result.volume["id"],
                        result.offset,
                        result.length,
                        start,
                        result.sha256,
                        "partial" if result.faulted else "complete",
                        1 if continuation else 0,
                        db.now_iso(),
                    ),
                )

            if result.faulted:
                # 当前逻辑分片只留下残片，seq 不推进；卷已只读，下一轮选新卷重试。
                continue

            seq += 1
            written += 1
            with db.connect() as conn:
                conn.execute(
                    "UPDATE archives SET verified_seq = ?, updated_at = ? "
                    "WHERE archive_no = ?",
                    (seq, db.now_iso(), archive_no),
                )

        # ---- 4. 收尾：完成或暂停 -------------------------------------------
        if seq >= total_chunks:
            _mark_completed(archive_no, total_chunks, reused)
            outcome = "resumed_completed" if continuation else "completed"
            return {
                "outcome": outcome,
                "pause_reason": None,
                "fault_events": fault_events,
                "reused_segments": reused,
                "written_segments": written,
                "archive": _fetch_brief(archive_no),
                "message": (
                    f"归档完成：复用 {reused} 个已验片段，本次写入 {written} 个片段，"
                    f"故障事件 {fault_events} 次。"
                ),
            }

        with db.connect() as conn:
            conn.execute(
                "UPDATE archives SET status = 'paused', verified_seq = ?, updated_at = ? "
                "WHERE archive_no = ?",
                (seq, db.now_iso(), archive_no),
            )
        return {
            "outcome": "paused",
            "pause_reason": "no_writable_volume",
            "fault_events": fault_events,
            "reused_segments": reused,
            "written_segments": written,
            "archive": _fetch_brief(archive_no),
            "message": (
                "归档已暂停：当前没有可容纳下一分片的可写卷（故障卷已只读、"
                "写满的卷不可再写；残片仍占容量）。请调用 POST /volumes 补入空带，"
                "然后用同一归档号、同一文件重新上传；服务重启也不影响进度，"
                "已验完整片段会自动复用。"
            ),
        }


def build_download(archive_no: str) -> tuple[Path, str]:
    """按 seq 从各卷还原整份文件并校验摘要，返回临时还原文件路径与文件名。"""
    with db.connect() as conn:
        arc = conn.execute(
            "SELECT * FROM archives WHERE archive_no = ?", (archive_no,)
        ).fetchone()
        if arc is None:
            raise NotFoundError("归档号", archive_no)
        if arc["status"] != "completed":
            raise ConflictError(
                "ARCHIVE_NOT_COMPLETED",
                f"归档 {archive_no} 状态为 {arc['status']}，尚未完成，"
                "不能下载整份正文；请先补卷续写至完成。",
            )
        seg_rows = conn.execute(
            """
            SELECT s.*, v.rel_path AS rel_path
              FROM segments s
              JOIN volumes v ON v.id = s.volume_id
             WHERE s.archive_no = ? AND s.status = 'complete'
             ORDER BY s.seq
            """,
            (archive_no,),
        ).fetchall()

    expected_chunks = (arc["size_bytes"] + arc["chunk_size"] - 1) // arc["chunk_size"]
    seqs = [s["seq"] for s in seg_rows]
    if seqs != list(range(expected_chunks)):
        raise DigestMismatchError(
            f"片段序列不完整或不连续：期望 seq 0..{expected_chunks - 1}，实际 {seqs}"
        )

    tmp_path = settings.tmp_dir / f"restore_{secrets.token_hex(8)}.bin"
    digest = hashlib.sha256()
    total = 0
    try:
        with open(tmp_path, "wb") as out:
            for seg in seg_rows:
                tape_file = db.tape_path(seg["rel_path"])
                with open(tape_file, "rb") as tape:
                    tape.seek(seg["offset_in_volume"])
                    blob = tape.read(seg["length"])
                if hashlib.sha256(blob).hexdigest() != seg["sha256"]:
                    raise DigestMismatchError(
                        f"片段 seq={seg['seq']}（卷 {seg['volume_id']}，"
                        f"偏移 {seg['offset_in_volume']}）摘要校验失败"
                    )
                digest.update(blob)
                out.write(blob)
                total += len(blob)

        if total != arc["size_bytes"] or digest.hexdigest() != arc["sha256"]:
            raise DigestMismatchError(
                "还原后的整份文件 SHA-256/大小与归档记录不一致，"
                "按要求不返回下载正文"
            )
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise

    return tmp_path, arc["filename"]
