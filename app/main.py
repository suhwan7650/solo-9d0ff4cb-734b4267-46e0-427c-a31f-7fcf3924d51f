"""FastAPI 入口：跨卷归档 API。

启动：
    uvicorn app.main:app --host 0.0.0.0 --port 8000
交互文档：http://localhost:8000/docs
"""

from __future__ import annotations

import os
import re
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, Form, UploadFile
from fastapi.responses import FileResponse, JSONResponse
from starlette.background import BackgroundTask

from . import archive as archive_service
from . import db, tape
from .config import settings
from .errors import APIError
from .schemas import FaultRequest, VolumeCreate

ARCHIVE_NO_RE = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
BATCH_NO_RE = ARCHIVE_NO_RE
CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    settings.ensure_dirs()
    db.init_db()
    yield


app = FastAPI(
    title="跨卷归档 API（FastAPI + SQLite + 模拟磁带）",
    description=(
        "以有容量上限的本地只追加文件模拟磁带卷，实现跨卷归档、定点故障、"
        "故障残片占容、无卷暂停、补带后续写、已验片段复用、同号幂等/冲突拒绝、"
        "按序还原与整份 SHA-256 校验。不同交接批按整卷分别交接：新档可选填批号，"
        "旧档/未填新档归默认批，续写沿用原批，本批可写卷放不下时领取共用空带，"
        "卷上只要有字节就归实际写入的批。交互演示见 /docs。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.exception_handler(APIError)
async def api_error_handler(_request, exc: APIError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": exc.code, "message": exc.message}},
    )


def _sanitize_filename(raw: str | None) -> str:
    name = os.path.basename(raw or "archive.bin")
    name = CONTROL_CHARS_RE.sub("_", name).strip()
    return name or "archive.bin"


# --------------------------------------------------------------------------- #
# 基础
# --------------------------------------------------------------------------- #

@app.get("/", tags=["meta"], summary="服务信息与入口")
def root() -> dict[str, Any]:
    return {
        "service": "cross-volume-archive",
        "version": app.version,
        "docs": "/docs",
        "openapi": "/openapi.json",
        "health": "/health",
        "endpoints": [
            "POST /volumes",
            "GET /volumes",
            "GET /volumes/{volume_id}",
            "POST /volumes/{volume_id}/fault",
            "POST /archives (multipart: archive_no + file)",
            "GET /archives",
            "GET /archives/{archive_no}",
            "GET /archives/{archive_no}/download",
        ],
    }


@app.get("/health", tags=["meta"], summary="健康检查与运行参数")
def health() -> dict[str, Any]:
    with db.connect() as conn:
        vol_total = conn.execute("SELECT COUNT(*) AS c FROM volumes").fetchone()["c"]
        vol_failed = conn.execute(
            "SELECT COUNT(*) AS c FROM volumes WHERE status='failed'"
        ).fetchone()["c"]
        arc_total = conn.execute("SELECT COUNT(*) AS c FROM archives").fetchone()["c"]
        arc_done = conn.execute(
            "SELECT COUNT(*) AS c FROM archives WHERE status='completed'"
        ).fetchone()["c"]
    return {
        "status": "ok",
        "time": db.now_iso(),
        "chunk_size": settings.chunk_size,
        "default_batch": settings.default_batch,
        "volumes": {"total": vol_total, "failed": vol_failed},
        "archives": {"total": arc_total, "completed": arc_done},
    }


# --------------------------------------------------------------------------- #
# 磁带卷
# --------------------------------------------------------------------------- #

@app.post("/volumes", tags=["volumes"], status_code=201,
          summary="补入一块空带（创建有容量上限的只追加磁带文件）")
def create_volume(body: VolumeCreate) -> dict[str, Any]:
    stats = tape.create_volume(
        capacity_bytes=body.capacity_bytes,
        name=body.name,
        fault_at_offset=body.fault_at_offset,
    )
    return {"volume": stats}


@app.get("/volumes", tags=["volumes"],
         summary="查询各卷实际占用、写盘次数与续写新增字节数")
def list_volumes() -> dict[str, Any]:
    return {"items": tape.list_volume_stats()}


@app.get("/volumes/{volume_id}", tags=["volumes"], summary="查询单卷状态与统计")
def get_volume(volume_id: str) -> dict[str, Any]:
    return {"volume": tape.volume_stats(tape.get_volume_row(volume_id))}


@app.post("/volumes/{volume_id}/fault", tags=["volumes"],
          summary="为某卷设置定点故障（写到指定绝对偏移时故障，卷转只读）")
def set_volume_fault(volume_id: str, body: FaultRequest) -> dict[str, Any]:
    stats = tape.set_fault(volume_id, body.fail_at_offset)
    return {"volume": stats}


# --------------------------------------------------------------------------- #
# 归档
# --------------------------------------------------------------------------- #

@app.post("/archives", tags=["archives"],
          summary="上传/续写归档（multipart：archive_no、file、可选 batch_no）")
async def upload_archive(
    archive_no: str = Form(..., description="归档号，同一逻辑文件的唯一标识"),
    file: UploadFile = File(..., description="归档正文，可大于单卷容量"),
    batch_no: str | None = Form(
        None,
        description=(
            "交接批号（可选）。新档填写则归该批，未填写归默认批；"
            "续写沿用归档原批，显式填写不同批号会被 409 拒绝"
        ),
    ),
) -> dict[str, Any]:
    archive_no = (archive_no or "").strip()
    if not ARCHIVE_NO_RE.match(archive_no):
        raise APIError(
            400,
            "INVALID_ARCHIVE_NO",
            "归档号只允许字母、数字及 . _ : -，长度 1..128",
        )
    batch = (batch_no or "").strip() or None
    if batch is not None and not BATCH_NO_RE.match(batch):
        raise APIError(
            400,
            "INVALID_BATCH_NO",
            "批号只允许字母、数字及 . _ : -，长度 1..128",
        )
    filename = _sanitize_filename(file.filename)
    data = await file.read()
    return archive_service.ingest_upload(archive_no, filename, data, batch)


@app.get("/archives", tags=["archives"], summary="列出全部归档记录")
def list_archives() -> dict[str, Any]:
    return {"items": archive_service.list_archives()}


@app.get("/archives/{archive_no}", tags=["archives"],
         summary="查询归档进度与各分片落盘明细")
def get_archive(archive_no: str) -> dict[str, Any]:
    return archive_service.get_archive_detail(archive_no)


@app.get("/archives/{archive_no}/download", tags=["archives"],
         summary="按序从各卷还原正文；整份 SHA-256 正确才返回")
def download_archive(archive_no: str) -> FileResponse:
    tmp_path: Path
    filename: str
    tmp_path, filename = archive_service.build_download(archive_no)
    return FileResponse(
        path=str(tmp_path),
        filename=filename,
        media_type="application/octet-stream",
        background=BackgroundTask(lambda p: Path(p).unlink(missing_ok=True), str(tmp_path)),
    )
