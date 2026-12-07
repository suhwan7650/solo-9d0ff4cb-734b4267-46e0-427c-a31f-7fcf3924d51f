"""请求体 Pydantic 模型。"""

from __future__ import annotations

from pydantic import BaseModel, Field


class VolumeCreate(BaseModel):
    name: str | None = Field(
        default=None, max_length=128, description="卷标签，如 TAPE-A；缺省用卷 ID"
    )
    capacity_bytes: int = Field(
        ..., ge=1, le=10**12, description="磁带容量（字节），硬上限"
    )
    fault_at_offset: int | None = Field(
        default=None,
        ge=0,
        description="可选：写到卷文件该绝对偏移（字节）时触发故障",
    )


class FaultRequest(BaseModel):
    fail_at_offset: int = Field(
        ..., ge=0, description="故障触发位置（卷文件内绝对偏移，字节）"
    )
