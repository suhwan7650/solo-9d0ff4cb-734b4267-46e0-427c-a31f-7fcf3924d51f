#!/usr/bin/env bash
# 跨卷归档 API 的 curl 端到端演示。
#
# 用法：
#   1) 先启动服务：docker compose up --build   （或本地 uvicorn app.main:app --port 8000）
#   2) bash scripts/demo.sh [BASE_URL]
#      默认 BASE_URL=http://localhost:8000
#
# 脚本会自动读取服务的 ARCHIVE_CHUNK_SIZE，按分片大小构造场景：
#   文件 24C+C/2；A 卷 12C 并在 7C+C/2 处设故障（残片 C/2）；
#   B 卷 8C 写满后归档暂停；补 C 卷 16C 后凭原号原文件续写完成；
#   最后下载并比对 SHA-256。归档未填批号，全程归默认批。
set -euo pipefail

BASE="${1:-http://localhost:8000}"
PY="${PYTHON:-python3}"
RUN="$(date +%Y%m%d%H%M%S)-$RANDOM"
NO="DEMO-ARCHIVE-$RUN"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

say() { printf '\n\033[1;36m▶ %s\033[0m\n' "$*"; }
pretty() { "$PY" -m json.tool 2>/dev/null || cat; }
volume_id() { "$PY" -c 'import sys,json; print(json.load(sys.stdin)["volume"]["id"])'; }

say "健康检查与分片大小：$BASE"
HEALTH="$(curl -sS "$BASE/health")"
echo "$HEALTH" | pretty
C="$(echo "$HEALTH" | "$PY" -c 'import sys,json; print(json.load(sys.stdin)["chunk_size"])')"
echo "chunk_size=C=$C 字节"

say "生成确定性演示文件（24C + C/2 ≈ $((24*C + C/2)) 字节）"
"$PY" - "$WORK/demo.bin" "$C" <<'PY'
import random, sys
path, c = sys.argv[1], int(sys.argv[2])
rng = random.Random(20261207)
with open(path, "wb") as f:
    f.write(rng.randbytes(24 * c + c // 2))
PY
ls -l "$WORK/demo.bin"
ORIG_SHA="$(sha256sum "$WORK/demo.bin" | awk '{print $1}')"
echo "原文件 SHA-256=$ORIG_SHA"

say "创建 A 卷（容量 12C=$((12*C))）"
RESP="$(curl -sS -X POST "$BASE/volumes" -H 'Content-Type: application/json' \
  -d "{\"name\":\"DEMO-A-$RUN\",\"capacity_bytes\":$((12*C))}")"
echo "$RESP" | pretty
A="$(echo "$RESP" | volume_id)"

say "给 A 卷设置定点故障：写到偏移 7C+C/2=$((7*C + C/2)) 时故障并转只读"
curl -sS -X POST "$BASE/volumes/$A/fault" -H 'Content-Type: application/json' \
  -d "{\"fail_at_offset\":$((7*C + C/2))}" | pretty

say "创建 B 卷（容量 8C=$((8*C))，无故障）"
RESP="$(curl -sS -X POST "$BASE/volumes" -H 'Content-Type: application/json' \
  -d "{\"name\":\"DEMO-B-$RUN\",\"capacity_bytes\":$((8*C))}")"
echo "$RESP" | pretty
B="$(echo "$RESP" | volume_id)"

say "首次上传归档号 $NO（multipart）"
curl -sS -X POST "$BASE/archives" \
  -F "archive_no=$NO" \
  -F "file=@$WORK/demo.bin;filename=cross-volume-demo.bin" | pretty

say "当前各卷统计（A 应 failed 且占用=故障点；B 应 full 且写满；均归默认批）"
curl -sS "$BASE/volumes" | pretty

say "演示批号：A 批与 B 批抢一块 1C 共用空带（X 批先到则整卷归 X）"
curl -sS -X POST "$BASE/volumes" -H 'Content-Type: application/json' \
  -d "{\"name\":\"DEMO-BATCH-SHARED-$RUN\",\"capacity_bytes\":$C}" | pretty
curl -sS -X POST "$BASE/archives" \
  -F "archive_no=DEMO-BATCH-X-$RUN" -F "batch_no=BATCH-X-$RUN" \
  -F "file=@$WORK/demo.bin;filename=x.bin" \
  | "$PY" -c 'import sys,json; d=json.load(sys.stdin); a=d["archive"]; print("X:", d["outcome"], a["status"], "batch=", a["batch_no"], "written=", d["written_segments"])'
curl -sS -X POST "$BASE/archives" \
  -F "archive_no=DEMO-BATCH-Y-$RUN" -F "batch_no=BATCH-Y-$RUN" \
  -F "file=@$WORK/demo.bin;filename=y.bin" \
  | "$PY" -c 'import sys,json; d=json.load(sys.stdin); a=d["archive"]; print("Y:", d["outcome"], a["status"], "batch=", a["batch_no"], "reason=", d["pause_reason"])'

say "补入空带 C（容量 16C=$((16*C))）"
RESP="$(curl -sS -X POST "$BASE/volumes" -H 'Content-Type: application/json' \
  -d "{\"name\":\"DEMO-C-$RUN\",\"capacity_bytes\":$((16*C))}")"
echo "$RESP" | pretty
CVID="$(echo "$RESP" | volume_id)"

say "用同一归档号、同一文件重新上传 → 复用已验片段并续写完成（沿用原批）"
curl -sS -X POST "$BASE/archives" \
  -F "archive_no=$NO" \
  -F "file=@$WORK/demo.bin;filename=cross-volume-demo.bin" | pretty

say "用同一归档号但显式改批 → 应 409 BATCH_MISMATCH"
curl -sS -o /tmp/demo-batch.json -w 'HTTP %{http_code}\n' -X POST "$BASE/archives" \
  -F "archive_no=$NO" -F "batch_no=OTHER-BATCH-$RUN" \
  -F "file=@$WORK/demo.bin;filename=cross-volume-demo.bin"
cat /tmp/demo-batch.json | pretty; rm -f /tmp/demo-batch.json

say "再次同号同内容重试 → 应返回 idempotent_retry 原记录"
curl -sS -X POST "$BASE/archives" \
  -F "archive_no=$NO" \
  -F "file=@$WORK/demo.bin;filename=cross-volume-demo.bin" \
  | "$PY" -c 'import sys,json; d=json.load(sys.stdin); print("outcome =", d["outcome"], "| status =", d["archive"]["status"])'

say "同号换内容 → 应 409 拒绝"
curl -sS -o /tmp/demo-conflict.json -w 'HTTP %{http_code}\n' -X POST "$BASE/archives" \
  -F "archive_no=$NO" -F 'file=@/etc/hostname;filename=other.bin'
cat /tmp/demo-conflict.json | pretty; rm -f /tmp/demo-conflict.json

say "下载还原正文并校验 SHA-256"
curl -sS -D "$WORK/headers" -o "$WORK/restored.bin" "$BASE/archives/$NO/download"
grep -i 'content-disposition' "$WORK/headers" || true
RESTORED_SHA="$(sha256sum "$WORK/restored.bin" | awk '{print $1}')"
echo "还原文件 SHA-256=$RESTORED_SHA"
if [ "$ORIG_SHA" = "$RESTORED_SHA" ]; then
  echo "✅ 摘要一致：跨卷按序还原成功"
else
  echo "❌ 摘要不一致" >&2
  exit 1
fi

say "最终各卷实际占用 / 写盘次数 / 续写新增字节"
curl -sS "$BASE/volumes" | pretty

say "演示完成：归档号 $NO（可在 $BASE/docs 继续交互查看）"
