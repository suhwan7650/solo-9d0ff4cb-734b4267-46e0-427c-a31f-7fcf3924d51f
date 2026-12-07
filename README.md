# 跨卷归档 API（FastAPI + SQLite + 模拟磁带）

一份归档文件可能比一整卷磁带还大。本项目用 **FastAPI + SQLite** 实现跨卷归档：
每卷“磁带”是数据目录下一个**有容量上限的本地只追加文件**（`data/volumes/<vol_id>.tape`），
分片（chunk）按序落在各卷上；支持定点故障、故障残片占容、无卷暂停、补空带后
**凭原归档号 + 原文件续写**（服务重启也不丢进度）、复用已验完整片段、同号幂等与
换内容拒绝，下载时从各卷按序还原并校验整份 SHA-256。

**交接批（batch）**：不同交接批的归档按整卷分别交接。上传时可填批号；旧档、
已有字节的旧卷、未填批号的新档归默认批；续写沿用原批，显式改批一律拒绝；
本批卷放得下当前分片时优先用本批卷，放不下再领取共用空带；同一块空带只会
留下一个批的字节；卷上只要留有字节，就归实际写入的批（即使分片尚未登记）。
详见第 3.6 节。

交互文档启动后访问 **<http://localhost:8000/docs>**（Swagger UI）即可演示全部接口。

---

## 1. 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 服务健康检查：
curl http://localhost:8000/health
# 打开交互文档：
#   http://localhost:8000/docs
```

- API 端口：`8000`
- 数据（SQLite + 全部磁带文件）保存在命名卷 `archive-data:/data`，
  即使 `docker compose down` 后再 `up`，归档进度与各卷统计仍在；
  `docker compose restart archive-api` 等价于服务重启，可直接验证续写恢复。
- Compose 中分片大小为 `ARCHIVE_CHUNK_SIZE=262144`（256 KiB），
  上传几 MB 的文件即可直观看到跨多卷。
- 可选的容器内自测服务（对已启动的 API 跑端到端场景）：

  ```bash
  docker compose --profile test run --rm selftest
  ```

> 说明：本仓库交付时的验证沙箱内没有 Docker 引擎（无 `docker`/`podman`/socket），
> 因此 Compose 未在该沙箱内实际构建运行；但 `docker-compose.yml` 已通过 YAML 解析校验，
> 且应用用与 `Dockerfile` 相同的依赖版本、相同的 `uvicorn app.main:app` 命令在本机
> 真实启动并完成了全部端到端自测（见第 6 节）。

## 2. 本地直接运行（无 Docker）

需要 Python 3.11+：

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
# 可选：自定义数据目录与分片大小
export ARCHIVE_DATA_DIR=./data          # 默认 ./data
export ARCHIVE_CHUNK_SIZE=1048576       # 默认 1 MiB；自测脚本会用 8192
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
```

> 若系统 `python3 -m venv` 报 `ensurepip is not available`（Debian 精简环境），
> 可 `python3 -m venv --without-pip .venv` 后用
> `python3 get-pip.py`（<https://bootstrap.pypa.io/get-pip.py>）引导 pip。

## 3. 核心语义与数据模型

### 3.1 三张 SQLite 表（`data/archive.db`，WAL 模式）

- **`volumes`（磁带卷）**：`id`、`name`（唯一标签）、`capacity_bytes`（硬容量）、
  `rel_path`（磁带文件相对路径）、`status`（`active`/`failed`）、
  `batch_no`（**归属批号**；本表新增，NULL 表示尚未被任何批占用的共用空带）、
  `fault_at_offset`（预设故障绝对偏移）、`fault_triggered`、
  `write_count`（写盘次数）、`append_bytes`（累计追加字节）、
  `continued_bytes`（**续写请求**中追加的字节数）。
- **`archives`（归档号记录）**：`archive_no` 主键、原始文件名、`size_bytes`、
  整份 `sha256`、首次归档时确定的 `chunk_size`（重启后改配置也沿用）、
  `batch_no`（**所属交接批**；本表新增）、
  `status`（`paused`/`completed`）、`verified_seq`（已连续完整验证的分片数）。
- **`segments`（分片落盘明细）**：每个逻辑 chunk 每次落盘尝试一行，含
  `archive_no + seq + attempt`、`volume_id`、卷内 `offset_in_volume`、
  实际 `length`、逻辑偏移、落盘字节 `sha256`、`status`
  （`complete` / `partial`）、`is_continuation`。

### 3.2 写入与故障模拟

- 每个逻辑 chunk 固定大小（末片可短），**一个 chunk 只写一卷**，不跨卷；
  选卷按建卷顺序选第一块“实际占用 + 本次长度 ≤ 容量”的可写卷。
- 磁带文件以 `ab` 追加、`flush + fsync`；写入后立即**读回比对**，
  确认落盘字节与摘要一致，该片段才记为 `complete`（即“已验完整片段”）。
- 可对任意活动卷调用 `POST /volumes/{id}/fault` 设置
  `fail_at_offset`（卷文件内绝对偏移，不能小于当前实际占用、不能超过容量）。
  当某次写入跨越该位置时：
  - 只把**到达故障点之前的字节**作为残片持久化（例如故障点落在 chunk 中间，
    残片长度 = 故障点 − 卷内起始偏移），故障点之后不落盘；
  - 该卷立即置为 `failed`（`read_only=true`），之后拒绝一切写入；
  - 残片计入文件实际占用、`write_count` 与 `append_bytes`；
  - 当前 chunk 的 `seq` 不推进，记一行 `partial` 明细，随后自动顺延到下一卷
    用新的 `attempt` 完整重写该 chunk。
- 若顺延之后**没有任何可容纳下一分片的可写卷**（故障卷只读、满卷容量不足），
  归档置为 `paused` 并返回 `outcome=paused` 与进度 `verified_seq`。
  此时调用 `POST /volumes` 补入空带，再用**同一归档号、同一文件**重新
  `POST /archives` 即可续写。

### 3.3 同号、幂等与复用

- 上传时先对整个文件计算 SHA-256 与大小：
  - 归档号不存在 → 新建归档并开始写入；
  - 已存在且 **大小 + SHA-256 都一致**、状态 `paused` → 按 `seq` 从 0 起，
    把已有 `complete` 片段的记录摘要与本次文件对应切片逐一比对，
    **连续匹配的前缀直接复用、不再写盘**，只写剩余分片；
  - 已存在且一致、状态 `completed` → 直接返回**原记录**
    （`outcome=idempotent_retry`），不产生任何写盘；
  - 同号但大小或摘要不同 → **409 `ARCHIVE_NO_CONTENT_MISMATCH`**，拒绝。
- 进度全部持久化在 SQLite；服务进程重启后，重新上传同号同文件会先读到
  `paused + verified_seq` 与全部片段明细，续写行为与重启前无缝衔接。

### 3.4 下载与摘要校验

`GET /archives/{archive_no}/download`：

1. 归档必须 `completed`，否则 409；未知号 404；
2. 按 `seq` 顺序取出全部 `complete` 片段（`partial` 残片不参与），
   校验序号连续、长度之和等于原大小；
3. 逐片从对应卷文件的 `offset` 读取，校验片段 SHA-256，顺序写入临时还原文件，
   同时累计整份 SHA-256；
4. 整份大小与 SHA-256 与归档记录一致后，才用 `FileResponse` 返回
   （`Content-Disposition` 带原文件名），响应结束后删除临时文件；
   任一校验失败返回 **500 `DIGEST_MISMATCH`**，不返回正文。

### 3.5 卷统计口径（`GET /volumes`）

| 字段 | 口径 |
| --- | --- |
| `used_bytes` | 磁带文件 `stat` 的真实大小（含故障残片、含未用满的尾部），即“实际占用” |
| `capacity_bytes` / `free_bytes` | 设定容量 / `max(0, 容量-实际占用)` |
| `state` | `failed`（故障只读）→ `full`（实际占用≥容量）→ `writable` |
| `batch_no` | 卷的归属批号；`null` 表示尚未被占用的共用空带 |
| `write_count` | 对该卷发起的 append 写盘次数（每个完整片段 1 次；触发故障的残片写也算 1 次） |
| `append_bytes` | 该卷累计持久化字节（正常片段全长 + 故障残片长度） |
| `continued_bytes` | 上述字节中，发生在“续写请求”（对已存在 paused 归档的再次上传）里的部分 |

### 3.6 交接批（batch）语义

- **归档归批**：`POST /archives` 的 multipart 可带可选字段 `batch_no`。
  - 新归档填了批号 → 归该批；
  - 未填批号的新归档、升级前已有的旧归档 → 归**默认批**
    （环境变量 `ARCHIVE_DEFAULT_BATCH`，缺省 `DEFAULT`，`/health` 可见）；
  - 续写（对已存在且 paused 的归档再次上传）**一律沿用归档记录的原批**，
    显式填入不同批号 → **409 `BATCH_MISMATCH`**。已完成归档的幂等重试同样
    检查批号。
- **卷归批**：新建的卷 `batch_no` 为 `null`（共用空带）。某批领取空带后，
  卷归属该批并贯穿整卷生命周期（卷上只会写这一批的归档字节）。
- **选卷顺序**（`tape.pick_chunk_volume`）：
  1. 本批已有归属、可写且**放得下当前分片**的卷，按建卷顺序优先；
  2. 否则领取一块共用空带（只在同一 SQLite `BEGIN IMMEDIATE` 事务里
     置归属，两批不会同时选中同一块空带）；
  3. 本批没有可用卷、也没有共用空带 → 归档暂停
     （`pause_reason=no_writable_volume`），补带后按原号原文件续写。
- **两批抢同一空带**：先完成领取事务的批获得整块卷的归属并写入；另一批
  看不到这块卷，其归档暂停等待新空带。卷上不会混入两批的字节；即便两个
  请求同时到达，SQLite 单写者事务也只会让一个批领到。
- **首写中断**：领取归属在写入之前/同事务落库。若进程在“刚写出一部分字节、
  分片记录尚未登记”时中断，卷上已有字节 → 重启后仍归实际写入的批，
  分片可凭原批续写重试。只有**一个字节都没写过**的预留空带会在重启时
  由 `db.migrate` 释放回共用池，可再给其他批使用。
- **旧库升级**：启动时自动补列并迁移——已有字节的旧卷与全部旧归档归默认批；
  空的旧卷保持无归属，仍可被任意批领取。
- **查询**：`GET /volumes`、`GET /volumes/{id}` 的 `batch_no` 显示卷归属；
  归档接口返回的 `archive.batch_no` 显示归档归属；`GET /archives/{no}` 的
  分片明细可用 `volume_id` 对应到卷归属。

## 4. API 一览（完整 schema 见 `/docs` 或 `/openapi.json`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 服务信息与入口 |
| GET | `/health` | 健康检查、当前 `chunk_size`、卷/归档计数 |
| POST | `/volumes` | 创建空带：`{name?, capacity_bytes, fault_at_offset?}` → 201 |
| GET | `/volumes` | 各卷占用/写盘次数/续写字节/状态 |
| GET | `/volumes/{id}` | 单卷统计 |
| POST | `/volumes/{id}/fault` | 设置定点故障：`{fail_at_offset}` |
| POST | `/archives` | `multipart/form-data`：`archive_no` + `file` + 可选 `batch_no`（首传/续写/幂等重试同一入口） |
| GET | `/archives` | 归档列表 |
| GET | `/archives/{no}` | 归档记录 + 全部分片明细（含每次 attempt） |
| GET | `/archives/{no}/download` | 按序还原，整份摘要正确才返回 |

### 典型 curl 流程（也可直接跑 `bash scripts/demo.sh`）

```bash
B=http://localhost:8000

# 建两块带：A=3MiB 并在 1.5MiB 处故障；B=2MiB
curl -s -X POST $B/volumes -H 'Content-Type: application/json' \
  -d '{"name":"TAPE-A","capacity_bytes":3145728,"fault_at_offset":1572864}'
curl -s -X POST $B/volumes -H 'Content-Type: application/json' \
  -d '{"name":"TAPE-B","capacity_bytes":2097152}'

# 上传一个 6MiB 左右的文件并指定归档号（场景：A 故障留残片、B 写满后暂停）
curl -s -X POST $B/archives \
  -F 'archive_no=ARC-001' -F 'file=@big.bin;filename=big.bin'

# 也可以指定交接批号；续写时显式改批会被 409 BATCH_MISMATCH 拒绝
curl -s -X POST $B/archives \
  -F 'archive_no=ARC-002' -F 'batch_no=BATCH-2026-12' \
  -F 'file=@big.bin;filename=big.bin'

# 查看暂停进度与各卷指标
curl -s $B/archives/ARC-001
curl -s $B/volumes

# 补入空带 C（4MiB），然后用原号原文件重新上传 → 复用前缀、续写完成
curl -s -X POST $B/volumes -H 'Content-Type: application/json' \
  -d '{"name":"TAPE-C","capacity_bytes":4194304}'
curl -s -X POST $B/archives -F 'archive_no=ARC-001' -F 'file=@big.bin;filename=big.bin'

# 已完成同号重试 → idempotent_retry 原记录；换内容 → 409
curl -s -X POST $B/archives -F 'archive_no=ARC-001' -F 'file=@big.bin'
curl -s -o /dev/null -w '%{http_code}\n' -X POST $B/archives \
  -F 'archive_no=ARC-001' -F 'file=@other.bin'     # 期望 409

# 下载并校验
curl -s -o restored.bin $B/archives/ARC-001/download
sha256sum big.bin restored.bin
```

## 5. 自测

`scripts/selftest.py` 仅依赖 Python 标准库（HTTP 客户端与 multipart 手工拼装），
三种模式：

```bash
# 1) 默认 spawn 模式（最完整）：临时数据目录 + 8KiB 分片启动真实 uvicorn，
#    跑完阶段 A 后 SIGTERM 杀掉服务进程，用同一数据目录重启，再跑阶段 B。
#    覆盖：跨卷、定点故障残片、无卷暂停、重启持久化、补带续写、15 片段复用、
#    幂等重试、同号换内容 409、下载逐字节一致、卷三项统计、磁带文件直查、
#    篡改磁带字节后下载 500（DIGEST_MISMATCH）且原归档仍可正确下载、/docs 可达。
.venv/bin/python scripts/selftest.py

# 2) 对已运行服务（如 compose）跑同一场景（256KiB 分片也可，规模按 chunk 自适应）：
python3 scripts/selftest.py --base-url http://127.0.0.1:8000 \
    --manifest /tmp/selftest-manifest.json
#    加 --data-dir <数据目录> 可额外启用磁带文件直查与篡改负例。

# 3) 服务重启后按 manifest 核验持久化统计与下载摘要：
python3 scripts/selftest.py --base-url http://127.0.0.1:8000 \
    --verify-manifest /tmp/selftest-manifest.json

# 交接批专项端到端自测（启动临时服务，覆盖归属/优先/抢卷/首写中断/旧库迁移）：
.venv/bin/python scripts/batch_selftest.py

# 交接批快速纯逻辑测试（不起服务，直接调用磁带与迁移代码）：
.venv/bin/python scripts/logic_test.py

# curl 演示脚本（对任意运行中的服务）：
bash scripts/demo.sh http://127.0.0.1:8000
```

## 6. 本次完工核对与验证结果（2026-12-07）

在交付沙箱（Python 3.11.2、无 Docker 引擎）中，用项目虚拟环境
（fastapi 0.115.6 / uvicorn 0.34.0 / python-multipart 0.0.20 / pydantic 2.x）
真实启动 uvicorn 完成核对：

- **`scripts/selftest.py` spawn 模式：79 项断言全部通过，退出码 0**。
  其中关键实测数字（`ARCHIVE_CHUNK_SIZE=8192`，文件 200704 字节 = 24C+ C/2）：
  - A 卷容量 98304（12C），故障点 61440（7C+C/2，落在 seq=7 分片内部）：
    实际占用 `used_bytes=61440`（磁带文件大小逐字节等于 `原文件[:61440]`，
    含 4096 字节残片），`write_count=8`（7 个完整写 + 1 次故障残片写），
    `state=failed/read_only=true`，`continued_bytes=0`；
  - B 卷容量 65536（8C）承接 seq=7..14 共 8 片后写满：
    `used_bytes=65536`、`write_count=8`、`state=full`；
  - 此时归档暂停于 `verified_seq=15`（已验 122880 字节），响应
    `outcome=paused / pause_reason=no_writable_volume / fault_events=1`；
  - **SIGTERM 杀掉 uvicorn 并用同一数据目录重启**后，A/B 状态与统计、
    归档 paused 进度全部仍在；
  - 补 C 卷容量 131072（16C）后续写：复用 15 个已验片段、新写 10 个片段
    （seq15..24，共 77824 = 9C+C/2 字节），归档 `completed`；
    C 卷 `used_bytes=append_bytes=continued_bytes=77824`、`write_count=10`；
  - 完成后同号重试 → `idempotent_retry`，C 卷写盘次数仍为 10；
    同号换内容 → 409 `ARCHIVE_NO_CONTENT_MISMATCH`；
  - 下载正文与原文件**逐字节一致**，响应头
    `content-disposition: attachment; filename="cross-volume-demo.bin"`；
  - 篡改 C 卷上另一归档的 1 个磁带字节后，其下载返回 500
    `DIGEST_MISMATCH`；原归档下载仍逐字节正确（隔离与按序还原正确）；
  - `/docs` 返回 Swagger UI，`/openapi.json` 含全部路由；卷 `batch_no`
    为 `DEFAULT`（未填批号）。
- **`scripts/batch_selftest.py`（交接批专项）：56 项断言全部通过，退出码 0**，覆盖：
  - 未填批号的新档归 `DEFAULT`；`/health` 暴露 `default_batch`；
  - 本批已有卷放得下时优先用它，放不下时领取共用空带；`GET /volumes` 与
    `GET /volumes/{id}` 显示 `batch_no`；
  - 显式批上传、2C 卷放不下 3C+100 → 暂停；不填批号续写沿用原批并完成；
    暂停归档显式改批 → 409 `BATCH_MISMATCH` 且未追加字节；
  - 两批顺序抢一块 2C 空带：先到者整卷归己（磁带文件逐字节等于其数据），
    后到者 `paused/no_writable_volume`；补带后完成，先到者卷不受影响；
  - 直接并发调用 `pick_chunk_volume`（Barrier 同步）：只有一批领到空带，
    归属与得主一致；
  - **首写中断实测**：上传线程写入首个分片后立刻 `SIGKILL` uvicorn，
    再手动删除该归档已登记分片（模拟分片尚未登记）；重启后卷仍归该批、
    字节保留，原号原文件再次上传可继续；另建的“预留归属但 0 字节”空带
    重启后释放为 `batch_no=null`，并被另一批成功领取；
  - 旧库升级：已有字节的旧卷、旧归档归 `DEFAULT`，空旧卷保持共用；旧档显式
    改批 → 409，不填批号重试沿用默认批；升级后新档未填批号也归默认批，
    且优先用本批旧卷。
- **`scripts/logic_test.py`：17 项断言全部通过**（纯逻辑、不起服务）：
  优先选本批卷、本批满后领共用带、跨批直接写卷被拒、0 字节预留重启释放、
  有字节卷保留归属、三线程并发领取只有一个得主、旧库补列迁移正确。
  连续 3 次运行结果一致。
- **客户端模式（模拟 Compose 的 256 KiB 分片，文件 6,422,528 字节）：79 项断言全过**；
  随后真实重启服务（确认日志为 `Application startup complete`、无端口冲突）并
  执行 `--verify-manifest`：**21 项持久化/下载核验全部通过**
  （三卷 used/write_count/continued/state 与 manifest 完全一致，重启后下载 SHA-256 正确）。
- **`scripts/demo.sh` 对 256 KiB 分片服务实跑退出码 0**：暂停 → 补带续写 →
  幂等 `idempotent_retry` → 改批 409 `BATCH_MISMATCH` → 换内容 HTTP 409 →
  下载 SHA-256 与原文件一致；示例中 X 批先占到 1C 共用空带后暂停，Y 批
  `no_writable_volume` 暂停，空带最终 `batch_no=BATCH-X`。
- `docker-compose.yml` 通过 YAML 解析与结构检查（服务 `archive-api` +
  profile `test` 的 `selftest`，命名卷 `archive-data`，含 healthcheck）；
  全部 Python 文件通过 `compileall`。

## 7. 已实现 / 已验证 / 未完成与限制

### 已实现

- FastAPI 应用 + 自动 `/docs`、`/openapi.json`、`/health`；SQLite 三表持久化。
- 交接批：归档与卷的 `batch_no` 归属、可选上传批号、默认批、续写沿用原批、
  显式改批 409、本批卷优先/共用空带领取、SQLite 事务级抢卷互斥、
  首写中断后按实际字节归属、重启释放 0 字节预留、旧库自动迁移补列。
- 有容量上限的本地只追加磁带文件（`ab` + fsync + 写后读回校验），按建卷顺序跨卷。
- 定点故障（创建卷时或事后设置）、跨偏移写入时的残片持久化、卷永久只读、
  残片占容与写盘计数。
- 无可用卷时归档暂停；补空带后同一入口凭原号原文件续写；
  重启后凭 SQLite + 磁带文件恢复全部进度。
- 连续已验完整片段的摘要级复用；同号同内容完成重试返回原记录；同号换内容 409。
- 下载按 seq 跨卷按序还原，逐片 + 整份 SHA-256/大小校验通过才返回。
- 卷维度 `used_bytes`（文件实占）、`write_count`、`continued_bytes`、`batch_no` 等统计。
- 可启动的 `Dockerfile` + `docker-compose.yml`（含健康检查、数据命名卷、
  可选 `selftest` profile），以及 `scripts/selftest.py`、`scripts/batch_selftest.py`、
  `scripts/logic_test.py`、`scripts/demo.sh`、本 README。

### 已验证（在本沙箱真实执行）

- 见第 6 节：spawn 全流程含真实进程重启 79/79；交接批专项 56/56；
  纯逻辑批测试 17/17（连跑 3 次）；256 KiB 客户端场景 79/79、
  重启后 manifest 核验 21/21；curl 演示脚本 RC=0 且摘要一致；篡改负例正确拒绝。

### 未完成 / 限制（如实说明）

- **本沙箱没有 Docker 引擎**，未实际执行 `docker compose build/up`；
  Compose/Dockerfile 仅做了 YAML 结构校验，运行时验证是用同一依赖与同一
  uvicorn 命令在本机 Python 3.11 完成的（镜像基于 Python 3.12-slim，
  所用语法与依赖均兼容 3.11/3.12）。在有 Docker 的环境请先
  `docker compose up --build` 并运行
  `docker compose --profile test run --rm selftest` 做一次容器内确认。
- 上传处理当前把整个请求体读入内存（`await file.read()`）后分片；
  面向超大文件的流式落盘/边收边写尚未实现（本任务为模拟归档，自测文件为 KB~MB 级）。
- 设计为单节点、单 uvicorn worker + 进程内串行锁；未做鉴权、多租户、
  卷删除/格式化、故障点清除与并发多写者；Compose 也按单副本交付。
- 批归属是单节点语义：抢卷互斥依赖同一个 SQLite 库的写事务，多节点/多库
  部署未实现；批号没有创建、列举、删除等管理接口（仅随上传与卷查询体现），
  也未做“一个批跨多归档整卷交接完成”的批级封卷/校验。
- 首写中断的归属以 SQLite 中的卷归属为准（领取事务先提交、再写磁带），
  因此这次实测的“字节已落、分片未登记”场景归属正确；但归属不写在磁带
  文件里，若数据目录中 SQLite 库丢失而磁带文件仍在，卷会回到无归属状态，
  需要人工核对恢复。<br>（本次实现的边界是：只要库与磁带文件都在，
  卷上有字节即归属不丢；不覆盖库文件单独损坏/丢失的情况。）
- 故障模型是“单卷单个绝对偏移、触发后永久只读”的确定性模拟；
  未模拟磁带头寻道、坏块随机化、磁带弹出/换带硬件语义等。
- 还原临时文件在响应结束后删除；若进程在下载中途崩溃会残留 `data/tmp/restore_*.bin`，
  不影响正确性，可定期清理。
