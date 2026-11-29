# Differential Disk API

单机差分盘服务：在**只读模板镜像**之上提供 4 KiB 定长块的读写与丢弃（TRIM）能力，
数据全部落在本地磁盘，并支持对已丢弃块产生的差分空间进行**在线回收（GC）**，
以及在不停机、不影响客机读写的前提下**更换底层只读模板镜像**。
FastAPI 实现，Docker Compose 一键启动。

## 语义约定

- 定址单位为 **4 KiB 块**，块号从 0 开始，块数由模板镜像大小决定（末尾不足 4 KiB
  的部分按零填充读出）。
- 一个块有三种状态：
  - `template`：从未写过、也未丢弃 → 读当前模板镜像内容；
  - `data`：已写入 → 读差分数据中的最新内容；
  - `discarded`：已丢弃 → 在被重写之前**始终读零**，该状态持久化，重启不变。
- 重写一个 `discarded` 块会使其恢复为 `data`，读到新内容。
- 回收（GC）释放“发起回收时”已丢弃块 / 被覆盖旧版本所占用的差分数据空间。

## 存储与回收模型

```
<data_dir>/
├── meta.sqlite              # 块映射、chunk 索引、GC/换模板运行记录（SQLite WAL）
├── chunks/
│   └── chunk-<gen>.bin      # 只追加的差分数据 chunk，按“代”管理
└── templates/
    └── template-<seq>.img   # 受管只读模板镜像，换模板即在此目录内切代
```

- 每次写都把 4 KiB 数据**追加**到当前 active chunk（先 `fsync` 落盘，再提交元数据），
  块表通过 UPSERT 指向最新位置；旧版本自然成为垃圾。
- 丢弃只改块状态，不占用数据空间，旧数据引用同时变为垃圾。
- 回收采用**标记-清扫式压缩**：
  1. 启动时封存当前 active chunk（sealed），创建新一代作为写入目标——因此回收
     开始后的所有写入都进新文件，永远不碰正在清扫的旧文件；
  2. 分批把仍指向旧代的有效块搬到新一代，搬迁用**条件 UPDATE**
     （`state/gen/offset` 全匹配才改），并发的重写/丢弃天然优先，不会被搬迁覆盖；
  3. 确认旧代无任何引用后删除其 chunk 文件，磁盘空间立即归还；
  4. 全程后台线程执行，分批之间释放锁，读写请求不会等整轮回收结束。
- 崩溃安全：数据先落盘后提交元数据；进程在回收中途退出只会留下 sealed chunk，
  重启后该次运行标记为 `failed`，可调用 retry 续跑（已搬迁的部分不重复、不回滚），
  已确认的写入和丢弃始终生效。

## 换模板（template switch）

运维要下线仍被差分盘引用的旧虚机模板时，调用换模板 API，指定模板目录中一个
**与当前镜像同样大小**的新只读镜像。

- 服务先把新镜像**复制进受管的 `templates/` 目录**并 fsync，因此切换一旦提交，
  读盘就不再依赖运维挂载的外部路径；旧镜像之后可以直接移走。
- 后台线程按 4 KiB 块逐批比对新旧镜像，比对期间客机照常读写/丢弃：
  - 仍继承旧模板（`template` 状态）且**内容相同**的块：不复制数据，切换后直接
    改读新镜像；
  - **内容有差别**的块：把旧值落进差分盘（块转为 `data`），切换后客机读到的仍是
    旧模板原来的内容；
  - 客机已经写过（`data`）或丢弃（`discarded`）的块：完全不动，已确认的写入和
    丢弃继续生效（条件 INSERT，并发的客机操作永远优先）。
- 最终的模板指针切换在一次很短的元数据事务里完成，只会让块操作**短暂停住**。
- 切换失败、或在提交生效前进程中断：旧模板保持不变，服务继续正常服务，运行记录
  置为 `failed`，运维可对同一记录调用 retry 重试。
- 切换成功后旧受管镜像立即解除引用；即使旧镜像文件被移走，重启也能正常读盘。
- 同一时刻至多允许一次换模板，且换模板与 GC 的发起/重试**互斥**（通过排他门闸
  串行化，跨批次的锁释放间隙也不会出现并行窗口）。

## 快速开始

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，交互式文档在 /docs
```

默认会在数据卷里自动创建一个 64 MiB 的稀疏零模板（`AUTO_CREATE_TEMPLATE=true`，
仅用于演示）。生产环境请挂载自己的只读模板镜像，例如：

```yaml
environment:
  AUTO_CREATE_TEMPLATE: "false"
volumes:
  - ./template.img:/data/template.img:ro
  - ./templates:/data/templates:ro   # 放待切换的新只读镜像
  - diff-disk-data:/data
```

换模板时把同样大小的新镜像放进挂载的模板目录，再调用
`POST /v1/template/switch` 指向它即可；服务会把镜像复制进数据卷内受管的
`templates/` 目录，切换提交后外部挂载即可解除。

也可直接本地运行：

```bash
pip install -r requirements.txt
export DIFF_DISK_DATA=./data DIFF_DISK_TEMPLATE=./template.img
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DIFF_DISK_DATA` | `/data` | 元数据与 chunk 的数据目录 |
| `DIFF_DISK_TEMPLATE` | `/data/template.img` | 只读模板镜像路径 |
| `DIFF_DISK_GC_BATCH` | `256` | 回收单批搬迁的块数 |
| `DIFF_DISK_MAX_BODY_BYTES` | `16384` | 单次请求体大小上限 |
| `AUTO_CREATE_TEMPLATE` | `false` | 模板缺失时是否自动创建（演示用） |
| `TEMPLATE_SIZE` | `64M` | 自动创建模板的大小 |

## HTTP API

### 块操作（原始字节，4 KiB）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/v1/blocks/{index}` | 读一个块，返回 `application/octet-stream`，响应头 `X-Block-State` 为 `template`/`data`/`discarded` |
| `PUT` | `/v1/blocks/{index}` | 写一个块，请求体必须恰好 4096 字节 |
| `POST` | `/v1/blocks/{index}/discard` | 丢弃一个块（重写前读零） |
| `GET` | `/v1/blocks/{index}/status` | 只查块状态 |
| `GET` | `/v1/blocks/{index}/data` | JSON 形式读块（base64） |
| `POST` | `/v1/blocks/batch` | 批量写/丢弃，见下 |
| `POST` | `/v1/blocks/discard` | 批量丢弃，请求体 `{"indices":[...]}` |

批量写/丢弃请求体：

```json
{
  "actions": [
    {"index": 20, "data": "<base64，解码后恰好 4096 字节>"},
    {"index": 22, "discard": true}
  ]
}
```

### 回收操作

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/v1/gc/start` | 发起一次回收，立即返回运行记录（后台执行）；已有运行或换模板进行中时返回 409 |
| `GET` | `/v1/gc/runs` | 回收运行历史 |
| `GET` | `/v1/gc/runs/{id}` | 查询单次回收状态：`running`/`done`/`failed` |
| `POST` | `/v1/gc/runs/{id}/retry` | 重试失败的回收，已确认的写入/丢弃不受影响 |

### 换模板操作

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/v1/template` | 当前活动模板镜像信息（受管路径、大小、块数、是否有换模板在跑） |
| `POST` | `/v1/template/switch` | 发起换模板，请求体 `{"path": "<新只读镜像路径>"}`，镜像必须与当前模板**同样大小**；后台执行，立即返回运行记录 |
| `GET` | `/v1/template/switches` | 换模板运行历史 |
| `GET` | `/v1/template/switches/{id}` | 查询单次换模板状态：`running`/`done`/`failed` |
| `POST` | `/v1/template/switches/{id}/retry` | 重试失败/中断的换模板，生效前旧模板一直可用 |

换模板请求体：

```json
{"path": "/data/templates/template-new.img"}
```

运行记录里的 `blocks_equal` / `blocks_copied` 分别是“内容相同直接改读新镜像”的块数
和“有差别、把旧值留到差分盘”的块数。错误码：路径不存在、不是普通文件、大小不一致、
与当前模板是同一文件 → `400 BadTemplateImage`；换模板与 GC 同时发起 →
`409 TemplateSwitchConflict`（或 `GCConflict`）。

### 元信息

- `GET /health`：健康检查（含块数、块大小、GC 是否运行中、换模板是否运行中）
- `GET /v1/stats`：块状态计数、各 chunk 占用、`live_bytes`/`garbage_bytes`

### curl 示例

```bash
# 读模板块
curl -s http://localhost:8000/v1/blocks/10 -o block10.bin -D -

# 写块（恰好 4096 字节）
head -c 4096 /dev/urandom > blk.bin
curl -s -X PUT --data-binary @blk.bin \
  -H 'Content-Type: application/octet-stream' \
  http://localhost:8000/v1/blocks/5 -o /dev/null

# 丢弃 -> 读零
curl -s -X POST http://localhost:8000/v1/blocks/5/discard
curl -s http://localhost:8000/v1/blocks/5 | xxd | head -2

# 发起回收并轮询
RID=$(curl -s -X POST http://localhost:8000/v1/gc/start | python3 -c 'import sys,json;print(json.load(sys.stdin)["run_id"])')
watch -n1 "curl -s http://localhost:8000/v1/gc/runs/$RID"

# 失败后重试
curl -s -X POST http://localhost:8000/v1/gc/runs/$RID/retry

# 更换底层只读模板（新镜像必须与当前模板同样大小）
SID=$(curl -s -X POST http://localhost:8000/v1/template/switch \
  -H 'Content-Type: application/json' \
  -d '{"path":"/data/templates/template-new.img"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["switch_id"])')
watch -n1 "curl -s http://localhost:8000/v1/template/switches/$SID"

# 换模板失败/中断后重试（生效前旧模板一直在用）
curl -s -X POST http://localhost:8000/v1/template/switches/$SID/retry
```

## 测试

```bash
pip install -r requirements.txt pytest httpx
PYTHONPATH=. python3 -m pytest tests/ -q
```

测试覆盖：模板读取与零填充、写/丢弃/重写生命周期、重启持久化、回收空间释放、
回收期间并发重写/丢弃的正确性、失败重试、模拟崩溃后续跑，以及全部 HTTP 接口；
换模板覆盖同尺寸校验、相同/差异块处理、比对期间客机并发读写与丢弃、失败重试、
中断后重启续跑、旧镜像移走后重启读盘，以及换模板与 GC 的互斥。
