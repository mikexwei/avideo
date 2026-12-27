# AVideo 上传客户端接入手册

本文档供外部客户端通过 HTTP API 向 AVideo 新增或替换视频文件。

完整接口清单见[第三方 HTTP API 接入指南](api-client-guide.md)。

## 1. 基本信息

- 服务地址示例：`http://10.0.0.30:8000`
- API 前缀：`/api`
- 上传接口仅供可信内网使用。签发限时分享链接需要密钥，见第 12 节。
- 单个上传请求最大为 50 GiB。
- 文件内容使用原始 HTTP body 上传，不使用 Base64。
- 自动新增是异步任务。手动新增和替换同步返回结果。
- 客户端应设置较长或无限的上传超时。

本文中的 `BASE_URL`：

```text
http://10.0.0.30:8000
```

## 2. 推荐工作流

```text
选择文件
  -> batch-check 检测番号和数据库状态
  -> 按影片分组
  -> NOT_FOUND: upload-part -> add-auto -> SSE
  -> ACTIVE:    POST /replace
  -> DELETED:   停止并交由用户处理
```

不要仅根据上传文件名决定新增或替换，必须先调用 `batch-check`。

## 3. 文件名要求

推荐使用以下格式：

```text
ABW-123.mp4
ABW-123-C.mp4
IPVR-179-U.part1.mp4
IPVR-179-U.part2.mp4
```

后缀含义：

| 后缀 | 含义 |
|---|---|
| 无后缀 | 有码、无字幕 |
| `-C` | 有码中文 |
| `-U` | 无码 |
| `-UC` | 无码中文 |

多 part 文件必须明确包含 `.partN`、`-partN` 或其他可识别的 part 标记。替换已有多 part 影片时，不允许省略 part。

## 4. 检测文件

### 请求

```http
POST /api/videos/batch-check
Content-Type: application/json
```

```json
{
  "filenames": [
    "IPVR-179-U.part2.mp4",
    "ABW-123-C.mp4"
  ]
}
```

### 响应示例

```json
[
  {
    "filename": "IPVR-179-U.part2.mp4",
    "code": "IPVR-179-U",
    "part": "part2",
    "db_code": "IPVR-179-U",
    "record_exists": true,
    "exists": true,
    "status": "ACTIVE",
    "scrape_status": "SUCCESS",
    "has_subtitle": true,
    "subtitle_type": "硬字幕",
    "subtitle_classification": "硬字幕",
    "is_uncensored": true,
    "uncensored_type": "LTX 无码破解",
    "original_path": "/Volumes/T71/avideo/IPVR/IPVR-179-U....part1.mp4",
    "db_parts": ["part1", "part2"]
  }
]
```

### 字段说明

| 字段 | 说明 |
|---|---|
| `filename` | 客户端提交的原始文件名 |
| `code` | 从文件名解析出的番号 |
| `part` | 解析出的 part；单文件通常为 `null` |
| `db_code` | 数据库中的真实番号；替换时必须使用此值 |
| `record_exists` | 数据库是否存在记录，包括已删除记录 |
| `exists` | 是否存在有效记录 |
| `status` | `ACTIVE`、`DELETED` 或 `NOT_FOUND` |
| `scrape_status` | 刮削状态 |
| `has_subtitle` | 是否包含字幕；无法解析文件名时为 `null` |
| `subtitle_type` | 与 `subtitle_classification` 相同。未分类的旧记录可为 `null` |
| `is_uncensored` | 是否无码；无法解析文件名时为 `null` |
| `uncensored_type` | 无码分类，例如 `JAV 无码破解`、`LADA 无码破解`、`LTX 无码破解`、`原装无码`；有码时为 `null` |
| `original_path` | 当前文件路径 |
| `db_parts` | 数据库中已有的 part 列表 |
| `error` | 文件名无法解析时的错误 |

`ABW-123`、`ABW-123-C`、`ABW-123-U` 和 `ABW-123-UC` 在检测阶段会按同一基础番号匹配。因此，替换请求必须使用响应中的 `db_code`，不能直接使用 `code`。

## 5. 获取视频下载 URL

```http
GET /api/videos/START-656/download-url
Accept: application/json
```

番号不区分大小写，可以使用不带 `-C/-U/-UC` 的基础番号。单文件响应中的 `download_url` 可以直接交给浏览器或下载程序：

```json
{
  "input_code": "START-656",
  "code": "START-656-UC",
  "base_code": "START-656",
  "download_url": "http://10.0.0.30:8000/api/videos/START-656-UC/stream.mp4?download=1",
  "files": [
    {
      "part": null,
      "filename": "START-656-UC.title.mp4",
      "file_size": 123456789,
      "download_url": "http://10.0.0.30:8000/api/videos/START-656-UC/stream.mp4?download=1"
    }
  ]
}
```

多 part 影片的顶层 `download_url` 为 `null`，每个 part 的下载地址位于 `files` 数组中。

## 6. 获取可用 Volume

```http
GET /api/config/media-libraries
```

```bash
curl -s "$BASE_URL/api/config/media-libraries"
```

新增影片时，`volume_path` 必须是该接口返回的完整路径之一。替换影片不需要选择 Volume，文件会写入原文件所在目录。

## 7. 新增影片

新增分为三步：创建上传组、上传文件、启动自动处理。

### 7.1 创建 upload_id

客户端生成标准 UUID。一个 `upload_id` 只能包含同一个影片番号的文件。

```text
550e8400-e29b-41d4-a716-446655440000
```

不同番号必须使用不同的 `upload_id`。

### 7.2 上传文件

```http
POST /api/videos/upload-part
X-Upload-Id: <UUID>
X-Volume-Path: /Volumes/T71/avideo
X-Dest-Name: IPVR-179-U.part1.mp4
X-File-Size: 6136402186

<raw file bytes>
```

成功响应：

```json
{"ok": true, "name": "IPVR-179-U.part1.mp4"}
```

`X-File-Size` 必须与实际收到的字节数一致。否则服务器删除临时文件并返回 `400`。

包含中文或特殊字符的 `X-Dest-Name`、`X-Volume-Path` 应使用 URL percent-encoding。服务端会执行 URL decode。

### 7.3 多 part 上传

多 part 使用相同 `upload_id`，每个文件分别调用一次 `upload-part`：

```text
upload_id=A
  IPVR-179-U.part1.mp4
  IPVR-179-U.part2.mp4

upload_id=B
  ABW-123-C.mp4
```

只有所有 part 上传成功后，才能调用 `add-auto`。

### 7.4 启动自动处理

```http
POST /api/videos/add-auto
Content-Type: application/json
```

```json
{
  "upload_id": "550e8400-e29b-41d4-a716-446655440000",
  "volume_path": "/Volumes/T71/avideo",
  "uncensored_crack_tag": "LTX 无码破解",
  "subtitle_classification": "外挂音频字幕",
  "tags": ["單體作品"]
}
```

响应：

```json
{"job_id": "550e8400-e29b-41d4-a716-446655440000"}
```

标签允许值：

| 字段 | 允许值 |
|---|---|
| `uncensored_crack_tag` | `""`、`"JAV 无码破解"`、`"LADA 无码破解"`、`"LTX 无码破解"` |
| `subtitle_classification` | `硬字幕`、`外挂 OCR 字幕`、`外挂音频字幕`、`无字幕`。显式传非法值返回 `400` |
| `tags` | 数据库中已存在的普通标签名称数组。字幕标签使用专用字段 |

`tags` 是附加操作，不会清除刮削得到的其他标签。接口不会自动创建通用标签；数组中任一名称不存在时返回 `400`：

```json
{"error":"unknown tags","tags":["不存在的标签"]}
```

可通过 `GET /api/tags/all` 获取当前所有可用标签。

重要：有码影片必须显式发送：

```json
"uncensored_crack_tag": ""
```

如果完全省略 `uncensored_crack_tag`，服务端默认使用 `LTX 无码破解`。

### 7.5 监听处理进度

```http
GET /api/jobs/<job_id>/stream
Accept: text/event-stream
```

这是 SSE 流。每条消息格式如下：

```text
data: {"step":"scrape","status":"running","message":"刮削影片信息（JavDB）…"}

data: {"step":"done","status":"done","message":"全部完成","code":"IPVR-179-U"}
```

终止事件：

- `step == "done"`：成功
- `step == "error"`：失败

`step == "ping"` 是保活消息，应忽略。

任务和事件会持久化。连接中断后可用 `Last-Event-ID` 请求头或 `?after=<事件 ID>` 续读，也可用 `GET /api/jobs/<job_id>` 查询任务状态。

需要分享链接时，在连接 SSE 的请求中加入 `X-AVideo-Share-Key`，重连时也要携带。成功事件示例（链接已缩写）如下。

```text
data: {"step":"done","status":"done","message":"全部完成","code":"IPVR-179-U","share_url":"http://10.0.0.30:8000/share/<token>"}
```

## 8. 替换已有影片

替换前必须先执行 `batch-check`，并使用返回的：

- `db_code` 作为 URL 中的番号；
- `part` 作为替换目标；
- 已有影片属性作为标签默认值。

不要因为上传文件名缺少 `-U`、`-C` 或 `-UC`，自动清除数据库中已有的影片属性。

### 8.1 替换单文件或指定 part

```http
POST /api/videos/IPVR-179-U/replace?part=part2
X-Dest-Name: IPVR-179-U.神菜美舞.%5B标题%5D.mp4
X-File-Size: 8880789106
X-Part: part2
X-Subtitle-Classification: %E6%97%A0%E5%AD%97%E5%B9%95
X-Uncensored-Leaked: 1
X-Uncensored-Crack-Tag: LTX%20无码破解
X-Uncensored-Native: 0
X-Tags: %5B%5D

<raw file bytes>
```

后端按数据库里的番号、演员、标题和本次替换属性生成标准文件名，并按 `X-Part` 添加分集。替换请求的 `X-Dest-Name` 用于读取扩展名，并在省略分类时从上传文件番号推导默认值。可以直接传原文件名。

成功响应包含更新后的影片详情：

```json
{
  "ok": true,
  "code": "IPVR-179-U",
  "parts": []
}
```

### 8.2 替换请求字段

| Header | 必填 | 说明 |
|---|---:|---|
| `X-Dest-Name` | 是 | 上传文件名，替换时只读取扩展名。特殊字符需要 URL 编码 |
| `X-File-Size` | 是 | 文件字节数，必须大于 0 |
| `X-Part` | 多 part 必填 | 例如 `part2` |
| `X-AVideo-Share-Key` | 否 | 需要限时分享链接时提供。成功后从响应顶层读取 `share_url` |
| `X-Subtitle-Classification` | 建议 | 四种合法分类之一。省略时按上传文件番号后缀取默认值 |
| `X-Uncensored-Leaked` | 是 | 破解无码为 `1` |
| `X-Uncensored-Crack-Tag` | 建议 | 空或具体破解类型 |
| `X-Uncensored-Native` | 是 | 原装无码为 `1` |
| `X-Tags` | 否 | URL 编码后的 JSON 标签名称数组；标签必须已存在 |
| `X-Replace-Whole` | 否 | `1` 表示用单文件替换整个 multipart 影片 |

URL 查询参数 `part` 表示数据库中要被替换的原 part；`X-Part` 表示新文件保存后的 part。通常两者相同。

### 8.3 用单文件替换整个 multipart 影片

```http
POST /api/videos/ABW-123-C/replace?part=part1
X-Replace-Whole: 1
```

该操作会删除同番号的其他 part 文件和数据库记录，属于破坏性操作。客户端必须要求用户明确确认。

### 8.4 用多个文件替换整部影片

上传的 part 与数据库不一致时使用，例如原影片没有 part（`ABC-123`），新文件是 `ABC-123.part1`、`ABC-123.part2`；或原来 2 个 part，现在换成 3 个。

1. 生成新的 `upload_id`，按第 7.2 节逐个调用 `upload-part`。`X-Volume-Path` 必须是影片原文件所在的媒体库，即 `batch-check` 返回的 `original_path` 所在的 volume。
2. 调用一次：

```http
POST /api/videos/ABC-123/replace-parts
Content-Type: application/json

{
  "upload_id": "<同一批次的 UUID>",
  "volume_path": "/Volumes/T7/avideo",
  "subtitle_classification": "无字幕",
  "uncensored_leaked": false,
  "uncensored_crack_tag": "",
  "uncensored_native": false,
  "tags": []
}
```

服务端按暂存文件名排序，依次保存为 `part1`、`part2`……，并在一次提交中更新数据库：保留原有元数据、演员和标签，多出的旧 part 记录会被删除，旧文件在成功后删除。任一步失败都会恢复原文件和原记录。至少需要 2 个文件；单文件替换整部请用第 8.3 节。

字段含义同第 8.2 节的同名请求头，均可省略：省略 `subtitle_classification` 时按第一个文件的番号后缀取默认值；`uncensored_leaked` 和 `uncensored_native` 都省略时，按第一个文件番号是否带 `-U`/`-UC` 判断。成功响应与 `/replace` 相同；需要分享链接时同样加 `X-AVideo-Share-Key`。

| 状态码 | 原因 |
|---|---|
| `400` | 少于 2 个文件、`upload_id` 或 `volume_path` 无效、暂存目录与影片不在同一硬盘、字幕分类或标签无效 |
| `404` | 影片不存在或原文件缺失 |
| `409` | 目标文件名已被其他文件占用，或原文件在上传期间发生变化 |

## 9. 批量处理规则

服务端没有单一的“批量上传并全部处理”端点。客户端负责调度。

推荐算法：

1. 将所有文件名提交给 `batch-check`。
2. 拒绝所有带 `error` 的项目。
3. `DELETED` 项目停止处理，提示人工确认。
4. 替换项目按 `db_code` 分组；新增项目按 `code` 分组。
5. 同一个影片的多个 part 必须放在同一组。
6. 新增组各自创建一个 `upload_id`，依次上传各 part，然后调用一次 `add-auto`。
7. 替换组对每个 part 分别调用一次 `/replace`。上传的 part 与 `db_parts` 不一致时（如 `db_parts` 为 `[null]`，上传 part1、part2），改用第 8.4 节的 `replace-parts`。
8. 同一番号的替换请求顺序执行，不要并发修改同一影片。
9. 不同番号可以有限并发，建议并发数不超过 2，避免磁盘和刮削浏览器过载。
10. 单项失败不应阻止其他番号继续处理，但必须保留失败原因。

伪代码：

```text
results = batchCheck(files)
groups = groupResults(results)

for group in groups:
    if group.status == DELETED or group.hasError:
        reportAndSkip(group)
        continue
    else if group.exists:
        for file in group.files sequentially:
            result = replace(db_code=group.db_code, part=file.part, file=file, shareKey=key)
            group.db_code = result.code
    else:
        upload_id = uuid()
        for file in group.files sequentially:
            uploadPart(upload_id, file)
        job_id = addAuto(upload_id, group.options)
        result = waitForSSE(job_id, shareKey=key)
    if result.share_url:
        sendLink(result.share_url)
    else:
        reportMissingShareLink(group)
```

## 10. curl 示例

### 新增单文件

以下命令适用于 macOS：

```bash
BASE_URL='http://10.0.0.30:8000'
VOLUME='/Volumes/12TB/avideo'
FILE='ABW-123-C.mp4'
UPLOAD_ID=$(uuidgen | tr 'A-F' 'a-f')
SIZE=$(stat -f%z "$FILE")

curl --fail-with-body \
  -X POST "$BASE_URL/api/videos/upload-part" \
  -H "X-Upload-Id: $UPLOAD_ID" \
  -H "X-Volume-Path: $VOLUME" \
  -H "X-Dest-Name: $FILE" \
  -H "X-File-Size: $SIZE" \
  --data-binary "@$FILE"

RESPONSE=$(curl --fail-with-body -s \
  -X POST "$BASE_URL/api/videos/add-auto" \
  -H 'Content-Type: application/json' \
  -d "{
    \"upload_id\": \"$UPLOAD_ID\",
    \"volume_path\": \"$VOLUME\",
    \"uncensored_crack_tag\": \"\",
    \"subtitle_classification\": \"硬字幕\"
  }")

JOB_ID=$(printf '%s' "$RESPONSE" | jq -r '.job_id')
curl -N "$BASE_URL/api/jobs/$JOB_ID/stream"
```

Linux 获取文件大小应使用：

```bash
SIZE=$(stat -c%s "$FILE")
```

### 新增 multipart

```bash
UPLOAD_ID=$(uuidgen | tr 'A-F' 'a-f')

for FILE in IPVR-179-U.part1.mp4 IPVR-179-U.part2.mp4; do
  SIZE=$(stat -f%z "$FILE")
  curl --fail-with-body \
    -X POST "$BASE_URL/api/videos/upload-part" \
    -H "X-Upload-Id: $UPLOAD_ID" \
    -H "X-Volume-Path: /Volumes/T71/avideo" \
    -H "X-Dest-Name: $FILE" \
    -H "X-File-Size: $SIZE" \
    --data-binary "@$FILE" || exit 1
done
```

上传完成后对该 `UPLOAD_ID` 调用一次 `add-auto`。

## 11. HTTP 状态与重试

| 状态 | 含义 | 客户端处理 |
|---|---|---|
| `200` | 成功 | 继续下一步 |
| `202` | 自动新增已受理 | 保存 `job_id`，监听 SSE 或轮询任务 |
| `400` | 参数、文件名、大小或标签错误 | 修正请求，不自动重试 |
| `404` | 影片、任务或 part 不存在 | 重新执行检测 |
| `409` | 路径或数据库目标冲突 | 停止并要求人工处理 |
| `413` | 请求超过 50 GiB | 不可通过当前接口上传该文件 |
| `500` | 服务端或文件操作失败 | 记录响应；确认状态后再决定是否重试 |

上传连接中断后，普通上传可用相同 `upload_id` 和文件名从头覆盖临时文件。上传不支持断点续传。

不要在不知道 `add-auto` 是否已启动的情况下盲目重复提交。应先检查影片详情：

```http
GET /api/videos/<code>
Accept: application/json
```

## 12. 客户端完成条件

自动新增以 SSE 的 `step: done` 或任务查询的 `status: DONE` 为准。`add-auto` 返回的 HTTP 202 仅表示任务已提交。

### 免验证分享链接（10 分钟）

上传应用的服务端读取 AVideo 服务器上 `~/.config/avideo/share.key` 中的密钥（去掉末尾换行），在下表所列的请求中加上请求头 `X-AVideo-Share-Key`。只在可信网络或 HTTPS 下传输密钥，切勿把密钥写入前端、链接或代码仓库。

| 场景 | 带密钥的请求 | 读取 `share_url` 的位置 |
|---|---|---|
| 自动新增 | `GET /api/jobs/<job_id>/stream` | 最后的 `step: done` 事件 |
| 自动新增（轮询） | `GET /api/jobs/<job_id>` | `status: DONE` 响应 |
| 手动新增 | `POST /api/videos/add-manual` | 成功响应 |
| 替换 | `POST /api/videos/<code>/replace` | 成功响应 |

**自动新增示例**。上传应用和 AVideo 运行在同一台 Mac、使用同一用户时，可以直接读取密钥文件。若部署在其他机器上，请通过应用的密钥配置注入 `AVIDEO_SHARE_KEY`，跳过第一行。沿用第 10 节的 `BASE_URL` 和 `JOB_ID`，在任务完成后执行以下命令。

```sh
AVIDEO_SHARE_KEY=$(cat "$HOME/.config/avideo/share.key")
curl -fsS -H "X-AVideo-Share-Key: $AVIDEO_SHARE_KEY" "$BASE_URL/api/jobs/$JOB_ID" |
  jq -er 'select(.status == "DONE") | .share_url // empty'
```

**手动新增示例**。带密钥的 `add-manual` 成功响应如下，链接已缩写。

```json
{"codes":["WEST-001"],"share_url":"http://10.0.0.30:8000/share/<token>"}
```

**交付与排错**

- 直接把返回的 `share_url` 发给用户。请求使用的 AVideo 地址应能从用户设备访问。不要自行拼接 `/#/video/<code>`，该地址仍需通过入口验证。
- 成功响应没有 `share_url` 时，请检查密钥和携带请求头的步骤。不要重复上传或替换文件。自动新增可用原 `job_id` 带密钥重新查询。
- 链接从签发起 10 分钟内可重复打开，仅展示该影片的只读详情和播放器，不建立片库会话。过期后再次打开返回 404。已开始的播放不会中断，原有媒体 API 的访问规则不变。使用密钥重新查询已完成的自动上传任务会签发新链接。
- 替换影片在 `/replace` 返回 HTTP `200` 且 JSON 中 `ok: true` 后完成。响应中的 `code` 可能因标签选择发生变化，后续操作必须使用响应中的新番号。

## 13. 已知限制

- 不支持断点续传。
- 不支持查询上传临时文件的进度或列表。
- 异步任务状态持久化，可在服务重启后继续查询。
- `add-auto` 一次只能处理一个番号组。
- JavDB 刮削依赖服务端常驻浏览器状态。
- 上传本身无需认证。生成分享链接需要上述密钥。

## Three-process workflow update

Automatic upload performs file placement and initial database insertion synchronously, then returns HTTP 202 with the existing `job_id`. Batch and single-video rescrape also return 202. Continue using the existing SSE URL, or poll `GET /api/jobs/<job_id>` for status and result. Check HTTP success with a 2xx range rather than an exact 200 comparison for these operations.

Browser and model operations are asynchronous. A queued job can remain waiting while either background service is stopped or the browser is cooling down. Open `/admin` to view and control Event Consumer and Browser Service separately. Manual upload, replacement, deletion and local renaming retain their synchronous responses.

All LTX endpoints return HTTP 410 during this phase. General browser login operations have moved to `POST /api/admin/browser/login-status` and `POST /api/admin/browser/open-login`; both return 202 with a task ID and observe the browser cooldown.
