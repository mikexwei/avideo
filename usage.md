# Usage Guide

所有命令均在项目根目录下执行，使用 `.venv` 虚拟环境。

第三方 HTTP 客户端的接口清单和调用示例见[API 接入指南](docs/api-client-guide.md)。

---

## 初始化（首次运行）

```bash
# 安装依赖
pip install -r requirements.txt
playwright install chromium

# 初始化数据库（建表 + 迁移）
.venv/bin/python dal/schema.py
```

---

## 日常工作流

### 第一步：扫描本地文件

将磁盘上的视频文件扫描入库，提取番号、分集信息和文件元数据（size、mtime、birthtime）。

```bash
# 扫描 config.py 中配置的所有目录
.venv/bin/python core/scanner.py

# 或指定单个目录
.venv/bin/python core/scanner.py /Volumes/12TB
```

- 已入库的文件自动跳过（`INSERT OR IGNORE`）
- 新文件以 `PENDING` 状态入库，等待刮削

---

### 第二步：刮削视频元数据

从 JavDB 抓取标题、封面、演员、标签、评分等元数据。

**前置：注入登录 Cookie（首次 / Cookie 过期时操作）**

1. 在浏览器登录 JavDB，用 Cookie Editor 扩展导出为 JSON（不加密）
2. 将文件保存为项目根目录下的 `javdb_cookie.json`
3. 刮削器启动时会自动注入，无需其他操作

```bash
# 刮削 PENDING 状态（默认）
.venv/bin/python core/auto_scraper.py

# 重试 FAILED 状态
.venv/bin/python core/auto_scraper.py --status=failed
```

- 自动轮询所有指定状态的视频
- 队列清空后自动退出（跑完即退），不再常驻
- 内置随机延迟，防止触发 JavDB 封控

---

### 第三步：刮削演员头像

为没有头像的演员抓取头像和中文译名。

```bash
.venv/bin/python core/auto_actor_scraper.py
```

- 自动跳过已有头像的演员和 `is_ignored=1` 的男优
- 发现同一头像时自动合并重名演员记录
- 可与视频刮削同时运行（操作不同表，互不干扰）

---

### 第四步：翻译标题

调用本地 Ollama（gemma4:e4b）将日文标题翻译为中文。

```bash
# 只翻译尚未翻译的（默认）
.venv/bin/python utils/translate_titles.py

# 强制全量重新翻译
.venv/bin/python utils/translate_titles.py --retranslate

# 指定 Ollama 地址或模型
.venv/bin/python utils/translate_titles.py --host http://10.0.0.43:11434 --model gemma4:e4b
```

- 按 `title_jp` 去重，避免同番号多分集重复请求
- 翻译前自动去除番号、颜文字、特殊符号，保留日中英文字
- 不剥离女优名字（保留完整语义）
- prompt 风格：原味、简短、不做道德过滤
- 依赖 Ollama 服务（默认 `http://10.0.0.43:11434`），需提前确认可达

---

## 启动 Web 服务

```bash
.venv/bin/python -m flask --app web.backend.app run --host 0.0.0.0 --port 8000
```

访问 `http://localhost:8000`

### 播放记录和 MKV 字幕

影片详情的「播放记录」显示播放次数、最近播放时间、累计时长和最近 30 次的单次时长。影片库可按最后播放时间或累计播放时长排序。暂停和缓冲期间不计时。以 2× 播放 30 秒时，记录 30 秒观看时间。下载和普通文件直链读取不增加播放次数。

播放 MKV 时，Consumer 会用 `ffprobe` 和 `ffmpeg` 提取内嵌 SRT、ASS 等文本字幕。首次播放时等待提取完成，随后可通过「播放字幕」选择字幕或关闭。Mac 上可用 `brew install ffmpeg` 安装依赖。缓存位于 `data/subtitle_cache/`，同一文件的不同分集和替换后的文件使用各自的缓存。

### IINA 回传播放记录

使用支持正式插件系统的 IINA 1.4 或更高版本。用 IINA 自带的 `iina-plugin link integrations/iina-avideo` 从项目目录加载插件，然后重启 IINA 并在插件设置中启用。插件的「AVideo 地址」应与复制的播放直链的源地址一致，默认是 `http://localhost:8000`。用 IINA 打开该地址下的 AVideo 播放直链后，播放会话会回传到同一份影片历史。插件只向配置的 AVideo 地址发送记录。

同一插件也支持片库 `8001` 的播放直链。「片库地址」单独设置。片库的播放进度和续播位置详见 [片库说明](film_library/README.md)。

---

## 高级工具

### 系列翻译与聚合审核

影片保留原始系列名，同名影片共用一条系列记录。系统先查已有的简体译名，缺少时创建「翻译中」记录并提交异步任务。翻译失败的任务可以在服务管理的工作流列表重试。

进入「管理 → 系列聚合」，点击「生成系列聚合报告」。BGE-M3 只比较已完成的简体译名。管理员核对原名、译名和代表番号，可调整成员与最终名称，再点击「发布审核结果」应用归属。

发布前可点击「用已选草稿生成下一轮」。上轮草稿会作为完整的比较对象带入下一轮。报告只显示当前组名和未分组系列的译名。继续合并时，在「合并预览」填写新的组名。相似度大于 0.95 的候选会自动勾选加入草稿，也可以取消勾选。点击发布后才更新正式归属。

---

### 查找重复视频

找出数据库中 `(code, part)` 相同但有多个物理文件的重复记录。

```bash
.venv/bin/python utils/find_duplicates.py
```

---

### 修复分集标记

重新用扫描器的正则逻辑对数据库中已有记录的 `part` 字段进行校正。

```bash
.venv/bin/python utils/fix_db_parts.py
```

---

### 命令行翻译调试

交互式测试 Ollama 翻译效果。

```bash
.venv/bin/python utils/translate_cli.py
```

---

## 新视频入库标准流程

手动逐步：

```
有新视频到达磁盘
    ↓
python core/scanner.py          # 扫描，新文件入库为 PENDING
    ↓
python core/auto_scraper.py     # 刮削元数据（队列空即退）
    ↓
python core/auto_actor_scraper.py  # 刮演员头像（队列空即退）
    ↓
python utils/translate_titles.py   # 翻译未翻译的标题
```

或者用每日守护进程一次性跑完上述四步、并每天自动重跑：

```bash
nohup .venv/bin/python daily_pipeline.py > /dev/null 2>&1 &St@yeah.net@ h0me2024 好
k'k
tail -f data/logs/daily_pipeline.log
```

`daily_pipeline.py` 启动后每 24 小时跑一轮，任一步抛异常只记 log 不影响后续。

---

## 常见问题

**Q: 刮削时遇到 Cloudflare 拦截**
脚本会自动处理 5 秒盾和 18 岁确认弹窗。若长时间卡住，检查网络是否能正常访问 `javdb.com`。

**Q: 翻译脚本报连接错误**
用 `--host` 参数指定正确的 Ollama 地址，或确认默认地址 `http://10.0.0.43:11434` 可达。

**Q: 某部片子刮削失败（FAILED 状态）**
批量重试所有失败记录：
```bash
.venv/bin/python core/auto_scraper.py --status=failed
```
重试单条记录，手动重置状态后运行：
```bash
sqlite3 data/avideo.db "UPDATE videos SET scrape_status='PENDING' WHERE code='XXXXX';"
.venv/bin/python core/auto_scraper.py
```

**Q: 如何只对单个番号测试刮削**
修改 `core/scraper/video_scraper.py` 底部 `__main__` 块中的 `test_code`，直接运行该文件：
```bash
.venv/bin/python core/scraper/video_scraper.py
```
