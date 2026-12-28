# 片库

片库是一个独立的 Flask 站点，通过 `8001` 端口提供电影和剧集的浏览、搜索和播放。电影系列按 TMDB 合集 ID 归组，「本地选集」沿用原目录分类。与系列同名的旧目录入口会转到系列页，同一原目录的其他电影也能在那里找到。搜索依然可以找到单部电影。片库会扫描 `/Volumes/8TB/categorized` 和 `/Volumes/8TB/Series`。新增或移走片源后刷新页面即可。运行数据保存在 `data/film_library/`，包含独立的 SQLite 元数据。

## 启停

从仓库根目录运行，使用现有的 `.venv`、Flask 和 macOS 的 `screen`。

```sh
./film_library_server.sh --start
./film_library_server.sh --stop
./film_library_server.sh --restart
```

在本机打开 [片库](http://127.0.0.1:8001/)。启动脚本与 avideo 一样监听 `0.0.0.0`，同一局域网的设备可通过 `http://<Mac 的局域网 IP>:8001/` 打开。直接使用 Flask 时，可用 `FILM_LIBRARY_MEDIA` 和 `FILM_LIBRARY_DATA` 指定媒体盘根目录与运行数据目录。

电影和剧集共用播放器。浏览器能解码的片源可直接播放和拖动进度。网页播放进度保存在片库的 SQLite 中，同一片库的设备共用续播记录。首页和详情页提供续播，Dashboard 显示最近 4 个播放条目。直链包含保存的起播时间，支持媒体时间片段的播放器可以从该处开始。新的播放进度由片库网页播放器保存。

如果有画面没有声音，在播放器下方点「兼容音频」。片库会用 FFmpeg 保留原视频，将默认音轨实时转成 AAC 双声道。没有默认音轨时优先使用英语。浏览器会记住选择，识别到 BRAVIA 或 Android TV 时默认开启。兼容模式使用自己的进度条，可以拖动或按 30 秒快进快退。全屏时，遥控器左右键快进快退，上下键在进度条和按钮之间切换，返回键退出全屏。控制条上的「字幕」按钮逐个切换字幕。每次跳转都会从附近的关键帧重新开始播放，可能回退几秒。直链和 IINA 仍使用原文件。

其他格式可以在 macOS 用 IINA 播放，也可以复制流地址到外部播放器。浏览器字幕用 FFmpeg 和 FFprobe 将文本轨转换为 WebVTT。MKV 等文件的内嵌文本字幕会自动列在「字幕」菜单里，播放时按两分钟一段读取。ASS 的样式和图像字幕可用外部播放器查看。外挂字幕可以从播放页下载后在 IINA 中打开。

使用 IINA 回传进度时，在每台用于播放的 Mac 上加载本仓库的 `integrations/iina-avideo` 插件，然后在 IINA 的插件设置里启用。插件的「片库地址」填写实际使用的地址，例如 `http://10.0.0.30:8001`。本机也可使用 `http://127.0.0.1:8001`。从 Dashboard 点「用 IINA 打开」，或把片库直链粘贴进 IINA，插件会读取起播位置，并在播放、暂停和关闭时同步进度。

从仓库根目录安装或链接此插件：

```sh
/Applications/IINA.app/Contents/MacOS/iina-plugin link integrations/iina-avideo
```

## Dashboard

在运行片库的 Mac 上打开 [Dashboard](http://127.0.0.1:8001/dashboard)，可以上传文件、查看待刮削或已忽略的作品。电影可选填合集名，剧集需要填写对应的剧名目录。也可以从作品详情进入「管理作品」重新刮削资料或移除作品。

## 专题

「专题」可以包含多个电影系列，同一部电影可以加入多个专题。到 Dashboard 的「管理专题」新建专题，从片库选片，也可用 TMDB 编号添加尚未收录的电影。默认按上映日期编号。用「上移」「下移」进入手动顺序，随时可恢复上映顺序。

「漫威上映顺序」预置从《钢铁侠》到《蜘蛛侠：崭新之日》的 38 部已上映 MCU 院线电影，使用美国院线上映日期。缺片占用原来的序号。从专题进入播放时，「下一部」会继续到该专题的下一部可播放电影，并显示跳过了几部未收录作品。专题目录和播放信息都保存在片库中，电影文件仍按各自的电影系列编号。

移动到回收目录时，片库会在原媒体库下的 `.film-library-trash` 中保留视频及其相对路径。恢复时把视频移回原路径。字幕和封面仍留在原目录。

## 同步 TMDB

刮削会读取 `~/.ssh/tmdb.api.key` 里的 [TMDB API Read Access Token](https://developer.themoviedb.org/docs/authentication-application)。也可以通过 `FILM_LIBRARY_TMDB_TOKEN` 指定令牌，优先于文件。Dashboard 和命令行共用这套设置。

只有数字片名的电影会跳过自动刮削，并列在 Dashboard 的「已忽略刮削」中。确认片名并重命名文件后，可重新刮削。

```sh
.venv/bin/python -m film_library.metadata
```

首次同步补齐海报、简介、类别和演员。再次运行时跳过已匹配的作品。网页下次刷新时就会读到新数据。标题无法唯一匹配时，命令会打印本地作品编号，可指定 TMDB 编号后再同步。

```sh
.venv/bin/python -m film_library.metadata --list
.venv/bin/python -m film_library.metadata --work 本地作品编号 --tmdb-id TMDB编号
```

用 `--refresh` 更新已缓存的数据。同步资料后，可点击作品详情里的演员，查看片库中他参演的作品。

片库优先使用 TMDB 的中国大陆译名，并比较大陆、台湾和香港的地区默认海报。无法区分中文地区版本时，优先使用可用的原版、英文或无字海报。若只有各地区共用的海报，则显示该版本。

合集页按 TMDB 的上映日期编号，并列出硬盘里缺失的已上映电影。刮削成功的电影以官方片名命名，系列电影放在各自的系列目录内。视频关联的字幕和花絮也会移动。续播记录及已有媒体链接会保留。可用 `--metadata-only` 只更新资料。

旧缓存可以用 `.venv/bin/python -m film_library.metadata --collections` 更新 TMDB 合集和成员。要整理已有片源，可先预览文件变更，再加 `--apply` 执行：

```sh
.venv/bin/python -m film_library.organize
.venv/bin/python -m film_library.organize --apply
```

移动清单记录在 `data/film_library/organize-journal.jsonl`。
