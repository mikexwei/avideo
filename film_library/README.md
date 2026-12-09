# 片库

片库是一个独立的 Flask 站点，通过 `8001` 端口提供电影和剧集的浏览、搜索和播放。它在打开目录页面时只读扫描 `/Volumes/8TB/categorized` 和 `/Volumes/8TB/Series`。新增或移走片源后刷新页面即可。运行数据保存在 `data/film_library/`，包含独立的 SQLite 元数据和字幕缓存。

## 启停

从仓库根目录运行，使用现有的 `.venv`、Flask 和 macOS 的 `screen`。

```sh
./film_library_server.sh --start
./film_library_server.sh --stop
./film_library_server.sh --restart
```

在本机打开 [片库](http://127.0.0.1:8001/)。启动脚本与 avideo 一样监听 `0.0.0.0`，同一局域网的设备可通过 `http://<Mac 的局域网 IP>:8001/` 打开。直接使用 Flask 时，可用 `FILM_LIBRARY_MEDIA` 和 `FILM_LIBRARY_DATA` 指定媒体盘根目录与运行数据目录。

电影和剧集共用播放器。浏览器能解码的片源可直接播放和拖动进度，网页播放进度保存在当前浏览器。其他格式可以在 macOS 用 IINA 播放，也可以复制流地址到外部播放器。浏览器字幕用 FFmpeg 和 FFprobe 将文本轨转换为 WebVTT。ASS 的样式和图像字幕可用外部播放器查看。外挂字幕可以从播放页下载后在 IINA 中打开。

## 同步 TMDB

申请 [TMDB API Read Access Token](https://developer.themoviedb.org/docs/authentication-application)，在当前 shell 中把它设为 `FILM_LIBRARY_TMDB_TOKEN`。同步命令会读取该变量。网页进程和仓库均无需保存令牌。

```sh
.venv/bin/python -m film_library.metadata
```

首次同步补齐海报、简介、类别和演员。再次运行时跳过已匹配的作品。网页下次刷新时就会读到新数据。标题无法唯一匹配时，命令会打印本地作品编号，可指定 TMDB 编号后再同步。

```sh
.venv/bin/python -m film_library.metadata --list
.venv/bin/python -m film_library.metadata --work 本地作品编号 --tmdb-id TMDB编号
```

用 `--refresh` 更新已缓存的数据。同步资料后，可点击作品详情里的演员，查看片库中他参演的作品。
