"use strict";

const progressKey = "film-library.recent";
const read = (key, fallback) => {
  try { return JSON.parse(localStorage.getItem(key)) ?? fallback; }
  catch { return fallback; }
};
const write = (key, value) => {
  try { localStorage.setItem(key, JSON.stringify(value)); }
  catch { /* Playback still works if browser storage is unavailable. */ }
};

const recent = document.getElementById("resume-data");
if (recent) {
  const works = JSON.parse(recent.textContent);
  const list = document.getElementById("resume-list");
  for (const entry of read(progressKey, [])) {
    const work = works[entry.work];
    const episode = work?.episodes[entry.episode];
    const href = episode?.sources[entry.source];
    if (!href) continue;
    const card = document.createElement("a");
    card.className = "resume-card";
    card.href = href;
    if (work.art) {
      const art = document.createElement("img");
      art.src = work.art;
      art.alt = "";
      card.append(art);
    }
    const text = document.createElement("span");
    const title = document.createElement("strong");
    title.textContent = work.title;
    const subtitle = document.createElement("small");
    subtitle.textContent = `${episode.label} · ${Math.floor(entry.seconds / 60)} 分 ${Math.floor(entry.seconds % 60)} 秒`;
    text.append(title, subtitle);
    card.append(text);
    list.append(card);
    if (list.children.length === 6) break;
  }
  document.getElementById("resume").hidden = !list.children.length;
}

const resumeLink = document.getElementById("work-resume");
if (resumeLink) {
  const saved = read(progressKey, []).find(entry => entry.work === resumeLink.dataset.work);
  const episodes = JSON.parse(document.getElementById("work-episodes").textContent);
  const href = saved && episodes[saved.episode]?.[saved.source];
  if (href) {
    resumeLink.href = href;
    resumeLink.hidden = false;
  }
}

for (const button of document.querySelectorAll("[data-copy]")) {
  button.addEventListener("click", async () => {
    const url = new URL(button.dataset.copy, location.href).href;
    try {
      await navigator.clipboard.writeText(url);
      button.textContent = "已复制";
    } catch {
      window.prompt("播放链接", url);
    }
  });
}
const iina = document.getElementById("iina");
if (iina) {
  iina.href = "iina://open?url=" + encodeURIComponent(new URL(iina.dataset.media, location.href).href);
}

const player = document.getElementById("player");
if (player) {
  player.addEventListener("error", () => { document.getElementById("play-error").hidden = false; });
  if (player.error) document.getElementById("play-error").hidden = false;

  const { work, episode, source, asset } = player.dataset;
  const assetKey = "film-library.position." + work + "." + asset;
  if (work) {
    const restore = () => {
      const seconds = read(assetKey, 0);
      if (seconds > 0 && seconds < player.duration - 2) player.currentTime = seconds;
    };
    if (player.readyState >= 1) restore();
    else player.addEventListener("loadedmetadata", restore, { once: true });

    let previousSave = 0;
    const save = () => {
      if (!Number.isFinite(player.duration) || player.currentTime < 2) return;
      const latest = read(progressKey, []);
      if (player.ended) {
        write(assetKey, 0);
        write(progressKey, latest.filter(entry => entry.work !== work ||
          entry.episode !== episode || entry.source !== Number(source)));
        return;
      }
      write(assetKey, player.currentTime);
      write(progressKey, [{ work, episode, source: Number(source), seconds: player.currentTime },
        ...latest.filter(entry => entry.work !== work)].slice(0, 30));
      previousSave = Date.now();
    };
    player.addEventListener("timeupdate", () => {
      if (!player.paused && Date.now() - previousSave > 4000) save();
    });
    player.addEventListener("pause", save);
    player.addEventListener("ended", save);
    player.addEventListener("seeked", save);
    window.addEventListener("pagehide", save);
  }

  const select = document.getElementById("subtitle");
  const status = document.getElementById("subtitle-status");
  const loadEmbedded = document.getElementById("load-embedded");
  let activeTrack;
  const showStatus = message => {
    status.textContent = message;
    status.hidden = !message;
  };

  select.addEventListener("change", () => {
    showStatus("");
    if (activeTrack) {
      activeTrack.track.mode = "disabled";
      activeTrack.remove();
    }
    if (!select.value) return;
    const track = document.createElement("track");
    track.kind = "subtitles";
    track.label = select.selectedOptions[0].textContent;
    track.src = select.value;
    track.addEventListener("error", () => {
      if (track === activeTrack) showStatus("无法加载这条字幕，可以尝试用 IINA 播放。");
    });
    player.append(track);
    track.track.mode = "showing";
    activeTrack = track;
  });

  loadEmbedded.addEventListener("click", async () => {
    loadEmbedded.disabled = true;
    showStatus("正在读取内嵌字幕…");
    try {
      const response = await fetch(player.dataset.embedded);
      if (!response.ok) throw new Error();
      const payload = await response.json();
      for (const track of payload.tracks) select.add(new Option(track.label, track.url));
      showStatus(payload.tracks.length ? "已加入内嵌字幕，可以从列表选择。" : "没有可在网页显示的内嵌字幕。");
      loadEmbedded.hidden = true;
    } catch {
      showStatus("无法读取内嵌字幕，可以尝试用 IINA 播放。");
      loadEmbedded.disabled = false;
    }
  });
}

const upload = document.getElementById("film-upload");
if (upload) {
  const kind = upload.elements.kind;
  const group = upload.elements.group;
  kind.addEventListener("change", () => { group.required = kind.value === "series"; });
  upload.addEventListener("submit", event => {
    event.preventDefault();
    const file = upload.elements.video.files[0];
    if (!file) return;
    const button = upload.querySelector("button");
    const progress = upload.querySelector("progress");
    const status = document.getElementById("upload-status");
    const url = new URL(upload.action);
    url.search = new URLSearchParams({ kind: kind.value, group: group.value, name: file.name });
    button.disabled = true;
    progress.value = 0;
    progress.hidden = false;
    status.hidden = false;
    status.textContent = "正在上传…";
    const xhr = new XMLHttpRequest();
    xhr.open("POST", url);
    xhr.setRequestHeader("Content-Type", "application/octet-stream");
    xhr.setRequestHeader("X-Film-CSRF", upload.dataset.csrf);
    xhr.responseType = "json";
    xhr.upload.onprogress = event => {
      if (event.lengthComputable) progress.value = 100 * event.loaded / event.total;
    };
    xhr.onloadend = () => {
      if (xhr.status === 200 && xhr.response?.url) {
        location.assign(xhr.response.url);
      } else {
        status.textContent = xhr.response?.error || (xhr.status === 403 ? "页面已过期，请刷新后重试。" : "上传失败，请重试。");
        button.disabled = false;
        progress.hidden = true;
      }
    };
    xhr.send(file);
  });
}
