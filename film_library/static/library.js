"use strict";

const read = (key, fallback) => {
  try { return JSON.parse(localStorage.getItem(key)) ?? fallback; }
  catch { return fallback; }
};
const write = (key, value) => {
  try { localStorage.setItem(key, JSON.stringify(value)); }
  catch { /* Playback still works if browser storage is unavailable. */ }
};

const legacyKey = "film-library.recent";
const legacyProgress = read(legacyKey, []);
const resumeSection = document.getElementById("resume");
if (Array.isArray(legacyProgress) && legacyProgress.length) {
  fetch(document.body.dataset.importProgress, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(legacyProgress.slice(0, 30)),
    keepalive: true,
  }).then(response => {
    if (!response.ok) return;
    write(legacyKey, []);
    if (resumeSection) location.reload();
  }).catch(() => { /* Retry the import when another page is opened. */ });
}
if (resumeSection) {
  window.addEventListener("pageshow", event => {
    if (event.persisted) location.reload();
  });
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
for (const link of document.querySelectorAll("[data-iina]")) {
  link.href = "iina://open?url=" + encodeURIComponent(new URL(link.dataset.iina, location.href).href);
}

const player = document.getElementById("player");
if (player) {
  player.addEventListener("error", () => { document.getElementById("play-error").hidden = false; });
  if (player.error) document.getElementById("play-error").hidden = false;

  const { work, asset, start, save: endpoint, token } = player.dataset;
  if (work) {
    const assetKey = "film-library.position." + work + "." + asset;
    const direct = document.getElementById("player-direct");
    const copy = document.querySelector("[data-copy]");
    let started = false;
    let restoring = false;
    let lastSave = 0;
    let lastReport = "";
    const directAt = seconds => {
      const url = new URL(player.src);
      url.hash = seconds >= 1 ? "t=" + seconds.toFixed(1) : "";
      direct.href = copy.dataset.copy = url.href;
    };
    const restore = () => {
      const seconds = start === "" ? read(assetKey, 0) : Number(start);
      if (seconds > 0 && seconds < player.duration - 1) {
        restoring = true;
        player.currentTime = seconds;
        directAt(seconds);
      }
      if ("resume" in player.dataset) player.play().catch(() => {});
    };
    const save = () => {
      if (!started || restoring || !Number.isFinite(player.duration) || player.duration <= 0) return;
      const finished = player.ended;
      const seconds = Math.min(player.currentTime, player.duration);
      const body = JSON.stringify({ token, seconds, duration: player.duration, finished });
      if (body === lastReport) return;
      lastReport = body;
      lastSave = Date.now();
      write(assetKey, finished ? 0 : seconds);
      directAt(finished ? 0 : seconds);
      fetch(endpoint, {
        method: "POST", headers: { "Content-Type": "application/json" }, body, keepalive: true,
      }).then(response => {
        if (!response.ok && body === lastReport) lastReport = "";
      }).catch(() => {
        if (body === lastReport) lastReport = "";
      });
    };

    player.addEventListener("playing", () => { started = true; });
    player.addEventListener("seeked", () => {
      if (restoring) {
        restoring = false;
        return;
      }
      if (player.currentTime > 0) started = true;
      save();
    });
    player.addEventListener("timeupdate", () => {
      if (!player.paused && Date.now() - lastSave > 5000) save();
    });
    player.addEventListener("pause", save);
    player.addEventListener("ended", save);
    direct.addEventListener("click", save);
    copy.addEventListener("click", save, { capture: true });
    window.addEventListener("pagehide", save);
    if (player.readyState >= 1) restore();
    else player.addEventListener("loadedmetadata", restore, { once: true });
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
    xhr.upload.onload = () => { status.textContent = "上传完成，正在获取 TMDB 资料并整理文件…"; };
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


for (const control of document.querySelectorAll("[data-click-token]")) {
  control.addEventListener("click", () => {
    if (!control.dataset.clickToken) return;
    const action = control.hasAttribute("data-iina") ? "IINA"
      : control.hasAttribute("data-copy") ? "复制链接" : "直连";
    fetch("/playback/click", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ token: control.dataset.clickToken, action }),
      keepalive: true,
    }).catch(() => {});
    const card = control.closest(".resume-card");
    if (card) card.parentElement.prepend(card);
  });
}

const entryDialog = document.querySelector("[data-entry-dialog]");
if (entryDialog) {
  const form = entryDialog.querySelector("form");
  const error = entryDialog.querySelector(".entry-error");
  document.querySelector("[data-entry-open]").addEventListener("click", () => {
    form.reset();
    error.textContent = "";
    entryDialog.showModal();
  });
  entryDialog.addEventListener("click", event => {
    if (event.target === entryDialog) entryDialog.close();
  });
  form.addEventListener("submit", async event => {
    event.preventDefault();
    try {
      const response = await fetch(form.action, { method: "POST", body: new FormData(form) });
      const data = await response.json();
      if (response.ok) {
        location.href = data.url;
        return;
      }
      error.textContent = data.error;
    } catch {
      error.textContent = "网络错误";
    }
    form.reset();
  });
}
