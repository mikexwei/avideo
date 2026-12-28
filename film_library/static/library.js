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
  const original = player.src;
  const audioButton = document.getElementById("compatible-audio");
  const audioKey = "film-library.compatible-audio";
  const preferAAC = read(audioKey, /BRAVIA|SonyTV|Sony.*SmartTV|Android TV/i.test(navigator.userAgent));
  const assetKey = "film-library.position." + work + "." + asset;
  let compatible = false;
  let offset = 0;
  let originalDuration = 0;
  let switching = false;
  let restoring = false;
  let wantPlay = false;
  let loading = 0;
  const frame = document.getElementById("player-frame");
  const bar = document.getElementById("player-bar");
  const toggle = document.getElementById("player-toggle");
  const seek = document.getElementById("player-seek");
  const time = document.getElementById("player-time");
  let seekTimer = 0;
  let idleTimer = 0;
  const clock = seconds => new Date((seconds || 0) * 1000).toISOString().slice(11, 19);
  const showTime = () => {
    const pending = seekTimer || switching;
    if (!pending) seek.value = player.currentTime + offset;
    time.textContent = clock(pending ? Number(seek.value) : player.currentTime + offset) + " / " + clock(originalDuration);
  };
  // The AAC stream is produced live and cannot be seeked, so every jump opens a new stream.
  const load = async (position, play) => {
    const turn = ++loading;
    restoring = false;
    switching = true;
    wantPlay = play;
    player.pause();
    document.getElementById("play-error").hidden = true;
    const url = new URL(original);
    let actual = 0;
    if (compatible) {
      url.searchParams.set("audio", "aac");
      url.searchParams.set("start", position.toFixed(3));
      seek.value = position;
      showTime();
      try {
        const response = await fetch(url.href + "&probe=1");
        if (!response.ok) throw new Error();
        const probe = await response.json();
        actual = probe.start;
        if (turn === loading && !Number.isFinite(originalDuration)) seek.max = originalDuration = probe.duration;
      } catch {
        actual = position;
      }
      if (turn !== loading) return;
    }
    offset = actual;
    player.src = url.href;
    player.addEventListener("loadedmetadata", () => {
      if (turn !== loading) return;
      if (!compatible && position < player.duration) player.currentTime = position;
      switching = false;
    }, { once: true });
    showSubtitle();
    if (wantPlay) player.play().catch(() => {});
  };
  const switchAudio = (position, play) => {
    if (!compatible) originalDuration = player.duration;
    compatible = !compatible;
    clearTimeout(seekTimer);
    seekTimer = 0;
    audioButton.textContent = compatible ? "切回原音" : "兼容音频";
    player.controls = !compatible;
    bar.hidden = !compatible;
    seek.max = originalDuration || 0;
    if (!compatible) setFull(false);
    load(position, play);
  };
  const playing = () => switching ? wantPlay : !player.paused;
  const position = () => switching && compatible ? Number(seek.value) : player.currentTime + offset;
  const togglePlay = () => {
    if (switching) wantPlay = !wantPlay;
    if (switching ? wantPlay : player.paused) player.play().catch(() => {});
    else player.pause();
  };
  audioButton.addEventListener("click", () => {
    switchAudio(position(), true);
    write(audioKey, compatible);
  });
  toggle.addEventListener("click", togglePlay);
  player.addEventListener("click", () => { if (compatible) togglePlay(); });
  player.addEventListener("play", () => { toggle.textContent = "暂停"; });
  player.addEventListener("pause", () => { toggle.textContent = "播放"; });
  player.addEventListener("timeupdate", () => { if (compatible) showTime(); });
  const seekSoon = () => {
    clearTimeout(seekTimer);
    // Remote controls send a change for every key press; wait for the last one.
    seekTimer = setTimeout(() => {
      seekTimer = 0;
      load(Math.min(Number(seek.value), Math.max(0, originalDuration - 5)), playing());
    }, 500);
    showTime();
  };
  seek.addEventListener("input", seekSoon);
  const jump = seconds => {
    seek.value = Number(seek.value) + seconds;
    seekSoon();
  };
  for (const button of bar.querySelectorAll("[data-jump]")) {
    button.addEventListener("click", () => jump(Number(button.dataset.jump)));
  }
  const wake = () => {
    frame.classList.remove("idle");
    clearTimeout(idleTimer);
    idleTimer = setTimeout(() => { if (!player.paused) frame.classList.add("idle"); }, 5000);
  };
  // TV browsers cover a real fullscreen video with their own controls, so fill the page instead.
  const pageOnly = /Android|BRAVIA|TV/i.test(navigator.userAgent);
  const fullButton = document.getElementById("player-fullscreen");
  const setFull = full => {
    if (full === frame.classList.contains("full")) return;
    frame.classList.toggle("full", full);
    document.body.style.overflow = full ? "hidden" : "";
    fullButton.textContent = full ? "退出全屏" : "全屏";
    if (full) {
      // Lets the remote's Back key leave fullscreen instead of the page.
      history.pushState({ full: true }, "");
      if (!pageOnly) frame.requestFullscreen().catch(() => {});
      toggle.focus();
    } else {
      if (history.state?.full) history.back();
      if (document.fullscreenElement) document.exitFullscreen();
    }
    wake();
  };
  fullButton.addEventListener("click", () => setFull(!frame.classList.contains("full")));
  window.addEventListener("popstate", () => setFull(false));
  document.addEventListener("fullscreenchange", () => {
    if (!compatible) return;
    if (!document.fullscreenElement) {
      if (!pageOnly) setFull(false);
    } else if (pageOnly) {
      document.exitFullscreen();
      setFull(true);
    }
  });
  for (const name of ["pointermove", "pointerdown", "focusin"]) frame.addEventListener(name, wake);
  document.addEventListener("keydown", event => {
    if (!frame.classList.contains("full")) return;
    const hidden = frame.classList.contains("idle");
    const focused = document.activeElement;
    const buttons = Array.from(bar.querySelectorAll("button:not(:disabled)"));
    const side = { ArrowLeft: -1, ArrowRight: 1 }[event.key];
    wake();
    if (event.key === "Escape") setFull(false);
    else if (side && (hidden || focused === seek)) {
      seek.focus();
      jump(side * 30);
    } else if (side) {
      const next = buttons.indexOf(focused) + side;
      buttons[Math.max(0, Math.min(buttons.length - 1, next))].focus();
    } else if (event.key === "ArrowUp") seek.focus();
    else if (event.key === "ArrowDown") {
      if (!buttons.includes(focused)) toggle.focus();
    } else if (event.key === "Enter" && (hidden || !buttons.includes(focused))) {
      toggle.focus();
      togglePlay();
    } else return;
    event.preventDefault();
  });
  const direct = document.getElementById("player-direct");
  const copy = document.querySelector("[data-copy]");
  const directAt = seconds => {
    const url = new URL(original);
    url.hash = seconds >= 1 ? "t=" + seconds.toFixed(1) : "";
    direct.href = copy.dataset.copy = url.href;
  };
  if (work) {
    let started = false;
    let lastSave = 0;
    let lastReport = "";
    const save = () => {
      const duration = compatible ? originalDuration : player.duration;
      if (!started || restoring || switching || !Number.isFinite(duration) || duration <= 0) return;
      const finished = player.ended;
      const seconds = Math.min(player.currentTime + offset, duration);
      const body = JSON.stringify({ token, seconds, duration, finished });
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
  }

  const select = document.getElementById("subtitle");
  const status = document.getElementById("subtitle-status");
  let activeTrack;
  const showStatus = message => {
    status.textContent = message;
    status.hidden = !message;
  };

  const embedded = new Set();
  let subtitleWindow = 0;
  let embeddedTrack;
  let embeddedSeen;
  let embeddedUntil = 0;
  let embeddedRequest = null;
  const cueSeconds = value => value.split(":").reduce((total, part) => total * 60 + Number(part), 0);
  const stopEmbedded = () => {
    embeddedRequest?.abort();
    embeddedRequest = null;
    if (!embeddedTrack) return;
    embeddedTrack.mode = "hidden";
    for (const cue of Array.from(embeddedTrack.cues)) embeddedTrack.removeCue(cue);
    embeddedTrack.mode = "disabled";
  };
  // Read embedded subtitles a window at a time, a little ahead of playback.
  const readEmbedded = async from => {
    const request = embeddedRequest = new AbortController();
    try {
      const response = await fetch(select.value + "?start=" + from.toFixed(3), { signal: request.signal });
      if (!response.ok) throw new Error();
      const text = await response.text();
      if (request !== embeddedRequest) return;
      for (const block of text.split(/\n{2,}/)) {
        const [timing, ...lines] = block.split("\n");
        const [begin, end] = timing.split(" --> ");
        if (!end || embeddedSeen.has(block)) continue;
        embeddedSeen.add(block);
        const startTime = cueSeconds(begin) - offset;
        const endTime = cueSeconds(end) - offset;
        if (endTime > 0) embeddedTrack.addCue(new VTTCue(Math.max(0, startTime), endTime, lines.join("\n")));
      }
      embeddedUntil = from + subtitleWindow;
      showStatus("");
    } catch {
      if (request !== embeddedRequest) return;
      embeddedUntil = Infinity;
      showStatus("无法加载这条字幕，可以重新选择，或用 IINA 播放。");
    }
    if (request === embeddedRequest) embeddedRequest = null;
  };
  const showEmbedded = () => {
    stopEmbedded();
    if (!embeddedTrack) embeddedTrack = player.addTextTrack("subtitles", "内嵌字幕");
    embeddedTrack.mode = "showing";
    embeddedSeen = new Set();
    showStatus("正在读取内嵌字幕…");
    readEmbedded(position());
  };
  player.addEventListener("timeupdate", () => {
    if (switching || embeddedRequest || !embedded.has(select.value)) return;
    const seconds = player.currentTime + offset;
    // Overlap windows slightly so no line is lost between them.
    if (seconds > embeddedUntil - subtitleWindow / 2) readEmbedded(Math.max(seconds, embeddedUntil - 5));
  });
  player.addEventListener("seeked", () => {
    if (!switching && !compatible && embedded.has(select.value)) showEmbedded();
  });

  const showSubtitle = () => {
    showStatus("");
    stopEmbedded();
    if (activeTrack) {
      activeTrack.track.mode = "disabled";
      activeTrack.remove();
      activeTrack = null;
    }
    if (!select.value) return;
    if (embedded.has(select.value)) {
      showEmbedded();
      return;
    }
    const track = document.createElement("track");
    track.kind = "subtitles";
    track.label = select.selectedOptions[0].textContent;
    track.src = select.value;
    track.addEventListener("load", () => {
      if (!offset || track !== activeTrack) return;
      for (const cue of Array.from(track.track.cues)) {
        if (cue.endTime <= offset) track.track.removeCue(cue);
        else {
          cue.startTime = Math.max(0, cue.startTime - offset);
          cue.endTime -= offset;
        }
      }
    });
    track.addEventListener("error", () => {
      if (track === activeTrack) showStatus("无法加载这条字幕，可以尝试用 IINA 播放。");
    });
    player.append(track);
    track.track.mode = "showing";
    activeTrack = track;
  };
  const subtitleButton = document.getElementById("player-subtitle");
  const labelSubtitle = () => {
    subtitleButton.disabled = select.options.length < 2;
    subtitleButton.textContent = subtitleButton.disabled ? "无可用字幕"
      : "字幕：" + (select.value ? select.selectedOptions[0].textContent : "关");
  };
  select.addEventListener("change", () => {
    showSubtitle();
    labelSubtitle();
  });
  subtitleButton.addEventListener("click", () => {
    select.selectedIndex = (select.selectedIndex + 1) % select.options.length;
    select.dispatchEvent(new Event("change"));
  });
  labelSubtitle();

  fetch(player.dataset.embedded).then(async response => {
    if (!response.ok) throw new Error();
    const payload = await response.json();
    subtitleWindow = payload.window;
    for (const track of payload.tracks) {
      embedded.add(track.url);
      select.add(new Option(track.label, track.url));
    }
    labelSubtitle();
    if (payload.images) showStatus("此片源有 " + payload.images + " 条图像字幕，网页无法显示，可以用 IINA 播放。");
    else if (select.options.length < 2) showStatus("此片源没有字幕。");
  }).catch(() => showStatus("无法读取内嵌字幕，可以尝试用 IINA 播放。"));

  const restore = () => {
    if (switching || compatible) return;
    const seconds = start === "" ? read(assetKey, 0) : Number(start);
    const position = seconds > 0 && seconds < player.duration - 1 ? seconds : 0;
    if (position) directAt(position);
    const play = "resume" in player.dataset || !player.paused;
    if (preferAAC) {
      switchAudio(position, play);
      return;
    }
    if (position) {
      restoring = true;
      player.currentTime = position;
    }
    if (play) player.play().catch(() => {});
  };
  if (player.readyState >= 1) restore();
  else player.addEventListener("loadedmetadata", restore, { once: true });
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
  if (entryDialog.hasAttribute("data-entry-auto")) entryDialog.showModal();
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
