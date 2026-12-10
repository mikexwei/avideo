const { event, mpv, http, preferences, console: log } = iina;
let session, previous;

function send() {
  if (!session || session.watched < 1 || session.watched === session.sent) return;
  const current = session;
  const watched = Math.floor(current.watched);
  current.lastReport = Date.now();
  current.sent = current.watched;
  const data = {
    source: 'iina', started_at: current.started, last_played_at: current.lastPlayed,
    watched_ms: watched, position_ms: current.position, sequence: ++current.sequence
  };
  if (current.part) data.part = current.part;
  http.post(current.url, { data }).catch(() => {
    if (current === session && Math.floor(current.sent) === watched) current.sent = 0;
    log.log('AVideo 播放记录上报失败');
  });
}

function sample() {
  if (!session) return;
  const now = Date.now(), position = mpv.getNumber('time-pos'), rate = mpv.getNumber('speed') || 1;
  if (!Number.isFinite(position)) return;
  session.position = Math.max(0, Math.round(position * 1000));
  if (mpv.getFlag('pause') || mpv.getFlag('seeking') || mpv.getFlag('paused-for-cache')) {
    previous = null;
    return;
  }
  if (previous) {
    const elapsed = now - previous.now;
    const played = (position - previous.position) * 1000 / previous.rate;
    if (elapsed > 0 && elapsed < 2000 && played > 0 && played <= elapsed + 250) {
      session.watched += Math.min(played, elapsed);
      session.lastPlayed = now;
    }
  }
  previous = { now, position, rate };
}

function close() {
  send();
  session = previous = null;
}

event.on('iina.file-loaded', url => {
  close();
  const server = String(preferences.get('server') || '').trim().replace(/\/$/, '');
  if (!/^https?:\/\/[a-z0-9.:[\]-]+$/i.test(server) || typeof url !== 'string' ||
      !url.startsWith(server + '/')) return;
  const match = /^\/api\/videos\/([\w%-]+)\/stream(?:\.\w+)?(?:\?([^#]*))?$/.exec(url.slice(server.length));
  if (!match) return;
  const query = (match[2] || '').split('&');
  if (query.includes('download=1')) return;
  const part = query.map(item => /^part=(part0*[1-9][0-9]*)$/.exec(item)).find(Boolean)?.[1];
  const id = 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, char => {
    const random = Math.floor(Math.random() * 16);
    return (char === 'x' ? random : (random & 3) | 8).toString(16);
  });
  session = { url: server + '/api/videos/' + match[1] + '/playback/' + id, part,
    started: Date.now(), lastPlayed: 0, watched: 0, position: 0, sequence: 0, sent: 0, lastReport: 0 };
  sample();
});
event.on('mpv.seek', () => { previous = null; });
event.on('mpv.pause.changed', () => { sample(); send(); });
event.on('mpv.end-file', close);
event.on('iina.window-will-close', close);
setInterval(() => {
  if (!session) return;
  sample();
  if (Date.now() - session.lastReport >= 10_000) send();
}, 500);

let libraryPlayback;

function sampleLibrary(current) {
  const seconds = mpv.getNumber('time-pos');
  const duration = mpv.getNumber('duration');
  if (!Number.isFinite(seconds) || !Number.isFinite(duration) || seconds < 0 || duration <= 0) return;
  current.seconds = Math.min(seconds, duration);
  current.duration = duration;
}

function reportLibrary(current, finished = false) {
  if (!current?.report || !current.duration || (!current.seconds && !current.sent && !finished)) return;
  const key = finished ? 'finished' : current.seconds.toFixed(1);
  if (key === current.sent) return;
  current.sent = key;
  current.lastReport = Date.now();
  const data = { token: current.token, seconds: current.seconds.toFixed(3),
    duration: current.duration.toFixed(3), finished: finished ? '1' : '0' };
  current.queue = current.queue.then(() => http.post(current.report, {
    data, headers: { 'X-Film-Playback': 'iina' }
  })).catch(() => {
    if (current.sent === key) current.sent = null;
    log.log('片库播放进度同步失败');
  });
}

function closeLibrary(finished = false) {
  reportLibrary(libraryPlayback, finished);
  libraryPlayback = null;
}

event.on('iina.file-loaded', async url => {
  closeLibrary();
  if (typeof url !== 'string') return;
  const configured = String(preferences.get('filmLibrary') || '').trim().replace(/\/$/, '');
  const origins = [configured, 'http://127.0.0.1:8001', 'http://localhost:8001'];
  const origin = origins.find(value => /^https?:\/\/[a-z0-9.:[\]-]+$/i.test(value) && url.startsWith(value + '/'));
  if (!origin) return;
  const match = /^\/media\/(movie|series)\/([^?#]+)/.exec(url.slice(origin.length));
  if (!match) return;
  let name = match[2];
  try { name = decodeURIComponent(name); } catch { /* IINA can pass a decoded filename. */ }

  const current = { lastReport: Date.now(), queue: Promise.resolve() };
  libraryPlayback = current;
  try {
    const response = await http.get(origin + '/playback/iina', { params: { kind: match[1], name } });
    if (libraryPlayback !== current) return;
    const data = JSON.parse(response.text);
    if (typeof data.token !== 'string' || data.report !== '/playback/position') return;
    current.report = origin + data.report;
    current.token = data.token;
    sampleLibrary(current);
    if (Number.isFinite(data.seconds) && data.seconds >= 0 &&
        data.seconds < current.duration - 1 && Math.abs(data.seconds - current.seconds) > 1) {
      mpv.command('seek', [String(data.seconds), 'absolute+exact']);
    }
  } catch {
    log.log('无法读取片库续播位置');
  }
});

event.on('mpv.seek', () => {
  if (libraryPlayback) libraryPlayback.seeked = true;
});
event.on('mpv.playback-restart', () => {
  if (!libraryPlayback) return;
  sampleLibrary(libraryPlayback);
  if (libraryPlayback.seeked) {
    libraryPlayback.seeked = false;
    reportLibrary(libraryPlayback);
  }
});
event.on('mpv.pause.changed', () => {
  if (!libraryPlayback) return;
  sampleLibrary(libraryPlayback);
  reportLibrary(libraryPlayback);
});
event.on('mpv.end-file', () => {
  const current = libraryPlayback;
  closeLibrary(current?.duration > 0 && (mpv.getFlag('eof-reached') || current.duration - current.seconds < 1));
});
event.on('iina.window-will-close', () => closeLibrary());
setInterval(() => {
  if (!libraryPlayback || mpv.getFlag('seeking')) return;
  sampleLibrary(libraryPlayback);
  if (Date.now() - libraryPlayback.lastReport >= 5000) reportLibrary(libraryPlayback);
}, 500);
