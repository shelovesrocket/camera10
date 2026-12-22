'use strict';
const DEFAULT_INTERVAL = 10;       // шаг между снимками, с
const MIN_INTERVAL = 2;
const API = 'https://cloud-api.yandex.net/v1/disk/resources';
const PARALLEL = 2;                // сколько фото отправлять одновременно
const STALL = 20000;               // нет движения столько мс: соединение считаем мёртвым
const $ = id => document.getElementById(id);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const limit = (p, ms, what) => {
  let t;
  return Promise.race([p, new Promise((_, no) => { t = setTimeout(() => no(new Error(what)), ms); })])
    .finally(() => clearTimeout(t));
};

// ---------- настройки ----------
const cfg = {
  get token() { return localStorage.token || ''; },
  get folder() { return localStorage.folder || 'Camera'; },
  get interval() { return +localStorage.interval || DEFAULT_INTERVAL; },
  get count() { return +localStorage.count || 0; },          // 0: без ограничения
  get delay() { return +localStorage.delay || 0; },
  get size() { return +localStorage.size || 3840; },
};
let running = false, done = false, shots = 0, sent = 0, cameraError = '', cloudError = '', storeError = '';

// ---------- очередь на телефоне (IndexedDB: переживает перезапуск) ----------
let dbPromise;
const openDb = () => dbPromise ||= new Promise((ok, no) => {
  const r = indexedDB.open('camera10', 1);
  r.onupgradeneeded = () => r.result.createObjectStore('photos');
  r.onsuccess = () => { r.result.onclose = () => { dbPromise = null; }; ok(r.result); };
  r.onerror = () => no(r.error);
}).catch(e => { dbPromise = null; throw e; });

async function db(mode, action) {
  for (let attempt = 0; ; attempt++) {
    try {
      const base = await openDb();
      return await new Promise((ok, no) => {
        const tx = base.transaction('photos', mode);
        const req = action(tx.objectStore('photos'));
        tx.oncomplete = () => ok(req.result);
        tx.onabort = tx.onerror = () => no(tx.error || req.error || new Error('база'));
      });
    } catch (e) {               // iOS иногда рвёт связь с базой: открываем заново
      if (attempt || e?.name === 'QuotaExceededError') throw e;
      dbPromise = null;
    }
  }
}

const queue = [];                  // имена неотправленных фото, старые в начале
const memory = new Map();          // запас, если память телефона недоступна
const busy = new Set();

async function save(name, buf) {
  try {
    await db('readwrite', s => s.put(buf, name));
    storeError = '';
  } catch (e) {
    if (memory.size >= 10) { storeError = 'Память телефона заполнена, снимок не сохранён'; return; }
    memory.set(name, buf);
    storeError = 'Мало места в телефоне';
  }
  queue.push(name);
}
const load = async name => memory.get(name) || db('readonly', s => s.get(name));
async function forget(name) {
  if (!memory.delete(name)) await db('readwrite', s => s.delete(name));
  const i = queue.indexOf(name);
  if (i >= 0) queue.splice(i, 1);
}

// ---------- Яндекс Диск ----------
class CloudError extends Error { constructor(status, text) { super(text); this.status = status; } }
const explain = {
  401: 'Токен не подходит, нужен новый',
  403: 'Яндекс отказал в доступе',
  413: 'Файл слишком большой для Диска',
  423: 'Диск временно закрыт для записи',
  429: 'Яндекс просит подождать',
  507: 'На Яндекс Диске нет места',
};

async function api(method, path, query) {
  const stop = new AbortController(), t = setTimeout(() => stop.abort(), 15000);
  try {
    const r = await fetch(`${API}${path}?${new URLSearchParams(query)}`, {
      method, headers: { Authorization: 'OAuth ' + cfg.token }, signal: stop.signal, cache: 'no-store',
    });
    const body = await r.json().catch(() => ({}));
    if (!r.ok) throw new CloudError(r.status, explain[r.status] || `Ошибка Яндекса ${r.status}`);
    return body;
  } finally { clearTimeout(t); }
}

async function makeFolder() {
  let path = 'disk:';
  for (const part of cfg.folder.split('/').filter(Boolean)) {
    path += '/' + part;
    try { await api('PUT', '', { path }); }
    catch (e) { if (e.status !== 409) throw e; }      // 409: папка уже есть
  }
}

// Токен сюда не передаём: адрес уже одноразовый, а с лишним заголовком браузер запрос не пропустит.
const put = (url, blob) => new Promise((ok, no) => {
  const x = new XMLHttpRequest();
  let t;
  const alive = () => { clearTimeout(t); t = setTimeout(() => x.abort(), STALL); };
  x.open('PUT', url);
  x.setRequestHeader('Content-Type', 'application/octet-stream');
  x.upload.onprogress = x.upload.onload = alive;
  x.onload = () => x.status >= 200 && x.status < 300
    ? ok() : no(new CloudError(x.status, explain[x.status] || `Ошибка загрузки ${x.status}`));
  x.onerror = x.onabort = () => no(new Error('Нет связи'));
  x.onloadend = () => clearTimeout(t);
  alive();
  x.send(blob);
});

async function upload(name, buf) {
  const path = `disk:/${cfg.folder}/${name}`;
  const link = () => api('GET', '/upload', { path, overwrite: 'true' });
  let target;
  try { target = await link(); }
  catch (e) {
    if (e.status !== 409) throw e;                    // 409: папку удалили, создаём снова
    await makeFolder();
    target = await link();
  }
  try { await put(target.href, new Blob([buf])); }
  catch (e) {                                         // ответ мог потеряться, а файл дойти
    const got = await api('GET', '', { path, fields: 'size' }).catch(() => null);
    if (got?.size !== buf.byteLength) throw e;
  }
}

let active = 0, fails = 0, retryTimer;
function pump() {
  if (!cfg.token || retryTimer) return;
  while (active < PARALLEL) {
    // Сначала самое свежее фото, потом накопившиеся
    const name = queue.findLast(n => !busy.has(n));
    if (!name) return;
    active++; busy.add(name);
    sendOne(name).then(() => { fails = 0; cloudError = ''; }, e => {
      cloudError = e instanceof CloudError ? e.message : 'Нет связи, фото копятся в телефоне';
      fails++;
      retryTimer ||= setTimeout(wake, Math.min(15000, 1000 * 2 ** Math.min(fails, 4)));
    }).finally(() => { active--; busy.delete(name); show(); pump(); });
  }
}
async function sendOne(name) {
  const buf = await load(name);
  if (buf) { await upload(name, buf); localStorage.sent = ++sent; }
  await forget(name);
}
function wake() { clearTimeout(retryTimer); retryTimer = null; pump(); }
addEventListener('online', () => { fails = 0; wake(); });

// ---------- камера ----------
const video = $('video'), canvas = document.createElement('canvas');
const probe = Object.assign(document.createElement('canvas'), { width: 64, height: 64 })
  .getContext('2d', { willReadFrequently: true });
let stream, lastProbe = null, cameraBad = 0;

// У живой камеры всегда есть шум, поэтому полное совпадение пикселей значит, что картинка застыла.
// Чёрный кадр не считаем: так бывает в темноте.
function frozen() {
  probe.drawImage(video, (video.videoWidth - 64) / 2, (video.videoHeight - 64) / 2, 64, 64, 0, 0, 64, 64);
  const now = probe.getImageData(0, 0, 64, 64).data;
  const same = lastProbe && now.every((v, i) => v === lastProbe[i]);
  const dark = now.every((v, i) => i % 4 === 3 || v < 8);
  if (!same) lastProbe = now;
  return same && !dark;
}

async function openCamera() {
  stream?.getTracks().forEach(t => t.stop());
  stream = null; lastProbe = null;
  const w = cfg.size;
  const request = navigator.mediaDevices.getUserMedia({
    audio: false,
    video: { facingMode: { ideal: 'environment' }, width: { ideal: w }, height: { ideal: w * 9 / 16 }, frameRate: { ideal: 15 } },
  });
  let late = false;
  request.then(s => { if (late) s.getTracks().forEach(t => t.stop()); }, () => {});
  try { stream = await limit(request, 60000, 'Камера не отвечает'); }
  catch (e) { late = true; throw e; }
  video.srcObject = stream;
  await limit(video.play(), 10000, 'Камера не отвечает');
}

async function capture() {
  const track = stream?.getVideoTracks()[0];
  // После звонка iOS обычно сама возвращает камеру; открываем заново, если она закрыта или молчит 15 секунд
  if (!track || track.readyState === 'ended' || (cameraBad && Date.now() - cameraBad > 15000)) {
    cameraBad = 0;
    await openCamera();
  }
  if (video.paused) await limit(video.play(), 3000, 'Камера занята');
  for (let i = 0; !video.videoWidth || video.readyState < 2 || stream.getVideoTracks()[0].muted || frozen(); i++) {
    if (i > 20) throw new Error('Камера занята');
    await sleep(100);
  }
  const at = new Date();
  if (canvas.width !== video.videoWidth || canvas.height !== video.videoHeight) {
    canvas.width = video.videoWidth; canvas.height = video.videoHeight;
  }
  canvas.getContext('2d').drawImage(video, 0, 0);
  const blob = await limit(new Promise(r => canvas.toBlob(r, 'image/jpeg', 0.9)), 8000, 'Не удалось сохранить кадр');
  if (!blob) throw new Error('Не удалось сохранить кадр');
  await save(fileName(at), await blob.arrayBuffer());
  localStorage.shots = ++shots;
}
let lastName = localStorage.lastName || '', twin = +localStorage.twin || 0;   // помним и после перезапуска
function fileName(d) {
  const p = n => String(n).padStart(2, '0');
  const name = `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}_${p(d.getHours())}-${p(d.getMinutes())}-${p(d.getSeconds())}`;
  twin = name === lastName ? twin + 1 : 0;            // два снимка в одну секунду не должны затереть друг друга
  localStorage.lastName = lastName = name; localStorage.twin = twin;
  return name + (twin ? `-${twin}` : '') + '.jpg';
}

// ---------- съёмка ----------
let due = 0, shooting = false;
async function tick() {
  if (!running) return;
  show();
  if (done) return;
  if (shooting || document.hidden || Date.now() < due) return;
  shooting = true;
  try {
    await capture();
    cameraBad = 0; cameraError = '';
    do due += cfg.interval * 1000; while (due <= Date.now());    // держим ровный шаг, пропущенное не догоняем
    if (cfg.count && shots >= cfg.count) finish();
  } catch (e) {
    cameraBad ||= Date.now();
    cameraError = e.name === 'NotAllowedError' ? 'Нет доступа к камере' : e.message || 'Камера занята';
    due = Date.now() + 1000;                          // камера недоступна: пробуем каждую секунду
  } finally { shooting = false; }
  pump(); show();
}
setInterval(tick, 200);

function closeCamera() {
  stream?.getTracks().forEach(t => t.stop());
  stream = null; video.srcObject = null;
}
// Нужное число снято: камера больше не нужна, но экран горит, пока всё не загрузится
function finish() {
  done = true; localStorage.running = '';
  closeCamera();
  $('stop').textContent = 'Закрыть';
}

let wakeLock;
async function keepAwake() {
  if (done && !queue.length) { wakeLock?.release().catch(() => {}); wakeLock = null; return; }
  if (!running || document.hidden || (wakeLock && !wakeLock.released)) return;
  try { wakeLock = await navigator.wakeLock.request('screen'); } catch { /* поможет «Автоблокировка: Никогда» */ }
}
setInterval(keepAwake, 5000);
document.addEventListener('visibilitychange', () => { if (!document.hidden) { keepAwake(); wake(); } });

async function start(resumed) {
  const button = $('start');
  button.disabled = true; $('msg').textContent = 'Проверяю камеру и Диск…';
  try {
    navigator.storage?.persist?.().catch(() => {});
    if (!resumed) await openCamera();
    // Токен проверяем до старта. Нет сети: не беда, начинаем снимать и так
    if (!resumed) await makeFolder().catch(e => { if (e.status === 401 || e.status === 403) throw e; });
    running = true; localStorage.running = '1';
    if (!resumed) {
      localStorage.shots = localStorage.sent = 0;
      localStorage.begin = Date.now() + cfg.delay * 1000;     // помним, чтобы перезапуск не сбил отсчёт
    }
    shots = +localStorage.shots || 0; sent = +localStorage.sent || 0;
    done = false; $('stop').textContent = 'Остановить съёмку';
    if (cfg.count && shots >= cfg.count) finish();
    due = Math.max(Date.now(), +localStorage.begin || 0); cloudError = cameraError = '';
    $('setup').hidden = true; $('lock').hidden = false; $('msg').textContent = '';
    keepAwake(); wake(); tick();
  } catch (e) {
    closeCamera();
    $('msg').textContent = e.name === 'NotAllowedError' ? 'Разрешите доступ к камере и нажмите ещё раз.' : e.message;
  } finally { button.disabled = false; }
}
function stop() {
  running = done = false; localStorage.running = '';
  closeCamera();
  wakeLock?.release().catch(() => {}); wakeLock = null;
  $('lock').hidden = true; $('setup').hidden = false; $('stop').hidden = true;
  show();
}

function show() {
  $('rest').hidden = !queue.length;
  $('rest').textContent = `Ждут отправки: ${queue.length}. Не закрывайте приложение, пока они не загрузятся.`;
  if (!running) return;
  $('left').textContent = done ? '✓' : Math.max(0, Math.ceil((due - Date.now()) / 1000));
  const error = cameraError || storeError || cloudError;
  $('state').textContent = error || (done ? (queue.length ? 'Съёмка закончена, фото загружаются' : 'Готово, всё на Диске') : shots ? 'Съёмка идёт' : Date.now() < due ? 'До первого снимка' : 'Запуск камеры…');
  $('state').className = error ? 'bad' : '';
  $('nums').textContent = `Снято: ${shots}${cfg.count ? ' из ' + cfg.count : ''} · На Диске: ${sent} · Ждут: ${queue.length}`;
}

// ---------- защита от касаний ----------
let hold, relock;
const lock = $('lock');
lock.addEventListener('pointerdown', e => {
  if (e.target === $('stop')) return;
  clearTimeout(hold);
  if (!e.isPrimary) return;                           // ладонь или несколько пальцев не считаются
  hold = setTimeout(() => {
    $('stop').hidden = false;
    clearTimeout(relock);
    relock = setTimeout(() => { $('stop').hidden = true; }, 5000);
  }, 5000);
});
for (const type of ['pointerup', 'pointercancel']) addEventListener(type, () => clearTimeout(hold));
for (const type of ['touchstart', 'touchmove', 'gesturestart', 'contextmenu', 'dblclick'])
  lock.addEventListener(type, e => { if (e.target !== $('stop')) e.preventDefault(); }, { passive: false });
$('stop').onclick = stop;

// ---------- запуск ----------
$('token').value = cfg.token; $('folder').value = cfg.folder; $('size').value = cfg.size;
$('interval').value = cfg.interval; $('interval').min = MIN_INTERVAL; $('count').value = cfg.count || ''; $('delay').value = cfg.delay;
const whole = id => /^\s*\d+\s*$/.test($(id).value) ? +$(id).value : NaN;
const span = s => {
  const h = Math.floor(s / 3600), m = Math.floor(s % 3600 / 60);
  return [h && `${h} ч`, m && `${m} мин`, s % 60 && `${s % 60} с`].filter(Boolean).join(' ');
};
function plan() {
  const every = whole('interval'), n = whole('count'), wait = whole('delay') || 0;
  const begins = wait ? `Первый снимок через ${span(wait)} после запуска. ` : '';
  $('plan').textContent = begins + (every >= MIN_INTERVAL && n > 0
    ? `Съёмка займёт ${span(every * (n - 1)) || 'один кадр'}.`
    : 'Съёмка идёт, пока вы её не остановите.');
}
$('interval').oninput = $('count').oninput = $('delay').oninput = plan;
plan();
$('install').hidden = navigator.standalone !== false;
$('start').onclick = () => {
  const token = $('token').value.replace(/^.*access_token=|&.*$|^\s*OAuth\s+|\s/g, '');
  if (!token) { $('msg').textContent = 'Вставьте токен Яндекс Диска.'; return; }
  const every = whole('interval'), n = $('count').value.trim() || $('count').validity.badInput ? whole('count') : 0;
  if (!(every >= MIN_INTERVAL && every <= 3600)) { $('msg').textContent = `Интервал: целое число от ${MIN_INTERVAL} до 3600 секунд.`; return; }
  if (!(n >= 0 && n <= 100000)) { $('msg').textContent = 'Количество снимков: целое число или пустое поле.'; return; }
  const wait = $('delay').value.trim() || $('delay').validity.badInput ? whole('delay') : 0;
  if (!(wait >= 0 && wait <= 3600)) { $('msg').textContent = 'Задержка: целое число от 0 до 3600 секунд.'; return; }
  localStorage.delay = wait; localStorage.interval = every; localStorage.count = n;
  localStorage.token = token;
  localStorage.folder = $('folder').value.split('/').map(s => s.trim()).filter(Boolean).join('/') || 'Camera';
  localStorage.size = $('size').value;
  start(false);
};
db('readonly', s => s.getAllKeys()).then(names => { queue.unshift(...names); show(); wake(); }, () => {})
  .then(() => { if (localStorage.running && cfg.token) start(true); });   // перезапустилось само: продолжаем
if ('serviceWorker' in navigator) navigator.serviceWorker.register('sw.js').catch(() => {});
