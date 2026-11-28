"use strict";

const labels = {
  on: ["Спящий режим", [[false, "Включён"], [true, "Выключен"]]],
  night_shot: ["Ночное видение", [[0, "Авто"], [1, "Выключено"], [2, "Включено"]]],
  image_rollover: ["Поворот кадра", [[0, "0°"], [180, "180°"]]],
  time_watermark: ["Дата и время на кадре", [[false, "Выключены"], [true, "Включены"]]],
  wdr_mode: ["Широкий динамический диапазон", [[false, "Выключен"], [true, "Включён"]]],
  glimmer_full_color: ["Цвет при слабом свете", [[false, "Выключен"], [true, "Включён"]]],
  recording_mode: ["Запись", [[1, "Выключена"], [2, "Непрерывная"], [3, "По движению"]]],
  motion_tracking: ["Отслеживание движения", [[false, "Выключено"], [true, "Включено"]]],
};
const videoLabels = {
  waiting: "Ожидание видео",
  unavailable: "Нет сигнала",
  stale: "Кадр устарел",
  live: "В эфире",
};
const resultLabels = {
  acknowledged: "Команда принята камерой",
  confirmed: "Подтверждено камерой",
  device_rejected: "Камера отклонила запрос",
  camera_unavailable: "Камера недоступна",
  unconfirmed: "Камера не подтвердила значение",
  transport_error: "Ошибка связи с камерой",
  invalid_command: "Недопустимое значение",
  expired: "Срок запроса истёк",
  busy: "Дождитесь текущей операции",
  disconnected: "Связь с MQTT потеряна",
  timeout: "Камера не ответила вовремя",
};
const cards = new Map();
const controls = new Map();
const pending = new Set();
const outcome = new Map();
const cameraSelect = document.querySelector("#camera");
let selected;
let snapshot = {mqtt: false, cameras: {}};

function element(tag, text, className) {
  const el = document.createElement(tag);
  if (text !== undefined) el.textContent = text;
  if (className) el.className = className;
  return el;
}
function choose(source) {
  selected = source;
  cameraSelect.value = source;
  for (const [name, card] of cards) {
    const current = name === source;
    card.select.setAttribute("aria-pressed", String(current));
    card.root.classList.toggle("selected", current);
  }
  for (const control of controls.values()) {
    control.draft = false;
    control.input.value = "";
  }
  refreshControls();
}
function addCamera(source, displayName) {
  const root = element("article", undefined, "card");
  const screen = element("div", undefined, "video");
  const image = element("img");
  image.alt = `Превью ${displayName}`;
  image.hidden = true;
  const placeholder = element("span", videoLabels.waiting, "placeholder");
  screen.append(image, placeholder);
  const footer = element("footer");
  const select = element("button", displayName, "camera-name");
  select.type = "button";
  select.setAttribute("aria-label", `Настройки камеры ${displayName}`);
  select.addEventListener("click", () => choose(source));
  const signal = element("span", videoLabels.waiting, "signal");
  footer.append(select, signal);
  const pan = document.querySelector("#pan-controls").content.firstElementChild.cloneNode(true);
  pan.setAttribute("aria-label", `Поворот камеры ${displayName}`);
  const panButtons = pan.querySelectorAll("[data-pan]");
  for (const button of panButtons) {
    button.addEventListener("click", () => void sendCommand(source, "pan", button.dataset.pan));
  }
  const panResult = pan.querySelector("output");
  root.append(screen, footer, pan);
  document.querySelector(".cameras").append(root);
  cameraSelect.add(new Option(displayName, source));
  const card = {root, screen, image, placeholder, select, signal, panButtons, panResult, epoch: snapshot.epoch, sequence: "", url: ""};
  cards.set(source, card);
  void readFrames(source, card);
}
function addControls() {
  const container = document.querySelector("#controls");
  for (const [key, [title, options]] of Object.entries(labels)) {
    const box = element("div", undefined, "control");
    const label = element("label", title);
    const input = element("select");
    input.id = `property-${key}`;
    label.htmlFor = input.id;
    const unknown = new Option("Нет данных", "");
    unknown.disabled = true;
    input.add(unknown);
    for (const [value, caption] of options) input.add(new Option(caption, JSON.stringify(value)));
    const button = element("button", "Применить");
    button.type = "button";
    button.setAttribute("aria-label", `Применить: ${title}`);
    const output = element("output");
    output.setAttribute("aria-live", "polite");
    const control = {input, button, output, draft: false};
    controls.set(key, control);
    input.addEventListener("change", () => {
      control.draft = true;
      refreshControls();
    });
    button.addEventListener("click", () => void sendCommand(selected, key, JSON.parse(input.value), control));
    box.append(label, input);
    if (key !== "motion_tracking") box.append(button);
    box.append(output);
    container.append(box);
  }
}
function refreshControls() {
  const camera = snapshot.cameras[selected];
  for (const [source, card] of cards) {
    const info = snapshot.cameras[source];
    const disabled = !snapshot.mqtt || info?.status !== "online" || info.video !== "live" || pending.has(source);
    for (const button of card.panButtons) button.disabled = disabled;
    const pan = outcome.get(source);
    card.panResult.textContent = pan?.key !== "pan" ? ""
      : pan.status === "pending" ? "Отправка команды"
      : pan.status === "unconfirmed" ? "Проверьте положение камеры по видео"
      : resultLabels[pan.status] ?? "";
  }
  const settings = camera?.settings;
  const editor = document.querySelector("#settings-state");
  const fresh = new Set(camera?.settings_fresh ?? []);
  const known = Object.keys(settings ?? {}).length;
  editor.textContent = !snapshot.mqtt ? "Нет связи с MQTT"
    : camera?.status === "offline" ? "Шлюз камеры отключён"
    : known === 0 ? "Ожидание настроек от камеры"
    : fresh.size === 0 ? "Показаны последние известные значения"
    : fresh.size < Object.keys(labels).length ? "Камера вернула часть настроек"
    : "Все значения получены от камеры";
  for (const [key, control] of controls) {
    const {input, button, output} = control;
    const value = settings?.[key];
    const available = value !== undefined && snapshot.mqtt && camera.status === "online";
    const writable = key !== "motion_tracking";
    const busy = pending.has(selected);
    if (!control.draft || !available) {
      input.value = value === undefined ? "" : JSON.stringify(value);
      control.draft = false;
    }
    input.disabled = !available || !writable || busy;
    button.disabled = input.disabled;
    const update = outcome.get(selected);
    const status = update?.key === key ? update.status : "";
    const note = !writable ? "Только чтение"
      : status === "pending" ? "Ожидание подтверждения"
      : resultLabels[status] ?? "";
    const cached = value !== undefined && !fresh.has(key) ? "Последнее известное значение" : "";
    output.textContent = [note, cached].filter(Boolean).join(" · ");
    output.dataset.error = String(Boolean(status && !["pending", "confirmed"].includes(status)));
    output.dataset.confirmed = String(status === "confirmed");
  }
}
async function sendCommand(source, key, value, control) {
  if (!source || pending.has(source)) return;
  pending.add(source);
  outcome.set(source, {key, status: "pending"});
  refreshControls();
  let status = "disconnected";
  try {
    const response = await fetch(`/api/settings/${encodeURIComponent(source)}`, {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({[key]: value}),
      signal: AbortSignal.timeout(28000),
    });
    status = (await response.json()).status;
  } catch (error) {
    if (error.name === "TimeoutError") status = "timeout";
  } finally {
    pending.delete(source);
    outcome.set(source, {key, status});
    if (control && selected === source) control.draft = false;
    await refreshState();
  }
}
async function readFrames(source, card) {
  try {
    if (!document.hidden) {
      const response = await fetch(`/api/frame/${encodeURIComponent(source)}?after=${card.sequence}`, {
        headers: {"X-Xiaomiqtt-Preview": "1"},
        signal: AbortSignal.timeout(3500),
      });
      if (response.status === 200) {
        const blob = await response.blob();
        if (response.headers.get("X-Frame-Epoch") !== card.epoch) return;
        const url = URL.createObjectURL(blob);
        const previous = card.url;
        card.image.src = url;
        card.url = url;
        card.image.hidden = false;
        card.sequence = response.headers.get("X-Frame-Sequence");
        card.image.dataset.frame = card.sequence;
        card.placeholder.hidden = true;
        if (previous) URL.revokeObjectURL(previous);
      }
    }
  } catch {
    // Keep the last rendered frame while HTTP or MQTT reconnects.
  } finally {
    setTimeout(() => void readFrames(source, card), document.hidden ? 1000 : 330);
  }
}
async function refreshState() {
  try {
    const response = await fetch("/api/state", {signal: AbortSignal.timeout(2500)});
    if (!response.ok) throw new Error("state");
    snapshot = await response.json();
    for (const [source, info] of Object.entries(snapshot.cameras)) {
      if (!cards.has(source)) addCamera(source, info.display_name ?? source);
      const card = cards.get(source);
      if (card.epoch !== snapshot.epoch) {
        if (card.url) URL.revokeObjectURL(card.url);
        card.epoch = snapshot.epoch;
        card.sequence = "";
        card.url = "";
        card.image.hidden = true;
        card.image.removeAttribute("src");
        delete card.image.dataset.frame;
        card.placeholder.hidden = false;
      }
      card.signal.textContent = videoLabels[info.video];
      card.signal.dataset.live = String(info.video === "live");
      card.placeholder.textContent = videoLabels[info.video];
      card.screen.classList.toggle("stale", info.video === "stale");
    }
    if (!selected && cards.size) choose(cards.keys().next().value);
  } catch {
    snapshot.mqtt = false;
    for (const card of cards.values()) {
      card.signal.textContent = card.sequence ? videoLabels.stale : videoLabels.unavailable;
      card.signal.dataset.live = "false";
      card.screen.classList.toggle("stale", Boolean(card.sequence));
    }
  }
  const connection = document.querySelector("#connection");
  connection.textContent = snapshot.mqtt ? "MQTT подключён" : "Нет связи с MQTT";
  connection.dataset.live = String(snapshot.mqtt);
  refreshControls();
}
async function watch() {
  await refreshState();
  setTimeout(() => void watch(), 1400);
}
cameraSelect.addEventListener("change", () => choose(cameraSelect.value));
addControls();
void watch();
