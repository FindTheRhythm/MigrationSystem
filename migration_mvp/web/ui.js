"use strict";

const app = document.querySelector("#app");
const notice = document.querySelector("#notice");
const navigation = document.querySelector("#requests");
const newButton = document.querySelector("#new");
const access = document.querySelector("#access");
const identity = document.querySelector("#identity");
const breadcrumb = document.querySelector("#breadcrumb");
const state = {role: "", token: "", current: "", demo: null, catalog: null, timer: null, request: null,
  preview: null, form: null, cursor: null, liveSequence: 0};
const statuses = {
  registered: "Зарегистрирована", validating: "На доработке", quality_review: "На согласовании",
  approved: "Согласована", launching: "Запуск", launched: "Запуск принят",
  queued: "В очереди", running: "Выполняется", completed: "Завершена", failed: "Сбой"
};
const roleNames = {engineer: "Инженер данных", analyst: "Аналитик качества", system: "Система"};
const errors = {REQUIRED: "Обязательное значение отсутствует", EMAIL_FORMAT: "Некорректный адрес",
  TYPE_CONVERSION: "Преобразование типа невозможно", OUT_OF_RANGE: "Число вне интервала",
  TARGET_CONSTRAINT: "Нарушение ограничения приёмника"};
const transforms = {identity: "Без изменений", trim: "Убрать пробелы по краям",
  lower: "Очистить и привести к нижнему регистру", text: "Преобразовать в текст",
  integer: "Преобразовать в целое", real: "Преобразовать в вещественное"};
const kinds = {required: "Обязательное значение", email: "Формат адреса", range: "Числовой интервал"};
const reqPath = "migration-requests";
const num = new Intl.NumberFormat("ru");
const clock = new Intl.DateTimeFormat("ru", {dateStyle: "short", timeStyle: "medium"});

function element(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "class") node.className = v;
    else if (k.startsWith("on")) node.addEventListener(k.slice(2), v);
    else if (v !== undefined && v !== null) node.setAttribute(k, v);
  }
  for (const child of children.flat(Infinity)) {
    if (child !== null && child !== undefined) node.append(child);
  }
  return node;
}

const p = (text, css = "muted") => element("p", {class: css}, text);
const btn = (label, style, onClick) => element("button", {
  class: "btn " + style, type: "button", onclick: async e => {
    const button = e.currentTarget;
    button.disabled = true;
    try { await onClick(); }
    catch (error) { notify(error.message, true); }
    finally { button.disabled = false; }
  }
}, label);
const tag = status => element("span", {class: "tag " +
  (["approved", "completed"].includes(status) ? "success" :
    ["quality_review", "validating", "queued"].includes(status) ? "warning" :
      status === "failed" ? "failure" : "")}, statuses[status] || status);

function notify(message, error = false) {
  notice.textContent = message;
  notice.hidden = !message;
  notice.className = error ? "error" : "";
}

async function api(path, options = {}) {
  const headers = {};
  if (state.token) headers.Authorization = "Bearer " + state.token;
  if (options.body !== undefined) headers["Content-Type"] = "application/json";
  if (options.key) headers["Idempotency-Key"] = options.key;
  const response = await fetch("/api/v1/" + path, {method: options.method || "GET", headers,
    body: options.body === undefined ? undefined : JSON.stringify(options.body)});
  const data = await response.json();
  if (!response.ok) {
    const error = new Error(data.message || "Не удалось выполнить операцию.");
    error.code = data.code;
    throw error;
  }
  return data;
}

function stopPolling() {
  clearTimeout(state.timer);
  state.timer = null;
  state.liveSequence++;
}

async function refreshNavigation() {
  if (!state.role) { navigation.replaceChildren(); return; }
  const {items} = await api(reqPath);
  const links = items.map(item => {
    const node = btn(item.title, "", () => openRequest(item.requestId));
    node.className = "nav-item" + (item.requestId === state.current ? " active" : "");
    node.append(element("small", {}, "№ " + item.requestId + " · " +
      statuses[item.sessionStatus || item.status]));
    return node;
  });
  navigation.replaceChildren(...(links.length ? links : [p("Заявок пока нет", "empty-nav")]));
}

function head(label, subtitle, status) {
  return element("div", {class: "heading"},
    element("div", {}, element("h1", {}, label), subtitle ? p(subtitle) : null),
    status ? tag(status) : null);
}

function panel(title, actions, ...content) {
  return element("section", {class: "panel"},
    element("div", {class: "panel-head"}, element("h2", {}, title), actions), content);
}

function grid(headers, rows, css = "") {
  return element("div", {class: "table-wrap"}, element("table", {class: css},
    element("thead", {}, element("tr", {}, headers.map(h => element("th", {scope: "col"}, h)))),
    element("tbody", {}, rows.map(row => element("tr", {}, row.map((value, i) =>
      element("td", css && i === row.length - 1 ? {class: "remove"} : {}, value)))))));
}

function selectId(name, choices, current, onChange) {
  const select = element("select", {"aria-label": name, onchange: e => onChange(e.target.value)});
  for (const [key, label] of choices) select.append(element("option", {value: key}, label));
  select.value = current;
  return select;
}

function input(name, value, onInput, type = "text") {
  return element("input", {"aria-label": name, type, value, oninput: e => onInput(e.target.value)});
}

async function login(token) {
  state.token = token;
  try {
    state.role = (await api("me")).role;
    state.catalog = await api("catalog");
    sessionStorage.setItem("migration-token", token);
    identity.hidden = access.hidden = false;
    identity.textContent = roleNames[state.role];
    newButton.hidden = state.role !== "engineer";
    notify("");
    const list = (await api(reqPath)).items;
    if (state.current || list.length) await openRequest(state.current || list[0].requestId);
    else if (state.role === "engineer") newRequest();
    else {
      breadcrumb.textContent = "Журнал заявок";
      app.replaceChildren(head("Журнал заявок", "Заявки появятся после регистрации инженером."));
      await refreshNavigation();
    }
  } catch (error) {
    showAccess();
    throw error;
  }
}

function showAccess() {
  stopPolling();
  sessionStorage.removeItem("migration-token");
  state.role = "";
  state.token = "";
  notice.hidden = true;
  identity.hidden = access.hidden = newButton.hidden = true;
  breadcrumb.textContent = "Вход";
  navigation.replaceChildren();
  const pass = element("input", {type: "password", required: "", autocomplete: "current-password",
    "aria-label": "Ключ доступа"});
  const demo = state.demo ? element("div", {class: "controls"},
    btn("Войти как инженер", "primary", () => login(state.demo.tokens.engineer)),
    btn("Войти как аналитик", "secondary", () => login(state.demo.tokens.analyst))) : null;
  app.replaceChildren(head("Миграция данных", "Сопоставление таблиц и контроль качества переноса."),
    panel("Вход в рабочее пространство", null, element("div", {class: "access-panel"},
      p(state.demo ? "Выберите роль для работы с демонстрационными таблицами." :
        "Введите ключ роли из консоли запуска."),
      demo, state.demo ? null : element("form", {onsubmit: async e => {
        e.preventDefault();
        try { await login(pass.value); } catch (err) { notify(err.message, true); }
      }}, element("label", {}, "Ключ доступа", pass),
      element("button", {type: "submit", class: "btn primary"}, "Войти")))));
}

function configTables(cfg) {
  return {s: state.catalog.source.find(table => table.name === cfg.sourceTable),
    t: state.catalog.target.find(table => table.name === cfg.targetTable)};
}

function newRequest() {
  stopPolling();
  state.current = "";
  state.request = null;
  state.preview = null;
  const demo = state.demo?.configuration;
  const source = state.catalog.source[0]?.name || "";
  const target = state.catalog.target[0]?.name || "";
  state.form = {title: demo ? "Перенос клиентского справочника" : "",
    owner: demo ? "Владелец справочника" : "",
    configuration: demo ? structuredClone(demo) : {sourceTable: source, targetTable: target, mappings: [], rules: []}};
  refreshNavigation().catch(error => notify(error.message, true));
  renderEditor();
  notify("");
}

function editorTable(form, cfg, source, target) {
  const columns = (table, writable = false) => (table?.columns || [])
    .filter(c => !writable || !c.generated)
    .map(c => [c.name, c.name + " (" + c.type + ")"]);
  const src = columns(source);
  const dst = columns(target, true);
  const mappings = cfg.mappings.map((row, i) => [
    selectId("Исходное поле " + (i + 1), src, row.source, value => { row.source = value; }),
    selectId("Целевое поле " + (i + 1), dst, row.target, value => { row.target = value; renderEditor(); }),
    selectId("Преобразование " + (i + 1), Object.entries(transforms), row.transform, value => { row.transform = value; }),
    btn("Убрать", "delete compact", () => { cfg.mappings.splice(i, 1); renderEditor(); })
  ]);
  const rules = cfg.rules.map((row, i) => [
    selectId("Поле правила " + (i + 1), dst, row.field, value => { row.field = value; }),
    selectId("Вид правила " + (i + 1), Object.entries(kinds), row.kind, value => {
      row.kind = value;
      delete row.min;
      delete row.max;
      if (value === "range") { row.min = 0; row.max = 100; }
      renderEditor();
    }),
    row.kind === "range" ? element("div", {class: "rule-params"},
      input("Минимум", row.min, value => { row.min = value === "" ? null : Number(value); }, "number"),
      "–", input("Максимум", row.max, value => { row.max = value === "" ? null : Number(value); }, "number")) : "—",
    btn("Убрать", "delete compact", () => { cfg.rules.splice(i, 1); renderEditor(); })
  ]);
  return [
    panel("Сопоставление полей", btn("Добавить соответствие", "secondary compact", () => {
      if (!src.length || !dst.length) throw new Error("Сначала выберите таблицы.");
      const used = new Set(cfg.mappings.map(m => m.target));
      const candidate = dst.find(([column]) => !used.has(column));
      if (!candidate) throw new Error("Все целевые поля уже сопоставлены.");
      const letter = src.find(([column]) => column === candidate[0]) || src[0];
      cfg.mappings.push({source: letter[0], target: candidate[0], transform: "identity"});
      renderEditor();
    }), mappings.length ? grid(["Поле источника", "Поле приёмника", "Преобразование", "Действие"], mappings, "editor")
      : p("Добавьте соответствия для обязательных полей приёмника.")),
    panel("Правила качества", btn("Добавить правило", "secondary compact", () => {
      if (!cfg.mappings.length) throw new Error("Сначала сопоставьте хотя бы одно поле.");
      cfg.rules.push({field: cfg.mappings[0].target, kind: "required"});
      renderEditor();
    }), rules.length ? grid(["Поле приёмника", "Проверка", "Границы", "Действие"], rules, "editor")
      : p("По умолчанию действует проверка обязательных полей и типов.")),
    element("div", {class: "actions"},
      btn(state.request ? "Сохранить новую версию" : "Сохранить заявку", "primary", async () => {
        const path = state.request ? requestPath() : reqPath;
        const body = structuredClone(form);
        if (state.request) body.version = state.request.version;
        const saved = await api(path, {method: state.request ? "PUT" : "POST", body});
        await openRequest(saved.requestId);
        notify("Заявка сохранена. Доступна предварительная проверка.");
      }),
      state.request ? btn("Отмена", "secondary", () => openRequest(state.request.requestId)) : null)
  ];
}

function renderEditor() {
  breadcrumb.textContent = state.request ? "Настройка версии" : "Новая заявка";
  const form = state.form, cfg = form.configuration;
  const {s, t} = configTables(cfg);
  const selectTable = side => selectId(side === "source" ? "Таблица источника" : "Таблица приёмника",
    state.catalog[side].map(table => [table.name, table.name]), cfg[side + "Table"], val => {
      if ((cfg.mappings.length || cfg.rules.length) &&
          !window.confirm("Смена таблицы сбросит сопоставления и правила. Продолжить?")) {
        renderEditor();
        return;
      }
      cfg[side + "Table"] = val;
      cfg.mappings = [];
      cfg.rules = [];
      renderEditor();
    });
  const control = (table, side, label) => element("article", {},
    element("label", {}, label, selectTable(side)),
    p(table ? table.columns.length + " полей · SQLite" : "Таблиц нет", "muted small"));
  app.replaceChildren(head(state.request ? "Настройка сопоставления" : "Новая заявка",
    "Выберите таблицы и укажите правила для целевых полей."),
    panel("Параметры переноса", null, element("div", {class: "columns"},
      element("label", {}, "Название заявки", input("Название заявки", form.title, value => {form.title = value;})),
      element("label", {}, "Инициатор", input("Инициатор", form.owner, value => {form.owner = value;}))),
      element("br"), element("div", {class: "endpoint-grid"}, control(s, "source", "Источник"), control(t, "target", "Приёмник"))),
    ...editorTable(form, cfg, s, t));
}

function requestPath(action) {
  return reqPath + "/" + state.request.requestId + (action ? "/" + action : "");
}

async function openRequest(id) {
  stopPolling();
  const sequence = state.liveSequence;
  state.current = id;
  state.preview = null;
  state.cursor = null;
  const req = await api(reqPath + "/" + id);
  if (sequence !== state.liveSequence) return;
  state.request = req;
  breadcrumb.textContent = "Заявка № " + id;
  await refreshNavigation();
  if (sequence !== state.liveSequence) return;
  if (req.sessionId) await showSession(req, sequence);
  else renderRequest();
}

function historyItems(history) {
  return element("ol", {class: "history"},
    history.map(item => element("li", {}, element("strong", {}, statuses[item.status]), " ",
      element("span", {class: "muted small"}, roleNames[item.actor] + " · " + clock.format(new Date(item.happenedAt))))));
}

function renderRequest() {
  const req = state.request, cfg = req.configuration;
  const actions = [btn("Проверить выборку", "secondary", async () => {
    state.preview = await api("validations", {method: "POST",
      body: {mappingSchemaId: req.requestId, mappingVersion: req.version, sampleLimit: 1000}});
    renderRequest();
    notify("Предварительная проверка завершена. Приёмник не изменён.");
  })];
  const performReview = (label, action, style) => btn(label, style, async () => {
    const saved = await api(requestPath(action), {method: "POST", body: {version: req.version}});
    await openRequest(saved.requestId);
  });
  if (state.role === "engineer" && ["registered", "validating"].includes(req.status)) {
    actions.push(btn("Изменить конфигурацию", "secondary", () => {
      state.form = {title: req.title, owner: req.owner, configuration: structuredClone(cfg)};
      renderEditor();
    }), performReview("Передать на согласование", "submit", "primary"));
  }
  if (state.role === "analyst" && req.status === "quality_review") {
    actions.push(performReview("Вернуть на доработку", "secondary"),
      performReview("Утвердить правила", "approve", "primary"));
  }
  if (state.role === "engineer" && req.status === "approved") {
    actions.push(btn("Запустить миграцию", "primary", async () => {
      const storageKey = "start-request-" + req.requestId;
      const key = sessionStorage.getItem(storageKey) || crypto.randomUUID();
      sessionStorage.setItem(storageKey, key);
      try { await api(requestPath("start"), {method: "POST", key, body: {}}); }
      catch (error) { if (error.code !== "ALREADY_LAUNCHED") throw error; }
      await openRequest(req.requestId);
    }));
  }
  const route = [cfg.sourceTable, cfg.targetTable].map((name, i) => element("article", {},
    p(i ? "Приёмник" : "Источник", "small muted"), element("p", {class: "ep-name"}, name)));
  const preview = state.preview ? panel("Результат предварительной проверки", null,
    p("Проверено " + state.preview.total + ", прошли проверку " + state.preview.valid +
      ", отклонено " + state.preview.invalid + "."),
    state.preview.errors.length ? grid(["Строка выборки", "Поле", "Причина"], state.preview.errors.slice(0, 12)
      .map(e => [String(e.row + 1), e.field, errors[e.code] || e.code])) : null,
    state.preview.errors.length > 12 ? p("Показаны первые 12 замечаний.", "muted small") : null) : null;
  app.replaceChildren(head(req.title, "Заявка № " + req.requestId + " · Версия " + req.version, req.status),
    element("div", {class: "actions"}, actions), preview,
    panel("Направление переноса", null, element("div", {class: "endpoint-grid"}, route)),
    panel("Сопоставление полей", null, grid(["Источник", "Приёмник", "Преобразование"],
      cfg.mappings.map(m => [m.source, m.target, transforms[m.transform]]))),
    panel("Правила качества", null, cfg.rules.length ? grid(["Поле", "Проверка", "Границы"],
      cfg.rules.map(r => [r.field, kinds[r.kind], r.kind === "range" ? r.min + " – " + r.max : "—"]))
      : p("Действуют ограничения обязательности и типов.")),
    panel("История согласования", null, historyItems(req.history)));
}

function downloadReport(report) {
  const blob = new Blob([JSON.stringify(report, null, 2) + "\n"], {type: "application/json"});
  const link = element("a", {href: URL.createObjectURL(blob), download: "quality-report-" + report.sessionId + ".json"});
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 2000);
}

async function showSession(req, sequence) {
  if (sequence !== state.liveSequence) return;
  const root = "migration-sessions/" + req.sessionId;
  const session = await api(root);
  const events = await api(root + "/events");
  const report = session.status === "completed" ? await api(root + "/quality-report") : null;
  let quarantine;
  if (state.role === "analyst") {
    const q = new URLSearchParams({limit: "10"});
    if (state.cursor) q.set("cursor", state.cursor);
    quarantine = await api(root + "/quarantine?" + q.toString());
  }
  if (sequence !== state.liveSequence) return;
  const successRatio = report?.qualityScore;
  const stats = [["Прочитано", session.total], ["Загружено", session.success], ["Карантин", session.quarantine],
    ["Доля загрузки", successRatio == null ? "—" : num.format(successRatio) + " %"]];
  const statView = element("div", {class: "stats"},
    stats.map(([label, count]) => element("div", {class: "stat"}, p(label, "small muted"),
      element("b", {}, typeof count === "number" ? num.format(count) : count))));
  const reportActions = report ? btn("Скачать JSON", "secondary compact", () => downloadReport(report)) : null;
  const pageActions = quarantine ? element("div", {class: "controls"},
    state.cursor ? btn("В начало", "secondary compact", async () => {
      state.cursor = null; await showSession(req, sequence);
    }) : null,
    quarantine.nextCursor ? btn("Следующая страница", "secondary compact", async () => {
      state.cursor = quarantine.nextCursor; await showSession(req, sequence);
    }) : null) : null;
  const rejectionItems = quarantine ? quarantine.items.map(row => [row.recordId,
    row.reasons.map(reason => (reason.field ? reason.field + " · " : "") + (errors[reason.code] || reason.code)).join("\n")]) : [];
  app.replaceChildren(head("Результат миграции", req.title + " · Заявка № " + req.requestId +
    " · Сессия № " + req.sessionId, session.status),
    panel("Итоги переноса", reportActions, statView,
      report && successRatio != null ? element("progress", {class: "bar", max: 100, value: successRatio,
        "aria-label": "Доля записанных строк"}) : null,
      session.status === "failed" ? p("Сбой исполнения · " + session.errorCode) : null,
      p("Прочитано = загружено + карантин для зафиксированных пакетов", "small muted")),
    element("div", {class: "analysis-grid"},
      panel("Карантин", pageActions,
        !quarantine ? p("Просмотр причин доступен роли аналитика.") :
          rejectionItems.length ? grid(["Ключ источника", "Причина"], rejectionItems) : p("Отклонённых строк на странице нет.")),
      panel("Журнал сессии", null, element("ol", {class: "history"}, events.items.map(item => element("li", {},
        element("p", {}, item.message), p(clock.format(new Date(item.happenedAt)), "muted small")))))),
    panel("История согласования", null, historyItems(req.history)));
  if (["queued", "running"].includes(session.status)) {
    clearTimeout(state.timer);
    state.timer = setTimeout(async () => {
      try { await showSession(req, sequence); }
      catch (err) { if (sequence === state.liveSequence) notify(err.message, true); }
    }, document.hidden ? 10000 : 2000);
  } else {
    await refreshNavigation();
  }
}

newButton.addEventListener("click", newRequest);
access.addEventListener("click", showAccess);

(async () => {
  try { state.demo = await api("demo"); }
  catch (error) { if (error.code !== "NOT_FOUND") console.error(error.message); }
  const previous = sessionStorage.getItem("migration-token");
  if (previous) {
    try { await login(previous); return; } catch (error) { notify(error.message, true); return; }
  }
  showAccess();
})();
