"use strict";

const byId = id => document.getElementById(id);
const sats = new Intl.NumberFormat("ru-RU");
const fmt = value => sats.format(BigInt(value)) + " сат";
const caption = {queued: "В очереди", prepared: "Подготовлена", broadcast: "Отправлена",
    confirmed: "Подтверждена", review: "Требует сверки", cancelled: "Отменена"};
const step = {queued: "Подготовить транзакцию", prepared: "Отправить в сеть",
    broadcast: "Проверить подтверждения", confirmed: "Проверить подтверждения", review: "Перепроверить транзакцию"};
const headings = {payouts: "Журнал выплат", accounts: "Балансы клиентов", days: "Суточные ведомости"};
const labels = {
    payouts: ["Клиент / операция", "Сумма", "Состояние", "Транзакция", ""],
    accounts: ["Клиент", "Начислено", "Доступно", "В резерве", "Выплачено"],
    days: ["Сутки UTC", "Клиенты", "Начислено"],
};
const rowsPerPage = 20;
let session = null;
let overview = null;
let tab = "payouts";
let pageNumber = 0;
let editId = null;
let actionBusy = false;
let refreshing = false;
let refreshAgain = false;

function message(id, text = "", error = false) {
    const node = byId(id);
    node.textContent = text;
    node.dataset.error = String(error);
    if (id === "dashboard-status") node.hidden = !text;
}

function el(tag, text, cls) {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (cls) node.className = cls;
    return node;
}

async function api(current, path, body) {
    const headers = {Authorization: "Bearer " + current.token};
    if (body !== undefined) headers["Content-Type"] = "application/json";
    let response;
    try {
        response = await fetch(path, {
            method: body === undefined ? "GET" : "POST", headers, body,
            cache: "no-store", credentials: "omit", redirect: "error", referrerPolicy: "no-referrer",
            signal: AbortSignal.any([current.aborter.signal, AbortSignal.timeout(60000)]),
        });
    } catch {
        throw new Error(body === undefined ? "Не удалось связаться с сервером."
            : "Ответ сервера потерян. Проверьте журнал перед повторной операцией.");
    }
    if (response.status === 401) {
        if (session === current) logout("Проверьте токен доступа.");
        throw new Error("Сервер отклонил токен доступа.");
    }
    const text = await response.text();
    let result;
    try { result = text ? JSON.parse(text) : null; }
    catch {
        if (!response.ok && response.headers.get("content-type")?.startsWith("text/plain")) {
            throw new Error(text.slice(0, 400));
        }
        throw new Error("Сервер вернул непредвиденный ответ (" + response.status + ").");
    }
    if (!response.ok) throw new Error(result?.error || "Ошибка сервера (" + response.status + ").");
    return result;
}

function logout(status = "") {
    session?.aborter.abort();
    session = overview = null;
    actionBusy = refreshing = refreshAgain = false;
    editId = null;
    pageNumber = 0;
    tab = "payouts";
    byId("action-dialog").close();
    for (const id of ["login-form", "create-form", "process-form", "import-form"]) {
        const form = byId(id);
        form.reset();
        for (const control of form.elements) control.disabled = false;
    }
    byId("dismiss").disabled = false;
    for (const id of ["account", "columns", "entries", "review-payout"]) byId(id).replaceChildren();
    for (const id of ["network", "wallet", "sync-time", "unresolved", "available-hint", "page-count"]) byId(id).textContent = "";
    for (const id of ["available", "earned", "reserved", "paid"]) byId(id).textContent = "—";
    byId("filter").value = "";
    message("dashboard-status");
    message("dialog-status");
    message("login-status", status, Boolean(status));
    byId("dashboard").hidden = byId("session-tools").hidden = true;
    byId("login-view").hidden = false;
    byId("token").focus();
}

function total(field) {
    return overview.accounts.reduce((acc, row) => acc + BigInt(row[field]), 0n);
}

async function refresh() {
    const current = session;
    if (!current) return;
    if (refreshing) { refreshAgain = true; return; }
    refreshing = true;
    byId("refresh").disabled = true;
    try {
        const data = await api(current, "/api/overview");
        if (session !== current) return;
        overview = data;
        byId("login-view").hidden = true;
        byId("dashboard").hidden = byId("session-tools").hidden = false;
        byId("token").value = "";
        byId("network").textContent = data.network;
        byId("wallet").textContent = data.wallet_enabled ? "Кошелёк настроен" : "Кошелёк не настроен";
        byId("available").textContent = sats.format(total("available_sats"));
        for (const [id, field] of [["earned", "earned_sats"], ["reserved", "reserved_sats"], ["paid", "paid_sats"]]) {
            byId(id).textContent = fmt(total(field));
        }
        byId("unresolved").hidden = !BigInt(data.unresolved_shares);
        byId("unresolved").textContent = "Шары, ожидающие сверки · " + data.unresolved_shares;
        byId("sync-time").textContent = "Обновлено в " + new Date().toLocaleTimeString("ru-RU");
        if (byId("dashboard-status").dataset.error === "true") message("dashboard-status");
        byId("open-create").disabled = !availableAccounts().length;
        renderTable();
    } catch (error) {
        if (session !== current) return;
        if (!overview) {
            logout(error.message || "Не удалось подключиться к серверу.");
        } else {
            byId("sync-time").textContent = "Данные устарели · обновление не удалось";
            message("dashboard-status", error.message, true);
        }
    } finally {
        if (session === current) {
            refreshing = false;
            byId("refresh").disabled = false;
            if (refreshAgain) { refreshAgain = false; void refresh(); }
        }
    }
}

function availableAccounts() {
    const min = BigInt(overview.min_payout_sats || "1");
    return overview.accounts.filter(account => account.address && BigInt(account.available_sats) >= min);
}

function snapshotRows() {
    const filter = byId("filter").value.trim().toLocaleLowerCase("ru");
    let rows = overview[tab];
    if (tab === "days") rows = [...rows].sort((a,b) => b.day.localeCompare(a.day));
    if (!filter) return rows;
    return rows.filter(row => [row.account, row.id, row.address, row.txid, row.day, caption[row.state]]
        .some(value => value && value.toLocaleLowerCase("ru").includes(filter)));
}

function renderTable() {
    const cols = el("tr");
    for (const label of labels[tab]) {
        const th = el("th", label);
        th.scope = "col";
        if (!label) th.setAttribute("aria-label", "Действия");
        cols.append(th);
    }
    byId("columns").replaceChildren(cols);
    byId("records-heading").textContent = headings[tab];
    for (const key of Object.keys(headings)) byId("tab-" + key).setAttribute("aria-pressed", String(key === tab));
    const rows = snapshotRows();
    pageNumber = Math.min(pageNumber, Math.max(0, Math.ceil(rows.length/rowsPerPage)-1));
    const first = pageNumber * rowsPerPage;
    const frag = document.createDocumentFragment();
    for (const row of rows.slice(first, first + rowsPerPage)) {
        const tr = el("tr");
        if (tab === "accounts") {
            tr.append(el("td", row.account, "wrap"));
            for (const name of ["earned_sats","available_sats","reserved_sats","paid_sats"]) {
                tr.append(el("td", fmt(row[name]), "num"));
            }
        } else if (tab === "days") {
            tr.append(el("td", row.day, "mono"), el("td", row.accounts, "num"), el("td", fmt(row.net_sats), "num"));
        } else {
            const account = el("td", row.account, "wrap");
            account.append(el("small", row.id));
            const state = el("td");
            const statusClass = Object.hasOwn(caption, row.state) ? row.state : "";
            state.append(el("span", caption[row.state] || row.state, "tag " + statusClass));
            const hash = el("td", row.txid ? row.txid.slice(0,10) + "…" : "—", "mono");
            if (row.txid) hash.title = row.txid;
            const action = el("td");
            const btn = el("button", "Открыть", "row-action");
            btn.type = "button";
            btn.setAttribute("aria-label", "Открыть выплату " + row.id);
            btn.addEventListener("click", () => openPayout(row.id));
            action.append(btn);
            tr.append(account, el("td", fmt(row.amount_sats), "num"), state, hash, action);
        }
        frag.append(tr);
    }
    byId("entries").replaceChildren(frag);
    byId("empty").hidden = Boolean(rows.length);
    byId("empty").textContent = byId("filter").value ? "По вашему запросу ничего не найдено."
        : {payouts:"Здесь появятся созданные выплаты.",accounts:"Балансы появятся после закрытия первых суток.",
            days:"Закрытых расчётных суток пока нет."}[tab];
    byId("page-count").textContent = rows.length ? (first+1) + "–" + Math.min(first+rowsPerPage,rows.length) + " из " + rows.length : "0 записей";
    byId("previous").disabled = first === 0;
    byId("next").disabled = first + rowsPerPage >= rows.length;
}

function showDialog(kind, title) {
    message("dialog-status");
    for (const name of ["create","process","import"]) byId(name+"-form").hidden = name !== kind;
    byId("dialog-title").textContent = title;
    byId("action-dialog").showModal();
}

function updateAccount() {
    const account = availableAccounts().find(item => item.account === byId("account").value);
    byId("address").value = account?.address || "";
    byId("available-hint").textContent = account ? "Доступно " + fmt(account.available_sats)
        + (overview.min_payout_sats ? " · минимум " + fmt(overview.min_payout_sats) : "") : "";
}

function openCreate() {
    if (!overview || !availableAccounts().length) return;
    const form = byId("create-form");
    form.reset();
    const options = document.createDocumentFragment();
    for (const row of availableAccounts()) options.append(new Option(row.account, row.account));
    byId("account").replaceChildren(options);
    byId("request-id").value = crypto.randomUUID();
    updateAccount();
    showDialog("create", "Новая выплата");
}

function openPayout(id) {
    const row = overview.payouts.find(item => item.id === id);
    if (!row) return;
    editId = id;
    const details = byId("review-payout");
    details.replaceChildren();
    for (const [label,value] of [["Операция",row.id],["Клиент",row.account],["Сумма",fmt(row.amount_sats)],
            ["Адрес получателя",row.address],["Состояние",caption[row.state]],["TXID",row.txid]]) {
        if (value) details.append(el("dt",label),el("dd",value));
    }
    const submit = byId("process-submit");
    submit.hidden = !Object.hasOwn(step,row.state);
    submit.textContent = step[row.state] || "";
    submit.disabled = !overview.wallet_enabled;
    byId("cancel-payout").hidden = row.state !== "queued";
    byId("process-hint").textContent = row.state === "cancelled" ? "" : !overview.wallet_enabled
        ? "Для обработки подключите кошелёк Bitcoin Core."
        : {queued:"Кошелёк подготовит и подпишет транзакцию.",
           prepared:"Транзакция с указанным получателем будет отправлена в сеть " + overview.network + ".",
           broadcast:"Сервер сверит состояние транзакции с узлом Bitcoin Core.",
           confirmed:"Сервер повторно сверит подтверждения с узлом Bitcoin Core.",
           review:"Сумма остаётся в резерве. Проверьте транзакцию и возможные конфликты в Bitcoin Core."}[row.state] || "";
    // Pin the reviewed state across background refreshes.
    byId("process-form").dataset.state = row.state;
    showDialog("process", "Выплата");
}

function updateImport() {
    const settlement = byId("import-kind").value === "settlements";
    byId("import-hint").textContent = settlement
        ? "Загрузите политику завершённых суток UTC после сверки шар и блоков. Закрытие фиксирует начисления клиентов."
        : "Загрузите JSON-массив результатов шар из доверенного источника. До 8 192 шар и 8 МиБ в файле.";
    byId("import-submit").textContent = settlement ? "Закрыть сутки" : "Импортировать";
}

async function mutate(form, work, success) {
    if (actionBusy || !session) return;
    const current = session;
    actionBusy = true;
    const controls = [...form.elements].filter(control => !control.disabled);
    controls.forEach(control => control.disabled = true);
    byId("dismiss").disabled = true;
    message("dialog-status","Выполняется…");
    try {
        await work(current);
        if (session !== current) return;
        byId("action-dialog").close();
        message("dashboard-status",success);
        await refresh();
    } catch (error) {
        if (session === current) {
            message("dialog-status",error.message,true);
            void refresh();
        }
    } finally {
        if (session === current) {
            actionBusy = false;
            byId("dismiss").disabled = false;
            controls.forEach(control => control.disabled = false);
        }
    }
}

byId("login-form").addEventListener("submit", event => {
    event.preventDefault();
    const token = byId("token").value.trim();
    if (!token || session) return;
    session = {token, aborter:new AbortController()};
    byId("login-form").querySelector("button").disabled = true;
    message("login-status","Подключение…");
    void refresh();
});
byId("logout").addEventListener("click", () => logout());
byId("refresh").addEventListener("click", () => { message("dashboard-status"); void refresh(); });
for (const key of Object.keys(headings)) byId("tab-"+key).addEventListener("click",() => {
    tab = key; pageNumber = 0; byId("filter").value = ""; renderTable();
});
byId("filter").addEventListener("input",() => { pageNumber = 0; renderTable(); });
byId("previous").addEventListener("click",() => { --pageNumber; renderTable(); });
byId("next").addEventListener("click",() => { ++pageNumber; renderTable(); });
byId("open-create").addEventListener("click", openCreate);
byId("account").addEventListener("change", updateAccount);
byId("open-import").addEventListener("click", () => {
    byId("import-form").reset();
    const manual = overview.manual_share_import ?? !Object.keys(overview.sources || {}).length;
    byId("import-kind").querySelector('[value="shares"]').disabled = !manual;
    byId("import-kind").value = manual ? "shares" : "settlements";
    updateImport();
    showDialog("import", "Импорт данных");
});
byId("import-kind").addEventListener("change", updateImport);
byId("dismiss").addEventListener("click", () => byId("action-dialog").close());
byId("action-dialog").addEventListener("cancel", event => { if (actionBusy) event.preventDefault(); });
byId("create-form").addEventListener("submit", event => {
    event.preventDefault();
    const account = availableAccounts().find(row => row.account === byId("account").value);
    const amount = byId("amount").value;
    if (!account || !/^[1-9][0-9]{0,19}$/.test(amount)
            || BigInt(amount) < BigInt(overview.min_payout_sats || "1")
            || BigInt(amount) > BigInt(account.available_sats) || account.address !== byId("address").value) {
        message("dialog-status","Проверьте сумму, остаток и разрешённый адрес клиента.",true);
        return;
    }
    const body = JSON.stringify({id:byId("request-id").value,account:account.account,address:account.address,amount_sats:amount});
    void mutate(event.currentTarget,current => api(current,"/api/payouts",body),"Выплата поставлена в очередь.");
});
async function payoutAction(action) {
    const row = overview.payouts.find(item => item.id === editId);
    if (!row || row.state !== byId("process-form").dataset.state) {
        message("dialog-status","Состояние изменилось. Откройте выплату снова.",true);
        return;
    }
    const path = "/api/payouts/" + encodeURIComponent(row.id) + "/" + action;
    void mutate(byId("process-form"),current => api(current,path,JSON.stringify({expected_state:row.state})),
        action === "cancel" ? "Резерв отменён." : "Обработка выплаты завершена.");
}
byId("process-form").addEventListener("submit", event => { event.preventDefault(); void payoutAction("process"); });
byId("cancel-payout").addEventListener("click", () => { void payoutAction("cancel"); });
byId("import-form").addEventListener("submit", event => {
    event.preventDefault();
    const file = byId("json-file").files[0];
    const kind = byId("import-kind").value;
    if (!file || file.size > 8*1024*1024) {
        message("dialog-status","Выберите файл JSON размером до 8 МиБ.",true);
        return;
    }
    void mutate(event.currentTarget,async current => {
        // Preserve the original JSON tokens, including integers larger than Number.MAX_SAFE_INTEGER.
        const content = await file.text();
        await api(current,"/api/"+kind,content);
    },kind === "shares" ? "Результаты шар загружены." : "Ведомость закрыта.");
});
setInterval(() => { if (session && !document.hidden && !actionBusy) void refresh(); },15000);
window.addEventListener("pagehide", () => logout());
