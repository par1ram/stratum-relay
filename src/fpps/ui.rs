//! Server-rendered, same-origin operator console. The browser keeps credentials in memory.
use dioxus::prelude::*;

pub(super) fn page() -> String {
    let html = dioxus_ssr::render_element(rsx! {
                header { class: "masthead",
                    div { class: "mast-inner",
                        div { class: "brand",
                            span { class: "sigil", aria_hidden: "true", i {} i {} i {} }
                            span { "Stratum" } span { class: "brand-light", "Relay" }
                        }
                        span { class: "product", "FPPS / Казначейство" }
                        div { class: "mast-right", id: "session-tools", hidden: true,
                            span { class: "net-label", id: "network" }
                            button { class: "text-button", id: "logout", r#type: "button", "Выйти" }
                        }
                    }
                }
                main { class: "login-stage", id: "login-view",
                    form { id: "login-form", class: "login-card",
                        div { class: "login-mark", aria_hidden: "true", span { class: "sigil", i {} i {} i {} } }
                        p { class: "eyebrow", "Казначейство FPPS" }
                        h1 { "Вход оператора" }
                        p { class: "intro", "Введите токен сервера для доступа к начислениям и выплатам." }
                        label { r#for: "token", "Токен доступа" }
                        input { id: "token", r#type: "password", required: true, autocomplete: "off",
                            spellcheck: "false", autocapitalize: "none", placeholder: "Токен оператора" }
                        button { class: "button primary wide", r#type: "submit", "Открыть консоль" }
                        p { id: "login-status", class: "inline-status", role: "status" }
                        noscript { "Для доступа к API включите JavaScript в браузере." }
                    }
                }
                main { id: "dashboard", class: "workspace", hidden: true,
                    div { class: "page-heading",
                        div { p { class: "eyebrow", "Казначейство" } h1 { "Выплаты FPPS" } }
                        div { class: "actions",
                            button { class: "button secondary", id: "open-import", r#type: "button", "Импорт данных" }
                            button { class: "button primary", id: "open-create", r#type: "button", "+ Новая выплата" }
                        }
                    }
                    section { class: "balance", aria_label: "Балансы клиентов",
                        div { class: "balance-main",
                            p { class: "metric-label", span { class: "light-dot" } "Доступно к выплате" }
                            div { class: "large-number", strong { id: "available", "—" } span { "сат" } }
                        }
                        div { class: "balance-meta",
                            div { p { "Начислено" } strong { id: "earned", "—" } }
                            div { p { "В резерве" } strong { id: "reserved", "—" } }
                            div { p { "Выплачено" } strong { id: "paid", "—" } }
                        }
                    }
                    div { class: "syncbar",
                        span { id: "wallet" }
                        div { span { id: "sync-time" }
                            button { id: "refresh", class: "text-button", r#type: "button", "Обновить" }
                        }
                    }
                    p { class: "notice", id: "unresolved", hidden: true }
                    p { class: "notice", id: "dashboard-status", role: "status", hidden: true }
                    section { class: "records", aria_label: "Операционный журнал",
                        nav { class: "tabs", aria_label: "Разделы журнала",
                            button { id: "tab-payouts", r#type: "button", aria_pressed: "true", "Выплаты" }
                            button { id: "tab-accounts", r#type: "button", aria_pressed: "false", "Клиенты" }
                            button { id: "tab-days", r#type: "button", aria_pressed: "false", "Ведомости" }
                        }
                        div { class: "table-heading",
                            h2 { id: "records-heading", "Журнал выплат" }
                            input { id: "filter", r#type: "search", placeholder: "Поиск по журналу",
                                aria_label: "Поиск по журналу" }
                        }
                        div { class: "table-wrap", table { id: "records-table",
                            thead { id: "columns" } tbody { id: "entries" }
                        }}
                        p { id: "empty", class: "empty", hidden: true }
                        div { class: "table-footer",
                            span { id: "page-count" }
                            div {
                                button { class: "text-button", id: "previous", r#type: "button", "Назад" }
                                button { class: "text-button", id: "next", r#type: "button", "Далее" }
                            }
                        }
                    }
                }
                dialog { id: "action-dialog", aria_labelledby: "dialog-title",
                    div { class: "dialog-inner",
                        div { class: "dialog-heading",
                            h2 { id: "dialog-title" }
                            button { r#type: "button", id: "dismiss", aria_label: "Закрыть", class: "dismiss", "×" }
                        }
                        form { id: "create-form", hidden: true,
                            label { r#for: "account", "Клиент" }
                            select { id: "account", required: true }
                            label { r#for: "amount", "Сумма, сатоши" }
                            input { id: "amount", required: true, r#type: "text", inputmode: "numeric",
                                pattern: "[1-9][0-9]*", maxlength: "20", autocomplete: "off", placeholder: "0" }
                            p { id: "available-hint", class: "field-hint" }
                            label { r#for: "address", "Bitcoin-адрес получателя" }
                            input { id: "address", readonly: true, class: "mono" }
                            label { r#for: "request-id", "Ключ операции" }
                            input { id: "request-id", readonly: true, class: "mono" }
                            button { class: "button primary wide", r#type: "submit", "Поставить в очередь" }
                        }
                        form { id: "process-form", hidden: true,
                            dl { class: "receipt", id: "review-payout" }
                            p { id: "process-hint", class: "field-hint" }
                            button { id: "process-submit", class: "button primary wide", r#type: "submit", "Обработать" }
                            button { id: "cancel-payout", class: "button secondary wide", r#type: "button", "Отменить резерв" }
                        }
                        form { id: "import-form", hidden: true,
                            label { r#for: "import-kind", "Операция" }
                            select { id: "import-kind",
                                option { value: "shares", "Загрузить результаты шар" }
                                option { value: "settlements", "Закрыть расчётные сутки" }
                            }
                            label { r#for: "json-file", "Файл JSON" }
                            input { id: "json-file", r#type: "file", required: true, accept: ".json,application/json" }
                            p { id: "import-hint", class: "field-hint" }
                            button { id: "import-submit", class: "button primary wide", r#type: "submit", "Импортировать" }
                        }
                        p { class: "inline-status", id: "dialog-status", role: "status" }
                    }
                }
    });
    format!(
        r#"<!doctype html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta name="color-scheme" content="dark"><title>Выплаты FPPS · Stratum Relay</title><link rel="stylesheet" href="/ui.css"><script defer src="/ui.js"></script></head><body>{html}</body></html>"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_shell_loads_only_local_assets_and_initially_hides_financial_controls() {
        let html = page();
        assert!(html.starts_with("<!doctype html>"));
        assert!(html.contains("Вход оператора"));
        for asset in ["href=\"/ui.css\"", "src=\"/ui.js\""] {
            assert!(html.contains(asset));
        }
        let start = html.find("id=\"dashboard\"").unwrap();
        assert!(html[start..].split_once('>').unwrap().0.contains("hidden"));
        assert!(!html.contains("http://") && !html.contains("https://"));
    }
}
