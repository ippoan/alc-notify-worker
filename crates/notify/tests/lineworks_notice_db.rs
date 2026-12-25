//! 名前の無い着信の LINE WORKS の知らせの宛先の口 (`/api/notify/lineworks-notice`) を実 DB (`alc_api_rt`) で通す。

mod support;

use serde_json::{json, Value};
use support::*;
use uuid::Uuid;

const PATH: &str = "/api/notify/lineworks-notice";
const CANDIDATES: &str = "/api/notify/lineworks-notice/candidates";
const GROUP: &str = "着信の名前なし";

async fn bot_config(t: Uuid, provider: &str, enabled: bool) {
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.bot_configs (tenant_id, provider, name, client_id, client_secret_encrypted, \
             service_account, bot_id, enabled) VALUES ($1, $2, 'bot', 'c', 'x', 's', $3, $4)",
            &[&t, &provider, &format!("bot-{}", Uuid::new_v4()), &enabled],
        )
        .await
        .unwrap();
}

async fn listing(app: &App, t: Uuid) -> Value {
    let got = call(app, "GET", PATH, Some(t), None).await;
    assert_eq!(got.status, 200);
    got.json()
}

async fn put(app: &App, t: Uuid, id: &str, name: &str, member: bool) -> u16 {
    let body = json!({"lineworks_user_id": id, "name": name, "member": member});
    call(app, "PUT", PATH, Some(t), Some(body)).await.status
}

async fn recipient(app: &App, t: Uuid, body: Value) -> Value {
    let got = call(app, "POST", "/api/notify/recipients", Some(t), Some(body)).await;
    assert_eq!(got.status, 201);
    got.json()
}

/// (グループ「着信の名前なし」の数, 宛先の数)
async fn counts(t: Uuid) -> (i64, i64) {
    let row = admin()
        .await
        .query_one(
            "SELECT (SELECT count(*) FROM alc_api.notify_groups WHERE tenant_id = $1 AND name = $2), \
             (SELECT count(*) FROM alc_api.notify_recipients WHERE tenant_id = $1)",
            &[&t, &GROUP],
        )
        .await
        .unwrap();
    (row.get(0), row.get(1))
}

/// 開いただけでは宛先は増えない。グループは、使える LINE WORKS の bot が在るときだけ 1 つできる
#[tokio::test]
async fn opening_creates_the_group_only_with_a_usable_bot() {
    let app = app().await;
    let t = tenant().await;
    let empty = |bot: bool| json!({"bot": bot, "recipients": []});

    assert_eq!(listing(&app, t).await, empty(false));
    // 無効な bot・ほかの provider・別 tenant の bot は数えない
    bot_config(t, "lineworks", false).await;
    bot_config(t, "other", true).await;
    bot_config(tenant().await, "lineworks", true).await;
    assert_eq!(listing(&app, t).await, empty(false));
    assert_eq!(counts(t).await, (0, 0));

    bot_config(t, "lineworks", true).await;
    for _ in 0..2 {
        assert_eq!(listing(&app, t).await, empty(true));
        assert_eq!(counts(t).await, (1, 0));
    }
}

/// 同時に開いてもどちらも 200 で、グループは 1 つ
#[tokio::test]
async fn concurrent_opens_do_not_fail() {
    let (a, b) = (app().await, app().await);
    for _ in 0..10 {
        let t = tenant().await;
        bot_config(t, "lineworks", true).await;
        let (x, y) = tokio::join!(listing(&a, t), listing(&b, t));
        assert_eq!(x, y);
        assert_eq!(counts(t).await, (1, 0));
    }
}

#[tokio::test]
async fn put_adds_once_and_removes() {
    let app = app().await;
    let t = tenant().await;
    bot_config(t, "lineworks", true).await;

    // 居ない人を外しても 204 で、何も作らない
    assert_eq!(put(&app, t, "u-a", "あ", false).await, 204);
    assert_eq!(counts(t).await, (0, 0));

    // 同じ人を 2 回足しても宛先は 1 つ。名前は初めのまま
    assert_eq!(put(&app, t, " u-a ", " あ ", true).await, 204);
    assert_eq!(put(&app, t, "u-a", "別名", true).await, 204);
    assert_eq!(counts(t).await, (1, 1));
    // 名前が空なら user_id を名前にする
    assert_eq!(put(&app, t, "u-b", " ", true).await, 204);
    let row = |id: &str, name: &str, member: bool| json!({"lineworks_user_id": id, "name": name, "member": member, "enabled": true});
    assert_eq!(
        listing(&app, t).await["recipients"],
        json!([row("u-b", "u-b", true), row("u-a", "あ", true)])
    );

    // 外しても宛先は残り、メンバーの後ろに並ぶ
    for _ in 0..2 {
        assert_eq!(put(&app, t, "u-b", "", false).await, 204);
    }
    assert_eq!(
        listing(&app, t).await["recipients"],
        json!([row("u-a", "あ", true), row("u-b", "u-b", false)])
    );
    assert_eq!(counts(t).await, (1, 2));
}

/// 対象は `lineworks_user_id` の在る宛先 (provider は見ない)。メール・電話番号は載らない。無効な宛先は有効に戻さない
#[tokio::test]
async fn lists_recipients_with_a_lineworks_id_without_contacts() {
    let app = app().await;
    let t = tenant().await;
    recipient(
        &app,
        t,
        json!({"name": "メール", "provider": "email", "email": "m@example.com"}),
    )
    .await;
    recipient(&app, t, json!({"name": "両方", "provider": "email", "email": "both@example.com", "lineworks_user_id": "u-both"})).await;
    recipient(&app, t, json!({"name": "無効", "provider": "lineworks", "lineworks_user_id": "u-off", "email": "off@example.com", "phone_number": "000-phone"})).await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.notify_recipients SET enabled = false WHERE tenant_id = $1 AND lineworks_user_id = 'u-off'",
            &[&t],
        )
        .await
        .unwrap();
    assert_eq!(put(&app, t, "u-off", "x", true).await, 204);

    let got = call(&app, "GET", PATH, Some(t), None).await;
    assert_eq!(
        got.json(),
        json!({"bot": false, "recipients": [
            {"lineworks_user_id": "u-off", "name": "無効", "member": true, "enabled": false},
            {"lineworks_user_id": "u-both", "name": "両方", "member": false, "enabled": true},
        ]})
    );
    assert_eq!(counts(t).await, (1, 3));
}

/// 別 tenant に同じ user_id・同じ名前のグループが在っても触らない
#[tokio::test]
async fn other_tenants_are_untouched() {
    let app = app().await;
    let (t, other) = (tenant().await, tenant().await);
    assert_eq!(put(&app, other, "u-same", "他社", true).await, 204);
    let before = listing(&app, other).await;

    assert_eq!(
        listing(&app, t).await,
        json!({"bot": false, "recipients": []})
    );
    // 外す: 別 tenant の人は外れない
    assert_eq!(put(&app, t, "u-same", "", false).await, 204);
    assert_eq!(listing(&app, other).await, before);
    // 足す: 自 tenant に新しい宛先ができ、別 tenant は変わらない
    assert_eq!(put(&app, t, "u-same", "自社", true).await, 204);
    assert_eq!(listing(&app, t).await["recipients"][0]["name"], "自社");
    assert_eq!(listing(&app, other).await, before);
    assert_eq!((counts(t).await, counts(other).await), ((1, 1), (1, 1)));
    // tenant のヘッダーが無ければ 401
    assert_eq!(call(&app, "GET", PATH, None, None).await.status, 401);
}

#[tokio::test]
async fn candidates_have_only_ids_and_names() {
    let app = app().await;
    let t = tenant().await;
    let members = json!([
        {"user_id": "u-1", "user_name": "山田", "email": "y@example.com", "phone": "000-phone"},
        {"user_id": "u-2", "user_name": null, "email": null},
        {"user_id": "u-3", "user_name": " ", "email": null},
    ]);
    app.lineworks.reply(200, members.to_string().as_bytes());
    let got = call(&app, "GET", CANDIDATES, Some(t), None).await;
    assert_eq!(
        (got.status, got.json()),
        (
            200,
            json!({"users": [
                {"user_id": "u-1", "user_name": "山田"},
                {"user_id": "u-2", "user_name": "u-2"},
                {"user_id": "u-3", "user_name": "u-3"},
            ]})
        )
    );
    let calls = app.lineworks.calls();
    assert_eq!(
        (calls[0].path.as_str(), calls[0].tenant_id),
        ("/api/internal/lineworks/users", t)
    );
    assert_eq!(counts(t).await, (0, 0));

    // 断られたら語を写す
    app.lineworks.reply(
        403,
        br#"{"error":"missing_scope","scope":"directory.read"}"#,
    );
    let got = call(&app, "GET", CANDIDATES, Some(t), None).await;
    assert_eq!(got.status, 403);
    assert_eq!(got.json()["error"], "missing_scope");
}

#[tokio::test]
async fn bad_input_and_db_failures() {
    let app = app().await;
    let t = tenant().await;
    for id in ["", "  "] {
        let body = json!({"lineworks_user_id": id, "name": "x", "member": true});
        let got = call(&app, "PUT", PATH, Some(t), Some(body)).await;
        assert_eq!(
            (got.status, got.json()),
            (400, json!({"error": "lineworks_user_id_required"}))
        );
    }
    assert_eq!(counts(t).await, (0, 0));

    let app = broken_app().await;
    let get = call(&app, "GET", PATH, Some(t), None).await;
    assert_eq!((get.status, get.body.len()), (500, 0));
    for member in [true, false] {
        assert_eq!(put(&app, t, "u-secret", "secret", member).await, 500);
    }
    let logs = app.logs();
    assert_eq!(logs.len(), 3);
    assert!(logs[0].starts_with("notify: lineworks notice list failed: db ("));
    for log in &logs[1..] {
        assert!(log.starts_with("notify: lineworks notice member failed: db ("));
        assert!(!log.contains("secret") && !log.contains(&t.to_string()));
    }
}

const BUG_GROUP: &str = "不具合報告";

/// 管理者 (`X-User-Role: admin`) か `role` の identity のヘッダー
fn as_role(t: Uuid, role: &str) -> Vec<(&'static str, String)> {
    let mut h = identity(t, Uuid::new_v4());
    h.iter_mut().find(|(k, _)| *k == "X-User-Role").unwrap().1 = role.to_owned();
    h
}

/// グループ `name` の数とメンバーの数
async fn group_counts(t: Uuid, name: &str) -> (i64, i64) {
    let row = admin()
        .await
        .query_one(
            "SELECT (SELECT count(*) FROM alc_api.notify_groups WHERE tenant_id = $1 AND name = $2), \
             (SELECT count(*) FROM alc_api.notify_recipient_groups m JOIN alc_api.notify_groups g \
              ON g.id = m.group_id WHERE g.tenant_id = $1 AND g.name = $2)",
            &[&t, &name],
        )
        .await
        .unwrap();
    (row.get(0), row.get(1))
}

/// `group=bug-report` は「不具合報告」を読み書きし、「着信の名前なし」とは別。`group=phone-unnamed` は既定と同じ
#[tokio::test]
async fn bug_report_group_is_separate_for_admins() {
    let app = app().await;
    let t = tenant().await;
    bot_config(t, "lineworks", true).await;
    let admin_h = as_role(t, "admin");
    let bug = format!("{PATH}?group=bug-report");

    let got = call_with(&app, "GET", &bug, &admin_h, None).await;
    assert_eq!(
        (got.status, got.json()),
        (200, json!({"bot": true, "recipients": []}))
    );
    assert_eq!(group_counts(t, BUG_GROUP).await, (1, 0));
    assert_eq!(group_counts(t, GROUP).await, (0, 0));

    let body = json!({"lineworks_user_id": "u-bug", "name": "不具合", "member": true});
    assert_eq!(
        call_with(&app, "PUT", &bug, &admin_h, Some(body))
            .await
            .status,
        204
    );
    assert_eq!(group_counts(t, BUG_GROUP).await, (1, 1));
    let row =
        json!({"lineworks_user_id": "u-bug", "name": "不具合", "member": true, "enabled": true});
    assert_eq!(
        call_with(&app, "GET", &bug, &admin_h, None).await.json()["recipients"],
        json!([row])
    );

    // 既定・phone-unnamed は「着信の名前なし」のまま (ここではメンバーでない)
    for path in [PATH.to_owned(), format!("{PATH}?group=phone-unnamed")] {
        let got = call(&app, "GET", &path, Some(t), None).await;
        assert_eq!(got.json()["recipients"][0]["member"], false);
    }
    let body = json!({"lineworks_user_id": "u-bug", "name": "", "member": true});
    let unnamed = format!("{PATH}?group=phone-unnamed");
    assert_eq!(
        call(&app, "PUT", &unnamed, Some(t), Some(body))
            .await
            .status,
        204
    );
    assert_eq!(group_counts(t, GROUP).await, (1, 1));

    // 外すのも「不具合報告」だけ
    let body = json!({"lineworks_user_id": "u-bug", "name": "", "member": false});
    assert_eq!(
        call_with(&app, "PUT", &bug, &admin_h, Some(body))
            .await
            .status,
        204
    );
    assert_eq!(group_counts(t, BUG_GROUP).await, (1, 0));
    assert_eq!(group_counts(t, GROUP).await, (1, 1));

    // 候補も admin なら引ける
    app.lineworks
        .reply(200, br#"[{"user_id": "u-1", "user_name": "a"}]"#);
    let got = call_with(
        &app,
        "GET",
        &format!("{CANDIDATES}?group=bug-report"),
        &admin_h,
        None,
    )
    .await;
    assert_eq!(
        (got.status, got.json()["users"][0]["user_id"].clone()),
        (200, json!("u-1"))
    );
}

/// `group=tenko-sheet` は「点呼簿の振り分け」を読み書きし、「着信の名前なし」とは別。席の鍵 (identity のヘッダーが無い) でも使える
#[tokio::test]
async fn tenko_sheet_group_is_separate_and_open_to_the_seat() {
    const SHEET_GROUP: &str = "点呼簿の振り分け";
    let app = app().await;
    let t = tenant().await;
    bot_config(t, "lineworks", true).await;
    let sheet = format!("{PATH}?group=tenko-sheet");
    for (member, count) in [(true, 1), (false, 0)] {
        let body = json!({"lineworks_user_id": "u-sheet", "name": "点呼簿", "member": member});
        let got = call(&app, "PUT", &sheet, Some(t), Some(body)).await;
        assert_eq!(got.status, 204);
        assert_eq!(group_counts(t, SHEET_GROUP).await, (1, count));
        let got = call(&app, "GET", &sheet, Some(t), None).await.json();
        assert_eq!(got["recipients"][0]["member"], member);
    }
    assert_eq!(group_counts(t, GROUP).await, (0, 0));
}

/// `group=bug-report` は admin 以外 (role が違う・identity のヘッダーが無い = 席の鍵) は GET も PUT も候補も 403。何も作らない
#[tokio::test]
async fn bug_report_group_is_forbidden_for_non_admins() {
    let app = app().await;
    let t = tenant().await;
    bot_config(t, "lineworks", true).await;
    let body = json!({"lineworks_user_id": "u-x", "name": "x", "member": true});
    let tenant_only = vec![("X-Tenant-ID", t.to_string())];
    for headers in [
        as_role(t, "viewer"),
        as_role(t, "manager"),
        as_role(t, ""),
        tenant_only,
    ] {
        for (method, path, body) in [
            ("GET", format!("{PATH}?group=bug-report"), None),
            (
                "PUT",
                format!("{PATH}?group=bug-report"),
                Some(body.clone()),
            ),
            ("GET", format!("{CANDIDATES}?group=bug-report"), None),
        ] {
            let got = call_with(&app, method, &path, &headers, body).await;
            assert_eq!(
                (got.status, got.json()),
                (403, json!({"error": "forbidden"}))
            );
        }
    }
    assert_eq!(group_counts(t, BUG_GROUP).await, (0, 0));
    assert_eq!(counts(t).await, (0, 0));
    assert!(app.lineworks.calls().is_empty());
}

/// 許可リストに無い group (大文字違い・空・alert-mail の値・重ねた group) は、admin でも 400 `invalid_group` で何も作らない
#[tokio::test]
async fn unknown_groups_are_rejected() {
    let app = app().await;
    let t = tenant().await;
    bot_config(t, "lineworks", true).await;
    let admin_h = as_role(t, "admin");
    let body = json!({"lineworks_user_id": "u-x", "name": "x", "member": true});
    for q in ["Bug-Report", "", "tenko-book", "x"] {
        for (method, path, body) in [
            ("GET", format!("{PATH}?group={q}"), None),
            ("PUT", format!("{PATH}?group={q}"), Some(body.clone())),
            ("GET", format!("{CANDIDATES}?group={q}"), None),
        ] {
            let got = call_with(&app, method, &path, &admin_h, body).await;
            assert_eq!(
                (got.status, got.json()),
                (400, json!({"error": "invalid_group"})),
                "{method} {path}"
            );
        }
    }
    // 重ねた group は query が読めず 400 (本文は axum の文)
    let twice = format!("{PATH}?group=bug-report&group=phone-unnamed");
    assert_eq!(
        call_with(&app, "GET", &twice, &admin_h, None).await.status,
        400
    );
    assert_eq!(
        call_with(&app, "PUT", &twice, &admin_h, Some(body))
            .await
            .status,
        400
    );
    let row = admin()
        .await
        .query_one(
            "SELECT count(*) FROM alc_api.notify_groups WHERE tenant_id = $1",
            &[&t],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 0);
    assert_eq!(counts(t).await, (0, 0));
    assert!(app.lineworks.calls().is_empty());
}
