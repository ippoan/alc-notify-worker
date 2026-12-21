//! 不具合の報告の内部口 (`POST /api/internal/notify/bug-report`) を実 DB (`alc_api_rt`) で通す。lineworks-worker はモック。

mod support;

use serde_json::{json, Value};
use support::*;
use uuid::Uuid;

const PATH: &str = "/api/internal/notify/bug-report";
const NOTICE: &str = "/api/notify/lineworks-notice?group=bug-report";
const CHANNELS: &str = "/api/internal/lineworks/channels";
const MESSAGES: &str = "/api/internal/lineworks/messages";

async fn bot_config(t: Uuid) -> Uuid {
    admin()
        .await
        .query_one(
            "INSERT INTO alc_api.bot_configs (tenant_id, provider, name, client_id, client_secret_encrypted, \
             service_account, bot_id, enabled) VALUES ($1, 'lineworks', 'bot', 'c', 'x', 's', $2, true) RETURNING id",
            &[&t, &format!("bot-{}", Uuid::new_v4())],
        )
        .await
        .unwrap()
        .get(0)
}

/// 利用者を作る。`lineworks_id` が `None` なら Google の利用者 (users.lineworks_id は全体で一意なので乱数を付ける)
async fn user(t: Uuid, lineworks_id: Option<&str>) -> Uuid {
    let google_sub = lineworks_id
        .is_none()
        .then(|| format!("g-{}", Uuid::new_v4()));
    admin()
        .await
        .query_one(
            "INSERT INTO alc_api.users (tenant_id, email, name, google_sub, lineworks_id) \
             VALUES ($1, 'user@example.com', 'user', $2, $3) RETURNING id",
            &[&t, &google_sub, &lineworks_id],
        )
        .await
        .unwrap()
        .get(0)
}

/// 宛先をグループ「不具合報告」に入れる (管理者の口で)
async fn member(app: &App, t: Uuid, id: &str) {
    let body = json!({"lineworks_user_id": id, "name": id, "member": true});
    let got = call_with(app, "PUT", NOTICE, &identity(t, Uuid::new_v4()), Some(body)).await;
    assert_eq!(got.status, 204);
}

/// 保存したグループ (bot, channel_id) と行の数
async fn saved(t: Uuid) -> Vec<(Uuid, String, String)> {
    admin()
        .await
        .query(
            "SELECT bot_config_id, channel_id, reporter_lineworks_user_id FROM alc_api.bug_report_lineworks_channels \
             WHERE tenant_id = $1 ORDER BY reporter_lineworks_user_id",
            &[&t],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect()
}

async fn store(t: Uuid, reporter: &str, bot: Uuid, channel: &str) {
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.bug_report_lineworks_channels \
             (tenant_id, reporter_lineworks_user_id, bot_config_id, channel_id) VALUES ($1, $2, $3, $4)",
            &[&t, &reporter, &bot, &channel],
        )
        .await
        .unwrap();
}

fn report(reporter: Uuid, images: Value) -> Value {
    json!({
        "reporter_user_id": reporter,
        "reporter_name": " 山田\n太郎 ",
        "text": "ボタンが押せない",
        "path": "/tenko",
        "images": images,
    })
}

fn created(channel: &str, bot: Uuid) -> String {
    json!({"channel_id": channel, "bot_config_id": bot}).to_string()
}

fn body(req: &notify::lineworks::LwRequest) -> Value {
    serde_json::from_str(req.body.as_deref().unwrap()).unwrap()
}

fn text_message(bot: Uuid, channel: &str) -> Value {
    json!({
        "bot_config_id": bot,
        "to": {"channel_id": channel},
        "content": {"type": "text", "text": "山田太郎 さんから不具合の報告\n画面: /tenko\n\nボタンが押せない"},
    })
}

/// LINE WORKS で入っていない報告者・居ない報告者は 404 で、何も送らない
#[tokio::test]
async fn reporter_without_lineworks_is_404() {
    let app = app().await;
    let t = tenant().await;
    member(&app, t, "u-dest").await;
    let other = tenant().await;
    let lw_elsewhere = user(other, Some(&format!("lw-{}", Uuid::new_v4()))).await;
    for reporter in [user(t, None).await, Uuid::new_v4(), lw_elsewhere] {
        let got = call(
            &app,
            "POST",
            PATH,
            Some(t),
            Some(report(reporter, json!([]))),
        )
        .await;
        assert_eq!(
            (got.status, got.json()),
            (404, json!({"error": "reporter_not_lineworks"}))
        );
    }
    assert!(app.lineworks.calls().is_empty());
    assert!(saved(t).await.is_empty());
    // tenant のヘッダーが無ければ 401
    let got = call(
        &app,
        "POST",
        PATH,
        None,
        Some(report(Uuid::new_v4(), json!([]))),
    )
    .await;
    assert_eq!(got.status, 401);
}

/// グループ「不具合報告」に有効な宛先が居なければ 204 で何もしない (別のグループ・無効な宛先は数えない)
#[tokio::test]
async fn no_recipients_is_204_and_sends_nothing() {
    let app = app().await;
    let t = tenant().await;
    let reporter = user(t, Some(&format!("lw-{}", Uuid::new_v4()))).await;
    let other = json!({"lineworks_user_id": "u-other", "name": "x", "member": true});
    let got = call(
        &app,
        "PUT",
        "/api/notify/lineworks-notice",
        Some(t),
        Some(other),
    )
    .await;
    assert_eq!(got.status, 204);
    member(&app, t, "u-off").await;
    admin()
        .await
        .execute(
            "UPDATE alc_api.notify_recipients SET enabled = false WHERE tenant_id = $1 AND lineworks_user_id = 'u-off'",
            &[&t],
        )
        .await
        .unwrap();
    // 別 tenant の「不具合報告」の宛先も数えない
    let elsewhere = tenant().await;
    member(&app, elsewhere, "u-elsewhere").await;

    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!((got.status, got.body.len()), (204, 0));
    assert!(app.lineworks.calls().is_empty());
    assert!(saved(t).await.is_empty());
}

/// 初めての報告はグループを作って保存し、本文と画像を送る。2 回目は作らず同じグループへ送る
#[tokio::test]
async fn first_report_creates_the_channel_and_the_second_reuses_it() {
    let app = app().await;
    let t = tenant().await;
    let bot = bot_config(t).await;
    let lw = format!("lw-{}", Uuid::new_v4());
    let reporter = user(t, Some(&lw)).await;
    member(&app, t, "u-b").await;
    member(&app, t, "u-a").await;
    // 報告者自身が宛先でも、メンバーには 1 回だけ
    member(&app, t, &lw).await;

    app.lineworks.then_reply_body(200, &created("ch-1", bot));
    // 画像の本文は既定の 2 MiB を超えても通る
    let big = "A".repeat(3 * 1024 * 1024);
    let images = json!([
        {"content_type": "image/png", "data_base64": "cG5n"},
        {"content_type": "image/jpeg", "data_base64": big},
    ]);
    let got = call(&app, "POST", PATH, Some(t), Some(report(reporter, images))).await;
    assert_eq!((got.status, got.body.len()), (204, 0));

    let calls = app.lineworks.calls();
    assert_eq!(calls.len(), 4);
    assert!(calls.iter().all(|c| c.post && c.tenant_id == t));
    assert_eq!(calls[0].path, CHANNELS);
    let got_body = body(&calls[0]);
    // 報告者が先頭、宛先は user_id の順
    assert_eq!(got_body["members"], json!([lw, "u-a", "u-b"]));
    assert_eq!(got_body["title"], "alc報告 山田太郎");
    assert_eq!(calls[1].path, MESSAGES);
    assert_eq!(body(&calls[1]), text_message(bot, "ch-1"));
    assert_eq!(
        body(&calls[2])["content"],
        json!({"type": "image_data", "content_type": "image/png", "data_base64": "cG5n", "file_name": "1.png"})
    );
    assert_eq!(body(&calls[3])["content"]["file_name"], "2.jpg");
    assert_eq!(
        body(&calls[3])["content"]["data_base64"]
            .as_str()
            .unwrap()
            .len(),
        big.len()
    );
    assert_eq!(saved(t).await, vec![(bot, "ch-1".to_owned(), lw.clone())]);

    // 2 回目: 作らない。画像なし
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(got.status, 204);
    let calls = app.lineworks.calls();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[4].path, MESSAGES);
    assert_eq!(body(&calls[4]), text_message(bot, "ch-1"));
    assert_eq!(saved(t).await.len(), 1);
    assert!(app.logs().is_empty());
}

/// 名前が空ならグループ名は「alc報告」、本文は「不具合の報告」
#[tokio::test]
async fn empty_name_and_path() {
    let app = app().await;
    let t = tenant().await;
    let bot = bot_config(t).await;
    let reporter = user(t, Some(&format!("lw-{}", Uuid::new_v4()))).await;
    member(&app, t, "u-a").await;
    app.lineworks.then_reply_body(200, &created("ch-1", bot));
    let input = json!({"reporter_user_id": reporter, "reporter_name": "\u{7} ", "text": ""});
    assert_eq!(
        call(&app, "POST", PATH, Some(t), Some(input)).await.status,
        204
    );
    let calls = app.lineworks.calls();
    assert_eq!(body(&calls[0])["title"], "alc報告");
    assert_eq!(body(&calls[1])["content"]["text"], "不具合の報告");
}

/// 保存したグループへの送信が 403 / 404 なら 1 回だけ作り直して行を更新し、送り直す
#[tokio::test]
async fn a_stale_channel_is_recreated_once() {
    for status in [403, 404] {
        let app = app().await;
        let t = tenant().await;
        let (old_bot, bot) = (bot_config(t).await, bot_config(t).await);
        let lw = format!("lw-{}", Uuid::new_v4());
        let reporter = user(t, Some(&lw)).await;
        member(&app, t, "u-a").await;
        store(t, &lw, old_bot, "ch-old").await;

        app.lineworks.then_reply(status);
        app.lineworks.then_reply_body(200, &created("ch-new", bot));
        let images = json!([{"content_type": "image/webp", "data_base64": "d2VicA=="}]);
        let got = call(&app, "POST", PATH, Some(t), Some(report(reporter, images))).await;
        assert_eq!(got.status, 204);

        let calls = app.lineworks.calls();
        let paths: Vec<&str> = calls.iter().map(|c| c.path.as_str()).collect();
        assert_eq!(paths, [MESSAGES, CHANNELS, MESSAGES, MESSAGES]);
        assert_eq!(body(&calls[0]), text_message(old_bot, "ch-old"));
        assert_eq!(body(&calls[2]), text_message(bot, "ch-new"));
        assert_eq!(body(&calls[3])["content"]["file_name"], "1.webp");
        assert_eq!(body(&calls[3])["to"]["channel_id"], "ch-new");
        assert_eq!(saved(t).await, vec![(bot, "ch-new".to_owned(), lw)]);
        assert_eq!(
            app.logs(),
            [format!(
                "notify: bug report send failed: lineworks (status {status}), recreating channel"
            )]
        );
    }
}

/// 作り直したグループでも断られたら、それ以上作らずに断りを写す。作ったばかりのグループが断られても作り直さない
#[tokio::test]
async fn recreation_happens_at_most_once() {
    let app = app().await;
    let t = tenant().await;
    let bot = bot_config(t).await;
    let lw = format!("lw-{}", Uuid::new_v4());
    let reporter = user(t, Some(&lw)).await;
    member(&app, t, "u-a").await;
    store(t, &lw, bot, "ch-old").await;

    app.lineworks.then_reply(403);
    app.lineworks.then_reply_body(200, &created("ch-new", bot));
    app.lineworks
        .then_reply_body(403, r#"{"error":"forbidden"}"#);
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (403, json!({"error": "forbidden"}))
    );
    assert_eq!(app.lineworks.calls().len(), 3);

    // 作ったばかり (行が無い) なら 404 でも作り直さない
    let app = support::app().await;
    let t = tenant().await;
    let bot = bot_config(t).await;
    let reporter = user(t, Some(&format!("lw-{}", Uuid::new_v4()))).await;
    member(&app, t, "u-a").await;
    app.lineworks.then_reply_body(200, &created("ch-1", bot));
    app.lineworks
        .then_reply_body(404, r#"{"error":"channel_not_found"}"#);
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (404, json!({"error": "channel_not_found"}))
    );
    assert_eq!(app.lineworks.calls().len(), 2);
}

/// 画像の枚数・形式の誤りは 400 で、DB も lineworks-worker も触らない
#[tokio::test]
async fn bad_images_are_rejected() {
    let app = app().await;
    let t = tenant().await;
    let reporter = user(t, Some(&format!("lw-{}", Uuid::new_v4()))).await;
    member(&app, t, "u-a").await;
    let png = json!({"content_type": "image/png", "data_base64": "cG5n"});
    let six = Value::Array(vec![png.clone(); 6]);
    let svg = json!([png, {"content_type": "image/svg+xml", "data_base64": "PHN2Zz4="}]);
    for (images, word) in [(six, "too_many_images"), (svg, "invalid_image_type")] {
        let got = call(&app, "POST", PATH, Some(t), Some(report(reporter, images))).await;
        assert_eq!((got.status, got.json()), (400, json!({"error": word})));
    }
    assert!(app.lineworks.calls().is_empty());
}

/// lineworks-worker の失敗・保存の失敗・DB の失敗。ログは固定の語だけ
#[tokio::test]
async fn upstream_and_db_failures() {
    let app = app().await;
    let t = tenant().await;
    let bot = bot_config(t).await;
    let lw = format!("lw-{}", Uuid::new_v4());
    let reporter = user(t, Some(&lw)).await;
    member(&app, t, "u-a").await;

    // 作れない (届かない・読めない本文・断り)
    app.lineworks.unreachable("fetch");
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (502, json!({"error": "upstream_error"}))
    );
    app.lineworks.reply(200, b"{}");
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (502, json!({"error": "upstream_error"}))
    );
    app.lineworks.reply(500, br#"{"error":"internal_error"}"#);
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (500, json!({"error": "internal_error"}))
    );
    assert!(saved(t).await.is_empty());

    // 保存できない (この tenant に無い bot) → 500、送らない
    app.lineworks.reply(204, b"");
    app.lineworks
        .then_reply_body(200, &created("ch-1", Uuid::new_v4()));
    let before = app.lineworks.calls().len();
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (
            500,
            json!({"error": "internal_error", "message": "save_failed"})
        )
    );
    assert_eq!(app.lineworks.calls().len(), before + 1);
    assert!(saved(t).await.is_empty());

    // 保存したグループへの 403 / 404 以外の断りは作り直さずに写す。画像の送信の断りも写す
    store(t, &lw, bot, "ch-1").await;
    app.lineworks
        .then_reply_body(500, r#"{"error":"internal_error"}"#);
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(got.status, 500);
    app.lineworks.then_reply(204);
    app.lineworks
        .then_reply_body(400, r#"{"error":"invalid_image"}"#);
    let images = json!([{"content_type": "image/gif", "data_base64": "R0lG"}]);
    let got = call(&app, "POST", PATH, Some(t), Some(report(reporter, images))).await;
    assert_eq!(
        (got.status, got.json()),
        (400, json!({"error": "invalid_image"}))
    );

    let logs = app.logs();
    for log in &logs {
        assert!(log.starts_with("notify: bug report "), "{log}");
        for secret in [
            "山田",
            "ボタン",
            "/tenko",
            lw.as_str(),
            "ch-1",
            &t.to_string(),
        ] {
            assert!(!log.contains(secret), "{log}");
        }
    }
    assert!(logs
        .iter()
        .any(|l| l.starts_with("notify: bug report save channel failed: db (")));

    let app = broken_app().await;
    let got = call(
        &app,
        "POST",
        PATH,
        Some(t),
        Some(report(reporter, json!([]))),
    )
    .await;
    assert_eq!(
        (got.status, got.json()),
        (
            500,
            json!({"error": "internal_error", "message": "lookup_failed"})
        )
    );
    let logs = app.logs();
    assert_eq!(logs.len(), 1);
    assert!(logs[0].starts_with("notify: bug report lookup failed: db ("));
}
