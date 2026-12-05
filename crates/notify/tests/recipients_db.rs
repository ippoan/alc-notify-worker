//! 宛先・グループの口を、実 DB (`alc_api_rt` で接続) で通す。
//! 接続先は `NOTIFY_TEST_ADMIN_DATABASE_URL` (無ければ失敗する。tests/support)。
//! 期待値は rust-alc-api の `crates/alc-notify/src/recipients.rs`・`groups.rs` と repo 層の SQL の意味。

mod support;

use serde_json::{json, Value};
use support::*;
use uuid::Uuid;

const RECIPIENTS: &str = "/api/notify/recipients";
const GROUPS: &str = "/api/notify/groups";

fn recipient_body(name: &str, lw: &str) -> Value {
    json!({"name": name, "provider": "lineworks", "lineworks_user_id": lw})
}

async fn create_recipient(app: &App, t: Uuid, name: &str, lw: &str) -> Value {
    let got = call(
        app,
        "POST",
        RECIPIENTS,
        Some(t),
        Some(recipient_body(name, lw)),
    )
    .await;
    assert_eq!(got.status, 201);
    got.json()
}

async fn create_group(app: &App, t: Uuid, name: &str) -> Value {
    let got = call(
        app,
        "POST",
        GROUPS,
        Some(t),
        Some(json!({"name": name, "description": "説明"})),
    )
    .await;
    assert_eq!(got.status, 201);
    got.json()
}

fn id(v: &Value) -> String {
    v["id"].as_str().unwrap().to_owned()
}

fn keys(v: &Value) -> Vec<&str> {
    let mut k: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    k.sort();
    k
}

fn names(v: &Value) -> Vec<&str> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap())
        .collect()
}

/// 作る → 一覧 (名前の順) → 1 件 → 直す (指定の無い項目は元のまま) → 消す。JSON の形は rust の `NotifyRecipient`
#[tokio::test]
async fn recipient_crud() {
    let t = tenant().await;
    let app = app().await;

    let got = call(
        &app,
        "POST",
        RECIPIENTS,
        Some(t),
        Some(json!({
            "name": "山田", "provider": "lineworks", "lineworks_user_id": "lw-yamada",
            "phone_number": "000", "email": "y@example.com"
        })),
    )
    .await;
    assert_eq!(got.status, 201);
    let yamada = got.json();
    assert_eq!(
        keys(&yamada),
        vec![
            "created_at",
            "email",
            "employee_id",
            "enabled",
            "id",
            "line_user_id",
            "lineworks_user_id",
            "name",
            "phone_number",
            "provider",
            "tenant_id",
            "updated_at"
        ]
    );
    assert_eq!(yamada["tenant_id"], json!(t.to_string()));
    assert_eq!(yamada["enabled"], json!(true));
    assert_eq!(yamada["employee_id"], Value::Null);
    assert_eq!(yamada["line_user_id"], Value::Null);
    // chrono の serde と同じ RFC 3339 (UTC は Z)
    let created = yamada["created_at"].as_str().unwrap();
    assert!(created.ends_with('Z'), "{created}");
    chrono::DateTime::parse_from_rfc3339(created).unwrap();
    let line = call(
        &app,
        "POST",
        RECIPIENTS,
        Some(t),
        Some(json!({"name": "伊藤", "provider": "line", "line_user_id": "U1"})),
    )
    .await
    .json();

    let got = call(&app, "GET", RECIPIENTS, Some(t), None).await;
    assert_eq!(got.status, 200);
    assert_eq!(names(&got.json()), vec!["伊藤", "山田"]);

    let path = format!("{RECIPIENTS}/{}", id(&yamada));
    let got = call(&app, "GET", &path, Some(t), None).await;
    assert_eq!((got.status, got.json()), (200, yamada.clone()));

    let got = call(
        &app,
        "PUT",
        &path,
        Some(t),
        Some(json!({"name": "山田太郎", "enabled": false})),
    )
    .await;
    assert_eq!(got.status, 200);
    let updated = got.json();
    assert_eq!(updated["name"], json!("山田太郎"));
    assert_eq!(updated["enabled"], json!(false));
    assert_eq!(updated["email"], json!("y@example.com"));
    assert_eq!(updated["lineworks_user_id"], json!("lw-yamada"));
    // null は「指定なし」(COALESCE。消せない。rust と同じ)
    let got = call(&app, "PUT", &path, Some(t), Some(json!({"email": null}))).await;
    assert_eq!(got.json()["email"], json!("y@example.com"));

    let got = call(&app, "DELETE", &path, Some(t), None).await;
    assert_eq!((got.status, got.body.len()), (204, 0));
    let got = call(&app, "GET", &path, Some(t), None).await;
    assert_eq!((got.status, got.body.len()), (404, 0));
    // 無い行を消しても 204 (rust と同じ)
    let got = call(&app, "DELETE", &path, Some(t), None).await;
    assert_eq!(got.status, 204);
    let got = call(&app, "GET", RECIPIENTS, Some(t), None).await;
    assert_eq!(got.json(), json!([line]));
    assert!(app.logs.lock().unwrap().is_empty());
}

/// 無い行を直す → 500 (rust の `fetch_one` と同じ)。provider が許す語の外 → 400 `invalid_provider` (DB の CHECK に届かない)。
/// 500 は本文なし、ログは固定の語と kind だけ
#[tokio::test]
async fn recipient_update_missing_and_constraint() {
    let t = tenant().await;
    let app = app().await;
    let missing = Uuid::new_v4();
    let got = call(
        &app,
        "PUT",
        &format!("{RECIPIENTS}/{missing}"),
        Some(t),
        Some(json!({"name": "x"})),
    )
    .await;
    assert_eq!((got.status, got.body.len()), (500, 0));
    // provider の語が許す語の外 (検査で 400。DB には届かない)
    let got = call(
        &app,
        "POST",
        RECIPIENTS,
        Some(t),
        Some(json!({"name": "x", "provider": "mail", "lineworks_user_id": "lw-x"})),
    )
    .await;
    assert_eq!(got.status, 400);
    assert_eq!(got.json(), json!({"error": "invalid_provider"}));
    let logs = app.logs.lock().unwrap().clone();
    assert_eq!(
        logs,
        vec!["notify: update recipient failed: db (other)".to_owned()]
    );
    for l in &logs {
        assert!(!l.contains(&t.to_string()) && !l.contains(&missing.to_string()));
    }
}

/// bulk: lineworks_user_id で既存と突き合わせて直す / 作る / 飛ばす。グループへの追加は best-effort
#[tokio::test]
async fn recipient_bulk_upsert() {
    let t = tenant().await;
    let other = tenant().await;
    let app = app().await;
    let existing = create_recipient(&app, t, "旧名", "lw-1").await;
    // line の宛先 (lineworks_user_id 無し) は対応表に入らない
    call(
        &app,
        "POST",
        RECIPIENTS,
        Some(t),
        Some(json!({"name": "LINE", "provider": "line", "line_user_id": "U9"})),
    )
    .await;
    let g = create_group(&app, t, "班").await;
    let other_group = create_group(&app, other, "別").await;

    let got = call(
        &app,
        "POST",
        &format!("{RECIPIENTS}/bulk"),
        Some(t),
        Some(json!({
            "recipients": [
                {"name": "新名", "provider": "lineworks", "lineworks_user_id": "lw-1", "email": "a@example.com"},
                {"name": "追加", "provider": "lineworks", "lineworks_user_id": "lw-2"},
                {"name": "IDなし", "provider": "line", "line_user_id": "U2"},
                {"name": "重複", "provider": "lineworks", "lineworks_user_id": "lw-2"}
            ],
            "group_ids": [id(&g), id(&other_group)]
        })),
    )
    .await;
    assert_eq!(got.status, 200);
    let body = got.json();
    assert_eq!(
        keys(&body),
        vec!["created", "skipped", "touched_recipient_ids", "updated"]
    );
    assert_eq!(body["created"], json!(1));
    assert_eq!(body["updated"], json!(1));
    assert_eq!(
        body["skipped"],
        json!([
            {"index": 2, "reason": "missing_lineworks_user_id"},
            {"index": 3, "reason": "db_error"}
        ])
    );
    let touched = body["touched_recipient_ids"].as_array().unwrap().clone();
    assert_eq!(touched.len(), 2);
    assert_eq!(touched[0], existing["id"]);

    let got = call(
        &app,
        "GET",
        &format!("{RECIPIENTS}/{}", id(&existing)),
        Some(t),
        None,
    )
    .await
    .json();
    assert_eq!(got["name"], json!("新名"));
    assert_eq!(got["email"], json!("a@example.com"));

    // 自分の tenant のグループには入り、別 tenant のグループへの追加は断られてログだけ
    let members = call(
        &app,
        "GET",
        &format!("{GROUPS}/{}/members", id(&g)),
        Some(t),
        None,
    )
    .await
    .json();
    assert_eq!(names(&members), vec!["新名", "追加"]);
    assert_eq!(
        *app.logs.lock().unwrap(),
        vec![
            "notify: bulk upsert recipient failed: db (23505)".to_owned(),
            "notify: bulk add members failed: db (42501)".to_owned(),
        ]
    );

    // group_ids は省ける。空の recipients は全部 0
    let got = call(
        &app,
        "POST",
        &format!("{RECIPIENTS}/bulk"),
        Some(t),
        Some(json!({"recipients": []})),
    )
    .await;
    assert_eq!(
        got.json(),
        json!({"created": 0, "updated": 0, "skipped": [], "touched_recipient_ids": []})
    );
}

/// グループの CRUD とメンバー (追加は冪等・空の追加は 204・外す)。JSON の形は rust の `NotifyGroup`
#[tokio::test]
async fn group_crud_and_members() {
    let t = tenant().await;
    let app = app().await;
    let b = create_group(&app, t, "B班").await;
    assert_eq!(
        keys(&b),
        vec![
            "created_at",
            "description",
            "id",
            "name",
            "tenant_id",
            "updated_at"
        ]
    );
    assert_eq!(b["description"], json!("説明"));
    let got = call(&app, "POST", GROUPS, Some(t), Some(json!({"name": "A班"}))).await;
    assert_eq!(got.status, 201);
    assert_eq!(got.json()["description"], Value::Null);

    let got = call(&app, "GET", GROUPS, Some(t), None).await;
    assert_eq!(names(&got.json()), vec!["A班", "B班"]);

    let path = format!("{GROUPS}/{}", id(&b));
    let got = call(&app, "GET", &path, Some(t), None).await;
    assert_eq!((got.status, got.json()), (200, b.clone()));
    let got = call(&app, "PUT", &path, Some(t), Some(json!({"name": "C班"}))).await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["name"], json!("C班"));
    assert_eq!(got.json()["description"], json!("説明"));

    let r1 = create_recipient(&app, t, "鈴木", "lw-s").await;
    let r2 = create_recipient(&app, t, "佐藤", "lw-a").await;
    let members = format!("{path}/members");
    for ids in [json!([id(&r1), id(&r2)]), json!([id(&r1)]), json!([])] {
        let got = call(
            &app,
            "POST",
            &members,
            Some(t),
            Some(json!({"recipient_ids": ids})),
        )
        .await;
        assert_eq!((got.status, got.body.len()), (204, 0));
    }
    let got = call(&app, "GET", &members, Some(t), None).await;
    assert_eq!(got.status, 200);
    let list = got.json();
    assert_eq!(names(&list), vec!["佐藤", "鈴木"]);
    assert_eq!(list[0], r2);

    let got = call(
        &app,
        "DELETE",
        &format!("{members}/{}", id(&r2)),
        Some(t),
        None,
    )
    .await;
    assert_eq!(got.status, 204);
    let got = call(&app, "GET", &members, Some(t), None).await;
    assert_eq!(names(&got.json()), vec!["鈴木"]);

    // 宛先を消すとメンバーからも消える (ON DELETE CASCADE)
    call(
        &app,
        "DELETE",
        &format!("{RECIPIENTS}/{}", id(&r1)),
        Some(t),
        None,
    )
    .await;
    let got = call(&app, "GET", &members, Some(t), None).await;
    assert_eq!(got.json(), json!([]));

    let got = call(&app, "DELETE", &path, Some(t), None).await;
    assert_eq!(got.status, 204);
    let got = call(&app, "GET", &path, Some(t), None).await;
    assert_eq!(got.status, 404);
    // 無いグループを直す → 500 (rust と同じ)。同じ名前を作る → 500 (UNIQUE)
    let got = call(&app, "PUT", &path, Some(t), Some(json!({"name": "x"}))).await;
    assert_eq!((got.status, got.body.len()), (500, 0));
    let got = call(&app, "POST", GROUPS, Some(t), Some(json!({"name": "A班"}))).await;
    assert_eq!(got.status, 500);
    assert_eq!(
        *app.logs.lock().unwrap(),
        vec![
            "notify: update group failed: db (other)".to_owned(),
            "notify: create group failed: db (23505)".to_owned(),
        ]
    );
}

/// 別 tenant の行は見えず、直せず、消せない (RLS と WHERE tenant_id)
#[tokio::test]
async fn other_tenant_is_invisible() {
    let t = tenant().await;
    let other = tenant().await;
    let app = app().await;
    let r = create_recipient(&app, t, "本人", "lw-me").await;
    let g = create_group(&app, t, "班").await;
    let members = format!("{GROUPS}/{}/members", id(&g));
    call(
        &app,
        "POST",
        &members,
        Some(t),
        Some(json!({"recipient_ids": [id(&r)]})),
    )
    .await;
    let r_path = format!("{RECIPIENTS}/{}", id(&r));
    let g_path = format!("{GROUPS}/{}", id(&g));

    let got = call(&app, "GET", RECIPIENTS, Some(other), None).await;
    assert_eq!((got.status, got.json()), (200, json!([])));
    let got = call(&app, "GET", GROUPS, Some(other), None).await;
    assert_eq!(got.json(), json!([]));
    assert_eq!(
        call(&app, "GET", &r_path, Some(other), None).await.status,
        404
    );
    assert_eq!(
        call(&app, "GET", &g_path, Some(other), None).await.status,
        404
    );
    let got = call(&app, "GET", &members, Some(other), None).await;
    assert_eq!(got.json(), json!([]));
    let got = call(
        &app,
        "PUT",
        &r_path,
        Some(other),
        Some(json!({"name": "乗っ取り"})),
    )
    .await;
    assert_eq!(got.status, 500);
    let got = call(
        &app,
        "PUT",
        &g_path,
        Some(other),
        Some(json!({"name": "乗っ取り"})),
    )
    .await;
    assert_eq!(got.status, 500);
    // 消す・外す・足すは 204 / 500 でも、行は残る
    assert_eq!(
        call(&app, "DELETE", &r_path, Some(other), None)
            .await
            .status,
        204
    );
    assert_eq!(
        call(&app, "DELETE", &g_path, Some(other), None)
            .await
            .status,
        204
    );
    assert_eq!(
        call(
            &app,
            "DELETE",
            &format!("{members}/{}", id(&r)),
            Some(other),
            None
        )
        .await
        .status,
        204
    );
    let got = call(
        &app,
        "POST",
        &members,
        Some(other),
        Some(json!({"recipient_ids": [id(&r)]})),
    )
    .await;
    // other から見て r は無い宛先 → 404 (group の RLS より先に宛先の tenant で断る)
    assert_eq!(got.status, 404);
    // 別 tenant の bulk は、t の lineworks_user_id と突き合わない (別の行を作る)
    let got = call(
        &app,
        "POST",
        &format!("{RECIPIENTS}/bulk"),
        Some(other),
        Some(json!({"recipients": [recipient_body("他社", "lw-me")]})),
    )
    .await;
    let body = got.json();
    assert_eq!((&body["created"], &body["updated"]), (&json!(1), &json!(0)));

    let got = call(&app, "GET", &r_path, Some(t), None).await;
    assert_eq!(got.json()["name"], json!("本人"));
    let got = call(&app, "GET", &g_path, Some(t), None).await;
    assert_eq!(got.json()["name"], json!("班"));
    let got = call(&app, "GET", &members, Some(t), None).await;
    assert_eq!(names(&got.json()), vec!["本人"]);
    let got = call(&app, "GET", RECIPIENTS, Some(t), None).await;
    assert_eq!(names(&got.json()), vec!["本人"]);
}

async fn member_rows(group: &Value) -> i64 {
    let g: Uuid = id(group).parse().unwrap();
    admin()
        .await
        .query_one(
            "SELECT count(*) FROM alc_api.notify_recipient_groups WHERE group_id = $1",
            &[&g],
        )
        .await
        .unwrap()
        .get(0)
}

/// 別 tenant の宛先・存在しない宛先は自分のグループに足せない: 404 (本文なし・ログなし) で、1 つでも混ざれば何も足さない。
/// rust はここを検査せず、RLS (group の tenant しか見ない) と FK (RLS を通らない) を抜けて別 tenant の宛先が入った
#[tokio::test]
async fn add_members_rejects_other_tenant_recipient() {
    let t = tenant().await;
    let other = tenant().await;
    let app = app().await;
    let mine = create_recipient(&app, t, "自社", "lw-mine").await;
    let theirs = create_recipient(&app, other, "他社", "lw-theirs").await;
    let g = create_group(&app, t, "班").await;
    let members = format!("{GROUPS}/{}/members", id(&g));

    for ids in [
        json!([id(&theirs)]),
        json!([id(&mine), id(&theirs)]),
        json!([id(&mine), Uuid::new_v4()]),
    ] {
        let got = call(
            &app,
            "POST",
            &members,
            Some(t),
            Some(json!({"recipient_ids": ids})),
        )
        .await;
        assert_eq!((got.status, got.body.len()), (404, 0));
        assert_eq!(member_rows(&g).await, 0, "行が増えた");
    }
    // 同じ id の重複は 1 つとして数える
    let got = call(
        &app,
        "POST",
        &members,
        Some(t),
        Some(json!({"recipient_ids": [id(&mine), id(&mine)]})),
    )
    .await;
    assert_eq!(got.status, 204);
    assert_eq!(member_rows(&g).await, 1);
    let got = call(&app, "GET", &members, Some(t), None).await;
    assert_eq!(names(&got.json()), vec!["自社"]);
    assert!(app.logs.lock().unwrap().is_empty());
}

/// X-Tenant-ID が無い・UUID でない → 401。読めない body・method・path は axum の既定 (rust と同じ)
#[tokio::test]
async fn tenant_header_and_rejections() {
    let t = tenant().await;
    let app = app().await;
    let paths = [
        ("GET", RECIPIENTS.to_owned()),
        ("POST", format!("{RECIPIENTS}/bulk")),
        ("GET", format!("{RECIPIENTS}/{}", Uuid::new_v4())),
        ("GET", GROUPS.to_owned()),
        ("GET", format!("{GROUPS}/{}/members", Uuid::new_v4())),
        (
            "DELETE",
            format!("{GROUPS}/{}/members/{}", Uuid::new_v4(), Uuid::new_v4()),
        ),
    ];
    for (method, path) in &paths {
        let got = call(&app, method, path, None, None).await;
        assert_eq!(got.status, 401, "{method} {path}");
    }
    let got = {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;
        app.router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(RECIPIENTS)
                    .header("X-Tenant-ID", "not-a-uuid")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    };
    assert_eq!(got.as_u16(), 401);

    // 必須の項目が無い → 422、id が UUID でない → 400、bulk に GET → 405、知らない path → 404
    let got = call(
        &app,
        "POST",
        RECIPIENTS,
        Some(t),
        Some(json!({"name": "x"})),
    )
    .await;
    assert_eq!(got.status, 422);
    let got = call(&app, "POST", GROUPS, Some(t), Some(json!({}))).await;
    assert_eq!(got.status, 422);
    let got = call(
        &app,
        "POST",
        &format!("{GROUPS}/{}/members", Uuid::new_v4()),
        Some(t),
        Some(json!({})),
    )
    .await;
    assert_eq!(got.status, 422);
    let got = call(&app, "GET", &format!("{RECIPIENTS}/x"), Some(t), None).await;
    assert_eq!(got.status, 400);
    let got = call(&app, "GET", &format!("{RECIPIENTS}/bulk"), Some(t), None).await;
    assert_eq!(got.status, 405);
    let got = call(&app, "GET", "/api/notify/nothing", Some(t), None).await;
    assert_eq!(got.status, 404);
    assert!(app.logs.lock().unwrap().is_empty());
}

/// 接続が切れた DB: どの口も 500 (本文なし)。ログは固定の語と kind だけ
#[tokio::test]
async fn db_failure_is_500_with_fixed_logs() {
    let t = tenant().await;
    let app = broken_app().await;
    let r = Uuid::new_v4();
    let g = Uuid::new_v4();
    let body_r = recipient_body("x", "lw-x");
    let cases: Vec<(&str, String, Option<Value>, &str)> = vec![
        ("GET", RECIPIENTS.into(), None, "list recipients"),
        (
            "POST",
            RECIPIENTS.into(),
            Some(body_r.clone()),
            "create recipient",
        ),
        (
            "POST",
            format!("{RECIPIENTS}/bulk"),
            Some(json!({"recipients": [body_r]})),
            "bulk list recipients",
        ),
        ("GET", format!("{RECIPIENTS}/{r}"), None, "get recipient"),
        (
            "PUT",
            format!("{RECIPIENTS}/{r}"),
            Some(json!({})),
            "update recipient",
        ),
        (
            "DELETE",
            format!("{RECIPIENTS}/{r}"),
            None,
            "delete recipient",
        ),
        ("GET", GROUPS.into(), None, "list groups"),
        (
            "POST",
            GROUPS.into(),
            Some(json!({"name": "x"})),
            "create group",
        ),
        ("GET", format!("{GROUPS}/{g}"), None, "get group"),
        (
            "PUT",
            format!("{GROUPS}/{g}"),
            Some(json!({})),
            "update group",
        ),
        ("DELETE", format!("{GROUPS}/{g}"), None, "delete group"),
        (
            "GET",
            format!("{GROUPS}/{g}/members"),
            None,
            "list group members",
        ),
        (
            "POST",
            format!("{GROUPS}/{g}/members"),
            Some(json!({"recipient_ids": [r]})),
            "add group members",
        ),
        (
            "DELETE",
            format!("{GROUPS}/{g}/members/{r}"),
            None,
            "remove group member",
        ),
    ];
    for (method, path, body, what) in cases {
        app.logs.lock().unwrap().clear();
        let got = call(&app, method, &path, Some(t), body).await;
        assert_eq!((got.status, got.body.len()), (500, 0), "{method} {path}");
        let logs = app.logs.lock().unwrap().clone();
        assert_eq!(logs.len(), 1, "{method} {path}");
        assert!(
            logs[0].starts_with(&format!("notify: {what} failed: db (")),
            "{}",
            logs[0]
        );
        for id in [t, r, g] {
            assert!(!logs[0].contains(&id.to_string()));
        }
    }
}

// ---- 宛先の作成の補助 ----

/// auth-worker の identity のヘッダーで role だけ変える
fn as_role(t: Uuid, role: &str) -> Vec<(&'static str, String)> {
    let mut h = identity(t, Uuid::new_v4());
    h.iter_mut().find(|(k, _)| *k == "X-User-Role").unwrap().1 = role.to_owned();
    h
}

fn with_email(name: &str, lw: &str, email: &str) -> Value {
    json!({"name": name, "provider": "lineworks", "lineworks_user_id": lw, "email": email})
}

async fn create_recipient_with_email(
    app: &App,
    t: Uuid,
    name: &str,
    lw: &str,
    email: &str,
) -> Value {
    let got = call(
        app,
        "POST",
        RECIPIENTS,
        Some(t),
        Some(with_email(name, lw, email)),
    )
    .await;
    assert_eq!(got.status, 201);
    got.json()
}

// ---- provider 'email' と provider ごとの必須 (Refs ippoan/alc-app#436) ----
// migration 178 で provider に 'email' が入った。DB の CHECK 違反を 500 にしないため、POST / PUT は先に 400 の固定の語で断る。
// PUT は既存の行と合成して検査する (送らなかった項目は COALESCE で既存の値のまま)。

fn error_of(got: &Got) -> Value {
    got.json()["error"].clone()
}

/// POST: provider が許す語の外は `invalid_provider`、provider ごとの必須 (空・空白だけも空) が無ければ 400。何も保存しない
#[tokio::test]
async fn recipient_post_requires_per_provider_field() {
    let t = tenant().await;
    let app = app().await;
    let cases = [
        (
            json!({"name": "x", "provider": "sms", "email": "a@example.test"}),
            "invalid_provider",
        ),
        (
            json!({"name": "x", "provider": "", "lineworks_user_id": "lw"}),
            "invalid_provider",
        ),
        (
            json!({"name": "x", "provider": "line"}),
            "line_user_id_required",
        ),
        (
            json!({"name": "x", "provider": "line", "line_user_id": ""}),
            "line_user_id_required",
        ),
        (
            json!({"name": "x", "provider": "line", "line_user_id": "  "}),
            "line_user_id_required",
        ),
        // 別の provider の ID があっても、自分の provider の ID が無ければ断る
        (
            json!({"name": "x", "provider": "line", "lineworks_user_id": "lw"}),
            "line_user_id_required",
        ),
        (
            json!({"name": "x", "provider": "lineworks"}),
            "lineworks_user_id_required",
        ),
        (
            json!({"name": "x", "provider": "lineworks", "lineworks_user_id": ""}),
            "lineworks_user_id_required",
        ),
        (
            json!({"name": "x", "provider": "lineworks", "lineworks_user_id": " \t"}),
            "lineworks_user_id_required",
        ),
        (
            json!({"name": "x", "provider": "lineworks", "line_user_id": "U"}),
            "lineworks_user_id_required",
        ),
        (json!({"name": "x", "provider": "email"}), "email_required"),
        (
            json!({"name": "x", "provider": "email", "email": ""}),
            "email_required",
        ),
        (
            json!({"name": "x", "provider": "email", "email": "   "}),
            "email_required",
        ),
        (
            json!({"name": "x", "provider": "email", "lineworks_user_id": "lw"}),
            "email_required",
        ),
    ];
    for (body, want) in cases {
        let got = call(&app, "POST", RECIPIENTS, Some(t), Some(body.clone())).await;
        assert_eq!(got.status, 400, "{body}");
        assert_eq!(error_of(&got), want, "{body}");
    }
    let got = call(&app, "GET", RECIPIENTS, Some(t), None).await;
    assert_eq!(got.json(), json!([]));
    assert!(app.logs.lock().unwrap().is_empty());
}

/// provider 'email' の宛先: メールアドレスだけで作れる (201)。ID の列は null。一覧・1 件で読める
#[tokio::test]
async fn email_provider_recipient_create_and_update() {
    let t = tenant().await;
    let app = app().await;
    let admin = identity(t, Uuid::new_v4());
    let got = call_with(
        &app,
        "POST",
        RECIPIENTS,
        &admin,
        Some(json!({"name": "メール太郎", "provider": "email", "email": "Taro@Example.test"})),
    )
    .await;
    assert_eq!(got.status, 201);
    let r = got.json();
    assert_eq!(r["provider"], "email");
    assert_eq!(r["email"], "Taro@Example.test");
    assert_eq!(r["lineworks_user_id"], Value::Null);
    assert_eq!(r["line_user_id"], Value::Null);
    let path = format!("{RECIPIENTS}/{}", id(&r));

    // 名前だけ直す (provider・email は既存のまま) → 200
    let got = call_with(
        &app,
        "PUT",
        &path,
        &admin,
        Some(json!({"name": "メール次郎"})),
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["email"], "Taro@Example.test");
    // email を空白にする → 400 (既存の値ではなく入力を見る)。行は変わらない
    for blank in ["", "   "] {
        let got = call_with(&app, "PUT", &path, &admin, Some(json!({"email": blank}))).await;
        assert_eq!((got.status, error_of(&got)), (400, json!("email_required")));
    }
    let got = call_with(&app, "GET", &path, &admin, None).await;
    assert_eq!(got.json()["email"], "Taro@Example.test");
    // 別のアドレスに変える → 200
    let got = call_with(
        &app,
        "PUT",
        &path,
        &admin,
        Some(json!({"email": "jiro@example.test"})),
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["email"], "jiro@example.test");
    // lineworks に変えるなら lineworks_user_id が要る。送れば通る
    let got = call_with(
        &app,
        "PUT",
        &path,
        &admin,
        Some(json!({"provider": "lineworks"})),
    )
    .await;
    assert_eq!(
        (got.status, error_of(&got)),
        (400, json!("lineworks_user_id_required"))
    );
    let got = call_with(
        &app,
        "PUT",
        &path,
        &admin,
        Some(json!({"provider": "lineworks", "lineworks_user_id": "lw-j"})),
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["provider"], "lineworks");
    assert!(app.logs.lock().unwrap().is_empty());
}

/// PUT は既存の行と合成して検査する: provider だけ送っても既存の項目で足りれば通り、足りなければ 400。語の外は `invalid_provider`
#[tokio::test]
async fn recipient_put_validates_merged_row() {
    let t = tenant().await;
    let app = app().await;
    // lineworks の宛先 (email あり) と (email なし)
    let with = create_recipient_with_email(&app, t, "あり", "lw-a", "a@example.test").await;
    let without = create_recipient(&app, t, "なし", "lw-b").await;
    let (with_path, without_path) = (
        format!("{RECIPIENTS}/{}", id(&with)),
        format!("{RECIPIENTS}/{}", id(&without)),
    );

    // provider だけ送る: email が既存の行は通る
    let got = call(
        &app,
        "PUT",
        &with_path,
        Some(t),
        Some(json!({"provider": "email"})),
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["provider"], "email");
    // email が無い行は 400 (行は lineworks のまま)
    let got = call(
        &app,
        "PUT",
        &without_path,
        Some(t),
        Some(json!({"provider": "email"})),
    )
    .await;
    assert_eq!((got.status, error_of(&got)), (400, json!("email_required")));
    let got = call(&app, "GET", &without_path, Some(t), None).await;
    assert_eq!(got.json()["provider"], "lineworks");
    // line の ID が無い行を line に
    let got = call(
        &app,
        "PUT",
        &without_path,
        Some(t),
        Some(json!({"provider": "line"})),
    )
    .await;
    assert_eq!(
        (got.status, error_of(&got)),
        (400, json!("line_user_id_required"))
    );
    let got = call(
        &app,
        "PUT",
        &without_path,
        Some(t),
        Some(json!({"provider": "line", "line_user_id": "U-b"})),
    )
    .await;
    assert_eq!(got.status, 200);
    // provider の語の外
    let got = call(
        &app,
        "PUT",
        &without_path,
        Some(t),
        Some(json!({"provider": "sms"})),
    )
    .await;
    assert_eq!(
        (got.status, error_of(&got)),
        (400, json!("invalid_provider"))
    );
    // lineworks の行の lineworks_user_id を空にする
    let got = call(
        &app,
        "PUT",
        &with_path,
        Some(t),
        Some(json!({"provider": "lineworks"})),
    )
    .await;
    assert_eq!(got.status, 200);
    let got = call(
        &app,
        "PUT",
        &with_path,
        Some(t),
        Some(json!({"lineworks_user_id": " "})),
    )
    .await;
    assert_eq!(
        (got.status, error_of(&got)),
        (400, json!("lineworks_user_id_required"))
    );
    assert!(app.logs.lock().unwrap().is_empty());
}

/// admin でなくても email の宛先は作れる・直せる
#[tokio::test]
async fn email_provider_non_admin_can_save() {
    let t = tenant().await;
    let app = app().await;
    let member = as_role(t, "member");
    let got = call_with(
        &app,
        "POST",
        RECIPIENTS,
        &member,
        Some(json!({"name": "メール", "provider": "email", "email": "m@example.test"})),
    )
    .await;
    assert_eq!(got.status, 201);
    let path = format!("{RECIPIENTS}/{}", id(&got.json()));
    let got = call_with(
        &app,
        "PUT",
        &path,
        &member,
        Some(json!({"email": "n@example.test"})),
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["email"], "n@example.test");
}

// ---- 宛先と社員マスタの結び付け (migration 184。Refs ippoan/alc-app#436) ----
// 社員の一覧・PUT での結び付け / 解除・氏名での自動結合。どれも admin だけ。

/// 社員を 1 人作る (superuser で。`code` は社員コード、削除済みにもできる)
async fn employee(t: Uuid, name: &str, code: Option<&str>, deleted: bool) -> Uuid {
    let id = Uuid::new_v4();
    admin()
        .await
        .execute(
            "INSERT INTO alc_api.employees (id, tenant_id, nfc_id, name, code, deleted_at) \
             VALUES ($1, $2, $3, $4, $5, CASE WHEN $6 THEN NOW() END)",
            &[&id, &t, &format!("nfc-{id}"), &name, &code, &deleted],
        )
        .await
        .unwrap();
    id
}

fn put_as(
    t: Uuid,
    role: &str,
    rid: &str,
    body: Value,
) -> (Vec<(&'static str, String)>, String, Value) {
    (as_role(t, role), format!("{RECIPIENTS}/{rid}"), body)
}

async fn put_employee(t: Uuid, app: &App, role: &str, rid: &str, body: Value) -> Got {
    let (h, path, body) = put_as(t, role, rid, body);
    call_with(app, "PUT", &path, &h, Some(body)).await
}

/// 社員の一覧は admin だけ。削除済み・別 tenant を除き、社員コードの順 (コードの無い人は後ろ)
#[tokio::test]
async fn employees_list() {
    let t = tenant().await;
    let other = tenant().await;
    let app = app().await;
    let b = employee(t, "乙", Some("20"), false).await;
    let a = employee(t, "甲", Some("10"), false).await;
    let none = employee(t, "丙", None, false).await;
    employee(t, "削除", Some("00"), true).await;
    employee(other, "他社", Some("01"), false).await;
    // role は employees.role の配列。既定は driver。複数も返す
    admin()
        .await
        .execute(
            "UPDATE alc_api.employees SET role = ARRAY['driver', 'manager']::text[] WHERE id = $1",
            &[&b],
        )
        .await
        .unwrap();
    admin()
        .await
        .execute(
            "UPDATE alc_api.employees SET role = ARRAY['admin']::text[] WHERE id = $1",
            &[&none],
        )
        .await
        .unwrap();

    let got = call_with(
        &app,
        "GET",
        "/api/notify/employees",
        &as_role(t, "user"),
        None,
    )
    .await;
    assert_eq!((got.status, error_of(&got)), (403, json!("forbidden")));
    let got = call(&app, "GET", "/api/notify/employees", Some(t), None).await;
    assert_eq!(got.status, 403);

    let got = call_with(
        &app,
        "GET",
        "/api/notify/employees",
        &as_role(t, "admin"),
        None,
    )
    .await;
    assert_eq!(got.status, 200);
    let list = got.json();
    assert_eq!(
        list,
        json!([
            {"id": a, "name": "甲", "code": "10", "role": ["driver"]},
            {"id": b, "name": "乙", "code": "20", "role": ["driver", "manager"]},
            {"id": none, "name": "丙", "code": null, "role": ["admin"]},
        ])
    );
    assert!(app.logs.lock().unwrap().is_empty());
}

/// PUT の employee_id: UUID で結び付け・null で外す・送らなければ変えない。admin だけ。
/// 他の宛先に結び付いた社員は 409、この tenant に無い・削除済みの社員は 400。社員を消したら結び付けだけ外れる
#[tokio::test]
async fn recipient_put_links_employee() {
    let t = tenant().await;
    let other = tenant().await;
    let app = app().await;
    let r1 = id(&create_recipient(&app, t, "一", "lw-1").await);
    let r2 = id(&create_recipient(&app, t, "二", "lw-2").await);
    let emp = employee(t, "社員", Some("1"), false).await;
    let gone = employee(t, "退職", None, true).await;
    let foreign = employee(other, "他社", None, false).await;

    // admin でなければ 403 (null でも)。何も変わらない
    for body in [json!({"employee_id": emp}), json!({"employee_id": null})] {
        let got = put_employee(t, &app, "user", &r1, body).await;
        assert_eq!((got.status, error_of(&got)), (403, json!("forbidden")));
    }
    // 結び付ける
    let got = put_employee(t, &app, "admin", &r1, json!({"employee_id": emp})).await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["employee_id"], json!(emp));
    // 一覧・1 件の応答にも載る
    let got = call(&app, "GET", &format!("{RECIPIENTS}/{r1}"), Some(t), None).await;
    assert_eq!(got.json()["employee_id"], json!(emp));
    let listed = call(&app, "GET", RECIPIENTS, Some(t), None).await.json();
    assert_eq!(listed[0]["employee_id"], json!(emp));
    assert_eq!(listed[1]["employee_id"], Value::Null);
    // 送らなければ変えない (admin でなくてもほかの項目は直せる)
    let got = call(
        &app,
        "PUT",
        &format!("{RECIPIENTS}/{r1}"),
        Some(t),
        Some(json!({"name": "一 改"})),
    )
    .await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["employee_id"], json!(emp));
    // 同じ社員を別の宛先へは 409。その宛先は結び付かないまま、接続はそのまま使える
    let got = put_employee(t, &app, "admin", &r2, json!({"employee_id": emp})).await;
    assert_eq!(
        (got.status, error_of(&got)),
        (409, json!("employee_already_linked"))
    );
    let got = call(&app, "GET", &format!("{RECIPIENTS}/{r2}"), Some(t), None).await;
    assert_eq!(got.json()["employee_id"], Value::Null);
    // 同じ宛先に同じ社員を入れ直すのは通る
    let got = put_employee(t, &app, "admin", &r1, json!({"employee_id": emp})).await;
    assert_eq!(got.status, 200);
    // 無い社員・削除済み・別 tenant の社員は 400
    for bad in [Uuid::new_v4(), gone, foreign] {
        let got = put_employee(t, &app, "admin", &r2, json!({"employee_id": bad})).await;
        assert_eq!(
            (got.status, error_of(&got)),
            (400, json!("employee_not_found"))
        );
    }
    // 外す → 別の宛先に付けられる
    let got = put_employee(t, &app, "admin", &r1, json!({"employee_id": null})).await;
    assert_eq!(got.status, 200);
    assert_eq!(got.json()["employee_id"], Value::Null);
    let got = put_employee(t, &app, "admin", &r2, json!({"employee_id": emp})).await;
    assert_eq!(got.status, 200);
    // 社員を消すと結び付けだけが外れる (宛先は残る)
    admin()
        .await
        .execute("DELETE FROM alc_api.employees WHERE id = $1", &[&emp])
        .await
        .unwrap();
    let got = call(&app, "GET", &format!("{RECIPIENTS}/{r2}"), Some(t), None).await;
    assert_eq!(
        (got.status, got.json()["employee_id"].clone()),
        (200, Value::Null)
    );
    assert!(app.logs.lock().unwrap().is_empty());
}

fn link_body(dry_run: bool) -> Value {
    json!({"dry_run": dry_run})
}

fn link_uri() -> &'static str {
    "/api/notify/recipients/link-employees-by-name"
}

/// `skipped` を (宛先の名前, 理由) の列にする (名前の順)
fn skipped_of(v: &Value) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = v["skipped"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| {
            (
                s["recipient_name"].as_str().unwrap().to_owned(),
                s["reason"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    out.sort();
    out
}

/// 氏名での自動結合: dry_run (既定) は書かず、確定で書く。空白 (半角・全角) を除いて比べ、
/// 一致する社員がちょうど 1 人・宛先も社員も未結合のものだけを結ぶ
#[tokio::test]
async fn link_employees_by_name_rules() {
    let t = tenant().await;
    let other = tenant().await;
    let app = app().await;
    let admin_h = as_role(t, "admin");
    let post = |body: Option<Value>| {
        let (app, h) = (&app, &admin_h);
        async move { call_with(app, "POST", link_uri(), h, body).await }
    };

    // 宛先 (lw の ID は一意)
    let yamada = id(&create_recipient(&app, t, "山田 太郎", "lw-1").await);
    let hanako = id(&create_recipient(&app, t, "山田\u{3000}花子", "lw-2").await);
    create_recipient(&app, t, "高橋", "lw-3").await; // 社員がいない
    create_recipient(&app, t, "鈴木 一", "lw-4").await; // 同名の社員が 2 人
    create_recipient(&app, t, "田中 三郎", "lw-5").await; // 同名の宛先が 2 つ
    create_recipient(&app, t, "田中三郎", "lw-6").await;
    let ito = id(&create_recipient(&app, t, "伊藤 四郎", "lw-7").await); // 既に結び付いている
    create_recipient(&app, t, "渡辺 五郎", "lw-8").await; // 社員は他の宛先に結び付いている
    let taken = id(&create_recipient(&app, t, "別の呼び名", "lw-9").await);
    create_recipient(&app, t, "  \u{3000} ", "lw-10").await; // 空白だけ
    create_recipient(&app, t, "退職 者", "lw-11").await; // 社員は削除済み
    create_recipient(&app, t, "他社 人", "lw-12").await; // 同名の社員は別 tenant
    let kobayashi = id(&create_recipient(&app, t, "小林 六郎", "lw-13").await);

    // 社員
    let e_yamada = employee(t, "山田太郎", Some("1"), false).await;
    let e_hanako = employee(t, "山田 花子", Some("2"), false).await;
    employee(t, "鈴木一", None, false).await;
    employee(t, "鈴木 一", None, false).await;
    employee(t, "田中三郎", None, false).await;
    let e_ito = employee(t, "伊藤四郎", None, false).await;
    let e_watanabe = employee(t, "渡辺五郎", None, false).await;
    employee(t, "", None, false).await; // 名前が空の社員とも合わせない
    employee(t, "退職者", None, true).await;
    employee(other, "他社人", None, false).await;
    let e_kobayashi = employee(t, "小林六郎", Some("9"), false).await;
    for (r, e) in [(&ito, e_ito), (&taken, e_watanabe)] {
        let got = put_employee(t, &app, "admin", r, json!({"employee_id": e})).await;
        assert_eq!(got.status, 200);
    }

    let expected_skipped = vec![
        ("他社 人".to_owned(), "no_match".to_owned()),
        ("伊藤 四郎".to_owned(), "already_linked".to_owned()),
        ("別の呼び名".to_owned(), "already_linked".to_owned()),
        ("退職 者".to_owned(), "no_match".to_owned()),
        ("高橋".to_owned(), "no_match".to_owned()),
        ("渡辺 五郎".to_owned(), "employee_already_linked".to_owned()),
        ("鈴木 一".to_owned(), "multiple_employees".to_owned()),
        ("  \u{3000} ".to_owned(), "no_match".to_owned()),
        ("田中 三郎".to_owned(), "multiple_recipients".to_owned()),
        ("田中三郎".to_owned(), "multiple_recipients".to_owned()),
    ];
    let mut expected_skipped = expected_skipped;
    expected_skipped.sort();

    // dry_run: 本文なし・{}・true のどれも既定は書かない
    for body in [None, Some(json!({})), Some(link_body(true))] {
        let got = post(body).await;
        assert_eq!(got.status, 200);
        let v = got.json();
        assert_eq!(v["dry_run"], json!(true));
        assert_eq!(v["linked"], json!(0));
        let mut cands = v["candidates"].as_array().unwrap().clone();
        cands.sort_by_key(|c| c["recipient_id"].as_str().unwrap().to_owned());
        let mut expect = vec![
            json!({
                "recipient_id": yamada, "recipient_name": "山田 太郎",
                "employee_id": e_yamada, "employee_name": "山田太郎", "employee_code": "1"
            }),
            json!({
                "recipient_id": hanako, "recipient_name": "山田\u{3000}花子",
                "employee_id": e_hanako, "employee_name": "山田 花子", "employee_code": "2"
            }),
            json!({
                "recipient_id": kobayashi, "recipient_name": "小林 六郎",
                "employee_id": e_kobayashi, "employee_name": "小林六郎", "employee_code": "9"
            }),
        ];
        expect.sort_by_key(|c| c["recipient_id"].as_str().unwrap().to_owned());
        assert_eq!(cands, expect);
        assert_eq!(skipped_of(&v), expected_skipped);
    }
    let listed = call(&app, "GET", RECIPIENTS, Some(t), None).await.json();
    assert_eq!(
        listed
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| !r["employee_id"].is_null())
            .count(),
        2,
        "dry_run は何も書かない"
    );

    // 確定
    let got = post(Some(link_body(false))).await;
    assert_eq!(got.status, 200);
    let v = got.json();
    assert_eq!(
        (v["dry_run"].clone(), v["linked"].clone()),
        (json!(false), json!(3))
    );
    assert_eq!(v["candidates"].as_array().unwrap().len(), 3);
    let by_name = |listed: &Value, name: &str| -> Value {
        listed
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name)
            .unwrap()["employee_id"]
            .clone()
    };
    let listed = call(&app, "GET", RECIPIENTS, Some(t), None).await.json();
    assert_eq!(by_name(&listed, "山田 太郎"), json!(e_yamada));
    assert_eq!(by_name(&listed, "山田\u{3000}花子"), json!(e_hanako));
    assert_eq!(by_name(&listed, "小林 六郎"), json!(e_kobayashi));
    assert_eq!(by_name(&listed, "高橋"), Value::Null);
    assert_eq!(by_name(&listed, "田中 三郎"), Value::Null);

    // 2 回目は結ぶものが無い (結んだ宛先は already_linked)
    let got = post(Some(link_body(false))).await;
    let v = got.json();
    assert_eq!(
        (v["linked"].clone(), v["candidates"].clone()),
        (json!(0), json!([]))
    );
    assert_eq!(
        v["skipped"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|s| s["reason"] == "already_linked")
            .count(),
        5
    );

    // admin でなければ 403
    let got = call_with(
        &app,
        "POST",
        link_uri(),
        &as_role(t, "user"),
        Some(link_body(false)),
    )
    .await;
    assert_eq!((got.status, error_of(&got)), (403, json!("forbidden")));
    let got = call(&app, "POST", link_uri(), Some(t), None).await;
    assert_eq!(got.status, 403);
    assert!(app.logs.lock().unwrap().is_empty());
}

/// 新しい口の DB の失敗は 500 (本文なし・固定のログ)
#[tokio::test]
async fn employee_routes_db_failure_is_500() {
    let t = tenant().await;
    let app = broken_app().await;
    let h = as_role(t, "admin");
    let r = Uuid::new_v4();
    let cases: Vec<(&str, String, Option<Value>, &str)> = vec![
        (
            "GET",
            "/api/notify/employees".into(),
            None,
            "list employees",
        ),
        (
            "POST",
            link_uri().into(),
            Some(link_body(false)),
            "link employees by name",
        ),
        (
            "PUT",
            format!("{RECIPIENTS}/{r}"),
            Some(json!({"employee_id": Uuid::new_v4()})),
            "update recipient",
        ),
    ];
    for (method, path, body, what) in cases {
        app.logs.lock().unwrap().clear();
        let got = call_with(&app, method, &path, &h, body).await;
        assert_eq!((got.status, got.body.len()), (500, 0), "{method} {path}");
        let logs = app.logs.lock().unwrap().clone();
        assert_eq!(logs.len(), 1, "{method} {path}");
        assert!(
            logs[0].starts_with(&format!("notify: {what} failed: db (")),
            "{}",
            logs[0]
        );
        assert!(!logs[0].contains(&t.to_string()));
    }
}
