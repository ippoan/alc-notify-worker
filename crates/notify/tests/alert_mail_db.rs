//! アルコール検知メールの宛先の口 (`/api/notify/alert-mail`) を実 DB (`alc_api_rt`) で通す。

mod support;

use serde_json::{json, Value};
use support::*;
use uuid::Uuid;

const PATH: &str = "/api/notify/alert-mail";
const GROUP: &str = "アルコール検知";

async fn listing(app: &App, t: Uuid) -> Value {
    let got = call(app, "GET", PATH, Some(t), None).await;
    assert_eq!(got.status, 200);
    got.json()
}

async fn post(app: &App, t: Uuid, name: &str, email: &str) -> Got {
    call(
        app,
        "POST",
        PATH,
        Some(t),
        Some(json!({"name": name, "email": email})),
    )
    .await
}

async fn put_member(app: &App, t: Uuid, id: &str, member: bool) -> u16 {
    call(
        app,
        "PUT",
        &format!("{PATH}/{id}"),
        Some(t),
        Some(json!({"member": member})),
    )
    .await
    .status
}

/// グループ「アルコール検知」の行数 (別の口で数える)
async fn groups_named(app: &App, t: Uuid) -> usize {
    groups_named_as(app, t, GROUP).await
}

/// 名前 `name` のグループの行数 (別の口で数える)
async fn groups_named_as(app: &App, t: Uuid, name: &str) -> usize {
    let got = call(app, "GET", "/api/notify/groups", Some(t), None).await;
    got.json()
        .as_array()
        .unwrap()
        .iter()
        .filter(|g| g["name"] == name)
        .count()
}

#[tokio::test]
async fn create_lists_and_toggles_membership() {
    let app = app().await;
    let t = tenant().await;
    let other = tenant().await;

    // 初めはグループも宛先も無い
    assert_eq!(
        listing(&app, t).await,
        json!({"group_exists": false, "recipients": []})
    );

    // メールの無い宛先 (LINE WORKS) は一覧に出ない
    let lw = call(
        &app,
        "POST",
        "/api/notify/recipients",
        Some(t),
        Some(json!({"name": "LW", "provider": "lineworks", "lineworks_user_id": "lw-1"})),
    )
    .await;
    assert_eq!(lw.status, 201);

    // 作るとグループもでき、メンバーに入る (前後の空白は落とす)
    let created = post(&app, t, " 本多 ", " honda@example.com ").await;
    assert_eq!(created.status, 201);
    let h = created.json();
    assert_eq!(
        (
            h["name"].clone(),
            h["email"].clone(),
            h["member"].clone(),
            h["enabled"].clone()
        ),
        (
            json!("本多"),
            json!("honda@example.com"),
            json!(true),
            json!(true)
        )
    );
    let hid = h["id"].as_str().unwrap().to_owned();
    assert_eq!(groups_named(&app, t).await, 1);

    // 同じメール (大文字小文字違い) は作らずにメンバーに入れて 200
    assert_eq!(put_member(&app, t, &hid, false).await, 204);
    let again = post(&app, t, "別名", "HONDA@example.com").await;
    assert_eq!(again.status, 200);
    assert_eq!(again.json()["id"], json!(hid));
    assert_eq!(again.json()["member"], json!(true));

    // 2 人目。一覧は名前の順・グループは 1 つのまま
    let a = post(&app, t, "あ", "a@example.com").await.json();
    let l = listing(&app, t).await;
    assert_eq!(l["group_exists"], json!(true));
    let names: Vec<&str> = l["recipients"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["あ", "本多"]);
    assert_eq!(groups_named(&app, t).await, 1);

    // 外す → member false。もう一度外しても 204
    let aid = a["id"].as_str().unwrap();
    assert_eq!(put_member(&app, t, aid, false).await, 204);
    assert_eq!(put_member(&app, t, aid, false).await, 204);
    let l = listing(&app, t).await;
    assert_eq!(l["recipients"][0]["member"], json!(false));
    // 入れ直す (2 回目も 204)
    assert_eq!(put_member(&app, t, aid, true).await, 204);
    assert_eq!(put_member(&app, t, aid, true).await, 204);
    assert_eq!(
        listing(&app, t).await["recipients"][0]["member"],
        json!(true)
    );

    // メールの無い宛先・無い宛先・別 tenant の宛先は 404
    let lwid = lw.json()["id"].as_str().unwrap().to_owned();
    assert_eq!(put_member(&app, t, &lwid, true).await, 404);
    assert_eq!(
        put_member(&app, t, &Uuid::new_v4().to_string(), true).await,
        404
    );
    assert_eq!(put_member(&app, other, aid, true).await, 404);
    // 別 tenant からは見えない
    assert_eq!(
        listing(&app, other).await,
        json!({"group_exists": false, "recipients": []})
    );
}

#[tokio::test]
async fn lineworks_recipients_are_hidden_unless_member() {
    let app = app().await;
    let t = tenant().await;

    // LINE WORKS の宛先は email の欄に LINE WORKS の ID が入っていても一覧に出ない
    let lw = call(
        &app,
        "POST",
        "/api/notify/recipients",
        Some(t),
        Some(json!({"name": "LW", "provider": "lineworks", "lineworks_user_id": "lw-2", "email": "lw@corp.example"})),
    )
    .await;
    assert_eq!(lw.status, 201);
    let lw_id = lw.json()["id"].as_str().unwrap().to_owned();
    assert_eq!(listing(&app, t).await["recipients"], json!([]));

    // 同じメールで追加しても LINE WORKS の宛先は使わず、メールの宛先を新しく作る
    let created = post(&app, t, "メール", "lw@corp.example").await;
    assert_eq!(created.status, 201);
    assert_ne!(created.json()["id"], json!(lw_id));

    // メンバーになっている LINE WORKS の宛先は出す (外せるように)
    assert_eq!(put_member(&app, t, &lw_id, true).await, 204);
    let listed = listing(&app, t).await;
    let ids: Vec<&str> = listed["recipients"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&lw_id.as_str()));
    assert_eq!(put_member(&app, t, &lw_id, false).await, 204);
    assert_eq!(
        listing(&app, t).await["recipients"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn put_member_true_creates_group() {
    let app = app().await;
    let t = tenant().await;
    // グループの無いところへ、既存のメールの宛先を入れる
    let r = call(
        &app,
        "POST",
        "/api/notify/recipients",
        Some(t),
        Some(json!({"name": "M", "provider": "email", "email": "m@example.com"})),
    )
    .await
    .json();
    assert_eq!(
        listing(&app, t).await["recipients"][0]["member"],
        json!(false)
    );
    assert_eq!(
        put_member(&app, t, r["id"].as_str().unwrap(), true).await,
        204
    );
    let l = listing(&app, t).await;
    assert_eq!(l["group_exists"], json!(true));
    assert_eq!(l["recipients"][0]["member"], json!(true));
    // グループが無いときに外しても 204
    let t2 = tenant().await;
    let r2 = call(
        &app,
        "POST",
        "/api/notify/recipients",
        Some(t2),
        Some(json!({"name": "N", "provider": "email", "email": "n@example.com"})),
    )
    .await
    .json();
    assert_eq!(
        put_member(&app, t2, r2["id"].as_str().unwrap(), false).await,
        204
    );
    assert_eq!(listing(&app, t2).await["group_exists"], json!(false));
}

#[tokio::test]
async fn create_validation_is_400() {
    let app = app().await;
    let t = tenant().await;
    for (name, email, word) in [
        ("", "a@example.com", "name_required"),
        ("x", " ", "email_required"),
        ("x", "not-an-email", "invalid_email"),
    ] {
        let got = post(&app, t, name, email).await;
        assert_eq!(got.status, 400, "{name:?} {email:?}");
        assert_eq!(got.json(), json!({"error": word}));
    }
    // 欄が無くても 400 (空とみなす)
    let got = call(&app, "POST", PATH, Some(t), Some(json!({}))).await;
    assert_eq!(
        (got.status, got.json()),
        (400, json!({"error": "name_required"}))
    );
    assert_eq!(listing(&app, t).await["recipients"], json!([]));
}

#[tokio::test]
async fn db_failure_is_500_with_fixed_logs() {
    let t = tenant().await;
    let app = broken_app().await;
    let id = Uuid::new_v4();
    let cases: Vec<(&str, String, Option<Value>, &str)> = vec![
        ("GET", PATH.into(), None, "alert mail list"),
        (
            "POST",
            PATH.into(),
            Some(json!({"name": "x", "email": "secret@example.com"})),
            "alert mail create",
        ),
        (
            "PUT",
            format!("{PATH}/{id}"),
            Some(json!({"member": true})),
            "alert mail member",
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
        assert!(!logs[0].contains("secret") && !logs[0].contains(&t.to_string()));
    }
}

#[tokio::test]
async fn dev_query_edits_a_separate_dev_group() {
    let app = app().await;
    let t = tenant().await;
    let dev_path = format!("{PATH}?dev=1");

    // ?dev=1 で足すと開発用のグループにだけ入る
    let created = call(
        &app,
        "POST",
        &dev_path,
        Some(t),
        Some(json!({"name": "開発", "email": "dev@example.com"})),
    )
    .await;
    assert_eq!(created.status, 201);
    assert_eq!(created.json()["member"], json!(true));
    let id = created.json()["id"].as_str().unwrap().to_owned();

    let dev_list = call(&app, "GET", &dev_path, Some(t), None).await.json();
    assert_eq!(dev_list["group_exists"], json!(true));
    assert_eq!(dev_list["recipients"][0]["member"], json!(true));

    // 本番のグループは作られず、同じ宛先も本番ではメンバーでない
    let prod = listing(&app, t).await;
    assert_eq!(prod["group_exists"], json!(false));
    assert_eq!(prod["recipients"][0]["id"], json!(id));
    assert_eq!(prod["recipients"][0]["member"], json!(false));
    assert_eq!(groups_named(&app, t).await, 0);

    // 本番に入れても開発用のメンバーはそのまま。開発用から外しても本番は残る
    assert_eq!(put_member(&app, t, &id, true).await, 204);
    let dev_put = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?dev=1"),
        Some(t),
        Some(json!({"member": false})),
    )
    .await;
    assert_eq!(dev_put.status, 204);
    assert_eq!(
        listing(&app, t).await["recipients"][0]["member"],
        json!(true)
    );
    let dev_list = call(&app, "GET", &dev_path, Some(t), None).await.json();
    assert_eq!(dev_list["recipients"][0]["member"], json!(false));
}

#[tokio::test]
async fn tenko_book_query_edits_the_tenko_book_group() {
    let app = app().await;
    let t = tenant().await;
    let tb_path = format!("{PATH}?group=tenko-book");

    // ?group=tenko-book で足すとグループ「点呼簿」にだけ入る
    let created = call(
        &app,
        "POST",
        &tb_path,
        Some(t),
        Some(json!({"name": "点呼", "email": "tenko@example.com"})),
    )
    .await;
    assert_eq!(created.status, 201);
    assert_eq!(created.json()["member"], json!(true));
    let id = created.json()["id"].as_str().unwrap().to_owned();
    assert_eq!(groups_named_as(&app, t, "点呼簿").await, 1);
    assert_eq!(groups_named(&app, t).await, 0);

    let tb_list = call(&app, "GET", &tb_path, Some(t), None).await.json();
    assert_eq!(tb_list["group_exists"], json!(true));
    assert_eq!(tb_list["recipients"][0]["member"], json!(true));

    // 何も付けなければ今どおり「アルコール検知」(作られておらず、メンバーでない)
    let prod = listing(&app, t).await;
    assert_eq!(prod["group_exists"], json!(false));
    assert_eq!(prod["recipients"][0]["id"], json!(id));
    assert_eq!(prod["recipients"][0]["member"], json!(false));

    // group は dev より優先 (dev=1 を足しても「点呼簿」)
    let both = call(
        &app,
        "GET",
        &format!("{PATH}?group=tenko-book&dev=1"),
        Some(t),
        None,
    )
    .await
    .json();
    assert_eq!(both, tb_list);

    // 「アルコール検知」に入れても点呼簿はそのまま。点呼簿から外しても「アルコール検知」は残る
    assert_eq!(put_member(&app, t, &id, true).await, 204);
    let tb_put = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?group=tenko-book"),
        Some(t),
        Some(json!({"member": false})),
    )
    .await;
    assert_eq!(tb_put.status, 204);
    assert_eq!(
        listing(&app, t).await["recipients"][0]["member"],
        json!(true)
    );
    let tb_list = call(&app, "GET", &tb_path, Some(t), None).await.json();
    assert_eq!(tb_list["recipients"][0]["member"], json!(false));
    // 入れ直す
    let tb_put = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?group=tenko-book"),
        Some(t),
        Some(json!({"member": true})),
    )
    .await;
    assert_eq!(tb_put.status, 204);
    let tb_list = call(&app, "GET", &tb_path, Some(t), None).await.json();
    assert_eq!(tb_list["recipients"][0]["member"], json!(true));
    assert_eq!(groups_named_as(&app, t, "点呼簿").await, 1);
}

#[tokio::test]
async fn tenko_anomaly_query_edits_the_tenko_anomaly_group() {
    let app = app().await;
    let t = tenant().await;
    let ta_path = format!("{PATH}?group=tenko-anomaly");

    // ?group=tenko-anomaly で足すとグループ「点呼の異常」にだけ入る
    let created = call(
        &app,
        "POST",
        &ta_path,
        Some(t),
        Some(json!({"name": "異常", "email": "anomaly@example.com"})),
    )
    .await;
    assert_eq!(created.status, 201);
    assert_eq!(created.json()["member"], json!(true));
    let id = created.json()["id"].as_str().unwrap().to_owned();
    assert_eq!(groups_named_as(&app, t, "点呼の異常").await, 1);
    assert_eq!(groups_named(&app, t).await, 0);
    assert_eq!(groups_named_as(&app, t, "点呼簿").await, 0);

    let ta_list = call(&app, "GET", &ta_path, Some(t), None).await.json();
    assert_eq!(ta_list["group_exists"], json!(true));
    assert_eq!(ta_list["recipients"][0]["member"], json!(true));

    // 何も付けなければ今どおり「アルコール検知」(作られておらず、メンバーでない)
    let prod = listing(&app, t).await;
    assert_eq!(prod["group_exists"], json!(false));
    assert_eq!(prod["recipients"][0]["id"], json!(id));
    assert_eq!(prod["recipients"][0]["member"], json!(false));

    // group は dev より優先 (dev=1 を足しても「点呼の異常」)
    let both = call(
        &app,
        "GET",
        &format!("{PATH}?group=tenko-anomaly&dev=1"),
        Some(t),
        None,
    )
    .await
    .json();
    assert_eq!(both, ta_list);

    // 「アルコール検知」に入れても点呼の異常はそのまま。点呼の異常から外しても「アルコール検知」は残る
    assert_eq!(put_member(&app, t, &id, true).await, 204);
    let ta_put = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?group=tenko-anomaly"),
        Some(t),
        Some(json!({"member": false})),
    )
    .await;
    assert_eq!(ta_put.status, 204);
    assert_eq!(
        listing(&app, t).await["recipients"][0]["member"],
        json!(true)
    );
    let ta_list = call(&app, "GET", &ta_path, Some(t), None).await.json();
    assert_eq!(ta_list["recipients"][0]["member"], json!(false));
    // 入れ直す
    let ta_put = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?group=tenko-anomaly"),
        Some(t),
        Some(json!({"member": true})),
    )
    .await;
    assert_eq!(ta_put.status, 204);
    let ta_list = call(&app, "GET", &ta_path, Some(t), None).await.json();
    assert_eq!(ta_list["recipients"][0]["member"], json!(true));
    assert_eq!(groups_named_as(&app, t, "点呼の異常").await, 1);
}

#[tokio::test]
async fn tenko_notice_query_edits_the_tenko_notice_group() {
    let app = app().await;
    let t = tenant().await;
    let tn_path = format!("{PATH}?group=tenko-notice");

    // グループ未作成なら group_exists は false
    let empty = call(&app, "GET", &tn_path, Some(t), None).await.json();
    assert_eq!(empty["group_exists"], json!(false));

    // ?group=tenko-notice で足すとグループ「IT点呼通知」(旧「点呼通知」) にだけ入る
    let created = call(
        &app,
        "POST",
        &tn_path,
        Some(t),
        Some(json!({"name": "通知", "email": "notice@example.com"})),
    )
    .await;
    assert_eq!(created.status, 201);
    assert_eq!(created.json()["member"], json!(true));
    let id = created.json()["id"].as_str().unwrap().to_owned();
    assert_eq!(groups_named_as(&app, t, "IT点呼通知").await, 1);
    assert_eq!(groups_named(&app, t).await, 0);
    assert_eq!(groups_named_as(&app, t, "点呼簿").await, 0);
    assert_eq!(groups_named_as(&app, t, "点呼の異常").await, 0);
    // 旧名のグループは作らない
    assert_eq!(groups_named_as(&app, t, "点呼通知").await, 0);

    let tn_list = call(&app, "GET", &tn_path, Some(t), None).await.json();
    assert_eq!(tn_list["group_exists"], json!(true));
    assert_eq!(tn_list["recipients"][0]["member"], json!(true));

    // 何も付けなければ今どおり「アルコール検知」(作られておらず、メンバーでない)
    let prod = listing(&app, t).await;
    assert_eq!(prod["group_exists"], json!(false));
    assert_eq!(prod["recipients"][0]["id"], json!(id));
    assert_eq!(prod["recipients"][0]["member"], json!(false));

    // group は dev より優先 (dev=1 を足しても「IT点呼通知」)
    let both = call(
        &app,
        "GET",
        &format!("{PATH}?group=tenko-notice&dev=1"),
        Some(t),
        None,
    )
    .await
    .json();
    assert_eq!(both, tn_list);

    // 「アルコール検知」に入れても点呼通知はそのまま。点呼通知から外しても「アルコール検知」は残る
    assert_eq!(put_member(&app, t, &id, true).await, 204);
    let tn_put = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?group=tenko-notice"),
        Some(t),
        Some(json!({"member": false})),
    )
    .await;
    assert_eq!(tn_put.status, 204);
    assert_eq!(
        listing(&app, t).await["recipients"][0]["member"],
        json!(true)
    );
    let tn_list = call(&app, "GET", &tn_path, Some(t), None).await.json();
    assert_eq!(tn_list["recipients"][0]["member"], json!(false));
    // 入れ直す
    let tn_put = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?group=tenko-notice"),
        Some(t),
        Some(json!({"member": true})),
    )
    .await;
    assert_eq!(tn_put.status, 204);
    let tn_list = call(&app, "GET", &tn_path, Some(t), None).await.json();
    assert_eq!(tn_list["recipients"][0]["member"], json!(true));
    assert_eq!(groups_named_as(&app, t, "IT点呼通知").await, 1);
}

#[tokio::test]
async fn tenko_normal_and_equipment_failure_queries_edit_their_groups() {
    let app = app().await;
    let t = tenant().await;
    let r = post(&app, t, "共通", "shared@example.com").await;
    assert_eq!(r.status, 201);
    let id = r.json()["id"].as_str().unwrap().to_owned();

    // 2 つのグループは別々。片方に入れても他方・ほかのグループは変わらない
    let groups = [
        ("tenko-normal", "通常点呼通知"),
        ("equipment-failure", "機器故障"),
    ];
    for (i, (value, name)) in groups.iter().enumerate() {
        let path = format!("{PATH}?group={value}");
        let empty = call(&app, "GET", &path, Some(t), None).await.json();
        assert_eq!(empty["group_exists"], json!(false), "{value}");
        assert_eq!(empty["recipients"][0]["member"], json!(false), "{value}");

        // PUT (member: true) がグループを作って入れる
        let put = call(
            &app,
            "PUT",
            &format!("{PATH}/{id}?group={value}"),
            Some(t),
            Some(json!({"member": true})),
        )
        .await;
        assert_eq!(put.status, 204, "{value}");
        assert_eq!(groups_named_as(&app, t, name).await, 1, "{value}");
        let listed = call(&app, "GET", &path, Some(t), None).await.json();
        assert_eq!(listed["group_exists"], json!(true), "{value}");
        assert_eq!(listed["recipients"][0]["member"], json!(true), "{value}");

        // group は dev より優先
        let both = call(&app, "GET", &format!("{path}&dev=1"), Some(t), None)
            .await
            .json();
        assert_eq!(both, listed, "{value}");

        // POST で同じメールを足すと作らずに入れて 200 (宛先は 1 人のまま)
        let again = call(
            &app,
            "POST",
            &path,
            Some(t),
            Some(json!({"name": "共通", "email": "shared@example.com"})),
        )
        .await;
        assert_eq!(again.status, 200, "{value}");
        assert_eq!(again.json()["id"], json!(id), "{value}");

        // まだ触っていない方のグループは無い
        for (_, other) in &groups[i + 1..] {
            assert_eq!(groups_named_as(&app, t, other).await, 0, "{value}");
        }
    }
    // 他のグループは作られない (「アルコール検知」は最初の既定の POST が作った 1 つだけ)
    assert_eq!(groups_named(&app, t).await, 1);
    for other in ["点呼簿", "点呼の異常", "IT点呼通知", "点呼通知"] {
        assert_eq!(groups_named_as(&app, t, other).await, 0, "{other}");
    }

    // 片方から外しても他方は残る
    let out = call(
        &app,
        "PUT",
        &format!("{PATH}/{id}?group=tenko-normal"),
        Some(t),
        Some(json!({"member": false})),
    )
    .await;
    assert_eq!(out.status, 204);
    let normal = call(
        &app,
        "GET",
        &format!("{PATH}?group=tenko-normal"),
        Some(t),
        None,
    )
    .await
    .json();
    assert_eq!(normal["recipients"][0]["member"], json!(false));
    let failure = call(
        &app,
        "GET",
        &format!("{PATH}?group=equipment-failure"),
        Some(t),
        None,
    )
    .await
    .json();
    assert_eq!(failure["recipients"][0]["member"], json!(true));
}

#[tokio::test]
async fn unknown_group_is_400_and_writes_nothing() {
    let app = app().await;
    let t = tenant().await;
    let r = post(&app, t, "既存", "known@example.com").await;
    assert_eq!(r.status, 201);
    let id = r.json()["id"].as_str().unwrap().to_owned();

    // グループ名そのもの・空・知らない値はどの口も 400 (グループ名を自由に指定させない)
    for bad in [
        "",
        "%E7%82%B9%E5%91%BC%E7%B0%BF",
        "other",
        "Tenko-Book",
        "equipment_failure",
        "Tenko-Normal",
    ] {
        let cases: Vec<(&str, String, Option<Value>)> = vec![
            ("GET", format!("{PATH}?group={bad}"), None),
            (
                "POST",
                format!("{PATH}?group={bad}"),
                Some(json!({"name": "x", "email": "x@example.com"})),
            ),
            (
                "PUT",
                format!("{PATH}/{id}?group={bad}"),
                Some(json!({"member": true})),
            ),
        ];
        for (method, path, body) in cases {
            let got = call(&app, method, &path, Some(t), body).await;
            assert_eq!(
                (got.status, got.json()),
                (400, json!({"error": "invalid_group"})),
                "{method} {path}"
            );
        }
    }
    // 何も作られていない (宛先は 1 人のまま・「アルコール検知」以外のグループは無い)
    let l = listing(&app, t).await;
    assert_eq!(l["recipients"].as_array().unwrap().len(), 1);
    let groups = call(&app, "GET", "/api/notify/groups", Some(t), None)
        .await
        .json();
    assert_eq!(groups.as_array().unwrap().len(), 1);
    assert_eq!(groups[0]["name"], json!(GROUP));
}
