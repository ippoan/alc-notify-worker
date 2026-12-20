//! アルコール検知メールの宛先を編集する狭い口 (Refs ippoan/alc-app#798)。alc-app のシステム管理者・運行管理者の画面が使う。
//!
//! | method | path | 成功 |
//! |---|---|---|
//! | GET | `/api/notify/alert-mail` | 200 `{group_exists, recipients: [{id, name, email, member, enabled}]}` (メールのある宛先だけ・名前の順) |
//! | POST | `/api/notify/alert-mail` | 201 作った 1 件 / 同じメールの宛先が在れば作らずにメンバーに入れて 200 (どちらも上の 1 件の形) |
//! | PUT | `/api/notify/alert-mail/{recipient_id}` | 204 (`{"member": bool}`。宛先が無い・メールが無いは 404) |
//!
//! 「メンバー」はグループ [`ALERT_GROUP`] (alc-measurements-worker の検知メールの宛先と同じ名前。`notify_groups` は
//! (tenant_id, name) が UNIQUE) に入っていること。グループが無ければ POST と PUT (member: true) が作る。
//! POST は宛先の作成・グループの作成・メンバーへの追加を 1 transaction で行う。
//! 宛先・グループ全体の口 (`/api/notify/recipients`・`/api/notify/groups`) と違い、扱うのはこのグループとメールの宛先だけなので、
//! auth-worker は運行管理者席の鍵にもこの口だけを開けられる。この Worker は role を見ない (crate の方針)。
//! 3 つの口とも `?dev=1` のときは開発用のグループ [`ALERT_GROUP_DEV`] を読み書きする (開発用の端末の検知の宛先。本番のグループとは独立)。
//! `?group=tenko-book` のときは点呼簿の毎朝のメールの宛先のグループ [`TENKO_BOOK_GROUP`] を読み書きする (ohishi-exp/nuxt-tenko-book#1。
//! `dev` より優先)。`?group=tenko-anomaly` のときは点呼の異常 (予定超過など) のメールの宛先のグループ [`TENKO_ANOMALY_GROUP`] を読み書きする
//! (ippoan/alc-app#984。`dev` より優先)。`?group=tenko-notice` のときは IT点呼・遠隔点呼の着信と判定、毎朝のまとめのメールの宛先のグループ
//! [`TENKO_NOTICE_GROUP`] (「IT点呼通知」) を読み書きする (yhonda-ohishi-alc/alc-app#676。`dev` より優先)。
//! `?group=tenko-normal` のときは点呼の完了 (`tenko_completed`) のメールの宛先のグループ [`TENKO_NORMAL_GROUP`] を、
//! `?group=equipment-failure` のときは機器故障 (`equipment_failure`) のメールの宛先のグループ [`EQUIPMENT_FAILURE_GROUP`] を読み書きする
//! (どちらも `dev` より優先)。`group` は決まった値だけで、それ以外 (空を含む) は 400 `invalid_group` (グループ名を自由に指定させない)。
//! メールの宛先の確認は要らない (送信は Cloudflare Email Sending)。ログは固定の語だけ (メール・名前・tenant_id を出さない)。

use alc_core_wasm::TenantId;
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_postgres::types::Type;
use tokio_postgres::{Error, Row};
use uuid::Uuid;

use crate::NotifyState;

pub const ALERT_MAIL_PATH: &str = "/api/notify/alert-mail";
pub const ALERT_MAIL_ONE_PATH: &str = "/api/notify/alert-mail/{recipient_id}";

/// 検知メールの宛先のグループの名前 (alc-measurements-worker の `alert::ALERT_GROUP` と同じ)
pub const ALERT_GROUP: &str = "アルコール検知";

/// 開発用の端末の検知メールの宛先のグループ (alc-measurements-worker の `alert::ALERT_GROUP_DEV` と同じ)。
/// 3 つの口とも `?dev=1` のときはこちらを読み書きする
pub const ALERT_GROUP_DEV: &str = "アルコール検知 (開発用)";

/// 点呼簿の毎朝のメールの宛先のグループ (rust-tenko-book-worker の送信側と同じ名前)。3 つの口とも `?group=tenko-book` のときはこちら
pub const TENKO_BOOK_GROUP: &str = "点呼簿";

/// 点呼の異常のメールの宛先のグループ (alc-tenko-worker の `mail::GROUP` と同じ名前。予定超過・日常点検の NG・安全判定の中断)。
/// 3 つの口とも `?group=tenko-anomaly` のときはこちら
pub const TENKO_ANOMALY_GROUP: &str = "点呼の異常";

/// IT点呼通知のメールの宛先のグループ (alc-tenko-worker の `mail::NOTICE_GROUP` と同じ名前。IT点呼・遠隔点呼の着信と判定、毎朝のまとめ)。
/// 3 つの口とも `?group=tenko-notice` のときはこちら (旧名「点呼通知」。query の値は変えない)
pub const TENKO_NOTICE_GROUP: &str = "IT点呼通知";

/// 通常点呼通知のメールの宛先のグループ (alc-tenko-worker の mail.rs の送信側と同じ名前。点呼の完了 `tenko_completed`)。
/// 3 つの口とも `?group=tenko-normal` のときはこちら
pub const TENKO_NORMAL_GROUP: &str = "通常点呼通知";

/// 機器故障のメールの宛先のグループ (alc-tenko-worker の mail.rs の送信側と同じ名前。機器故障の記録 `equipment_failure`)。
/// 3 つの口とも `?group=equipment-failure` のときはこちら
pub const EQUIPMENT_FAILURE_GROUP: &str = "機器故障";

/// 3 つの口の query。`group=tenko-book` なら点呼簿・`group=tenko-anomaly` なら点呼の異常・`group=tenko-notice` なら IT点呼通知・
/// `group=tenko-normal` なら通常点呼通知・`group=equipment-failure` なら機器故障のグループ (`dev` より優先)、`dev=1` なら開発用のグループ
#[derive(Debug, Default, Deserialize)]
pub struct GroupQuery {
    pub dev: Option<String>,
    pub group: Option<String>,
}

impl GroupQuery {
    /// 読み書きするグループの名前。知らない `group` は 400 の固定の語
    pub fn group(&self) -> Result<&'static str, &'static str> {
        match self.group.as_deref() {
            Some("tenko-book") => Ok(TENKO_BOOK_GROUP),
            Some("tenko-anomaly") => Ok(TENKO_ANOMALY_GROUP),
            Some("tenko-notice") => Ok(TENKO_NOTICE_GROUP),
            Some("tenko-normal") => Ok(TENKO_NORMAL_GROUP),
            Some("equipment-failure") => Ok(EQUIPMENT_FAILURE_GROUP),
            Some(_) => Err("invalid_group"),
            None if self.dev.as_deref() == Some("1") => Ok(ALERT_GROUP_DEV),
            None => Ok(ALERT_GROUP),
        }
    }
}

pub(crate) fn bad_request(word: &'static str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": word }))).into_response()
}

pub mod sql {
    /// メールの宛先 (provider `email`) と、グループ `$2` のメンバーか。`$3` が NULL なら全員、UUID ならその 1 人。
    /// LINE WORKS・LINE の宛先は出さない (email の欄に LINE WORKS の ID が入っていて、メールとして届かない)。
    /// ただし既にメンバーの宛先は provider を問わず出す (画面から外せるように)
    pub const LIST: &str = "SELECT * FROM (SELECT r.id, r.name, r.email, r.enabled, \
         EXISTS (SELECT 1 FROM notify_recipient_groups m JOIN notify_groups g ON g.id = m.group_id \
                 WHERE m.recipient_id = r.id AND g.tenant_id = $1 AND g.name = $2) AS member, r.provider \
         FROM notify_recipients r \
         WHERE r.tenant_id = $1 AND r.email IS NOT NULL AND btrim(r.email) <> '' \
           AND ($3::uuid IS NULL OR r.id = $3)) x \
         WHERE x.provider = 'email' OR x.member \
         ORDER BY x.name, x.id";

    pub const GROUP_EXISTS: &str =
        "SELECT EXISTS (SELECT 1 FROM notify_groups WHERE tenant_id = $1 AND name = $2)";

    /// 無ければ作り、在っても無くても id を返す
    pub const ENSURE_GROUP: &str = "WITH ins AS (\
         INSERT INTO notify_groups (tenant_id, name) VALUES ($1, $2) \
         ON CONFLICT (tenant_id, name) DO NOTHING RETURNING id) \
         SELECT id FROM ins UNION ALL SELECT id FROM notify_groups WHERE tenant_id = $1 AND name = $2 LIMIT 1";

    /// 同じメール (大文字小文字・前後の空白を無視) のメールの宛先 (provider `email`) で一番古いもの
    pub const FIND_BY_EMAIL: &str = "SELECT id FROM notify_recipients \
         WHERE tenant_id = $1 AND provider = 'email' AND lower(btrim(email)) = lower(btrim($2)) \
         ORDER BY created_at, id LIMIT 1";

    pub const INSERT_RECIPIENT: &str =
        "INSERT INTO notify_recipients (tenant_id, name, provider, email) \
         VALUES ($1, $2, 'email', $3) RETURNING id";

    /// メールのある宛先か (PUT の 404 の判定)
    pub const HAS_EMAIL: &str = "SELECT EXISTS (SELECT 1 FROM notify_recipients \
         WHERE tenant_id = $1 AND id = $2 AND email IS NOT NULL AND btrim(email) <> '')";

    pub const ADD_MEMBER: &str = "INSERT INTO notify_recipient_groups (group_id, recipient_id) \
         VALUES ($1, $2) ON CONFLICT DO NOTHING";

    pub const REMOVE_MEMBER: &str = "DELETE FROM notify_recipient_groups \
         WHERE recipient_id = $3 AND group_id IN (SELECT id FROM notify_groups WHERE tenant_id = $1 AND name = $2)";
}

/// 宛先 1 件 (応答の形)
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AlertRecipient {
    pub id: Uuid,
    pub name: String,
    pub email: String,
    pub member: bool,
    pub enabled: bool,
}

impl TxOutput for AlertRecipient {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listing {
    pub group_exists: bool,
    pub recipients: Vec<AlertRecipient>,
}

impl TxOutput for Listing {}

/// POST の結果 (作ったか, その 1 件)
#[derive(Debug)]
struct Saved(bool, AlertRecipient);

impl TxOutput for Saved {}

#[derive(Debug, Deserialize)]
pub struct CreateInput {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub email: String,
}

#[derive(Debug, Deserialize)]
pub struct MemberInput {
    pub member: bool,
}

/// PUT の結果
#[derive(Debug)]
enum Put {
    Done,
    NotFound,
}

impl TxOutput for Put {}

fn alert_recipient(r: &Row) -> AlertRecipient {
    AlertRecipient {
        id: r.get(0),
        name: r.get(1),
        email: r.get(2),
        enabled: r.get(3),
        member: r.get(4),
    }
}

/// メールの形の最低限の検査: 空白を含まず、`@` の前後が空でなく、後ろに `.` がある
pub fn valid_email(email: &str) -> bool {
    if email.chars().any(char::is_whitespace) {
        return false;
    }
    match email.split_once('@') {
        Some((local, domain)) => {
            !local.is_empty()
                && !domain.contains('@')
                && domain.contains('.')
                && !domain.starts_with('.')
                && !domain.ends_with('.')
        }
        None => false,
    }
}

/// 名前・メールの検査。失敗は 400 の固定の語
pub fn validate(input: &CreateInput) -> Result<(String, String), &'static str> {
    let name = input.name.trim();
    let email = input.email.trim();
    if name.is_empty() {
        return Err("name_required");
    }
    if email.is_empty() {
        return Err("email_required");
    }
    if !valid_email(email) {
        return Err("invalid_email");
    }
    Ok((name.to_owned(), email.to_owned()))
}

pub fn router() -> Router<NotifyState> {
    Router::new()
        .route(ALERT_MAIL_PATH, get(list).post(create))
        .route(ALERT_MAIL_ONE_PATH, put(set_member))
}

pub async fn load(
    pg: &mut PgClient,
    tenant_id: Uuid,
    group: &'static str,
) -> Result<Listing, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let group_exists: bool = tx
                .query_typed_one(
                    sql::GROUP_EXISTS,
                    &[(&tenant_id, Type::UUID), (&group, Type::TEXT)],
                )
                .await?
                .get(0);
            let none: Option<Uuid> = None;
            let rows = tx
                .query_typed(
                    sql::LIST,
                    &[
                        (&tenant_id, Type::UUID),
                        (&group, Type::TEXT),
                        (&none, Type::UUID),
                    ],
                )
                .await?;
            Ok(Listing {
                group_exists,
                recipients: rows.iter().map(alert_recipient).collect(),
            })
        })
    })
    .await
}

async fn save(
    pg: &mut PgClient,
    tenant_id: Uuid,
    group: &'static str,
    name: String,
    email: String,
) -> Result<Saved, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let found = tx
                .query_typed_opt(
                    sql::FIND_BY_EMAIL,
                    &[(&tenant_id, Type::UUID), (&email, Type::TEXT)],
                )
                .await?;
            let (created, id): (bool, Uuid) = match found {
                Some(row) => (false, row.get(0)),
                None => {
                    let row = tx
                        .query_typed_one(
                            sql::INSERT_RECIPIENT,
                            &[
                                (&tenant_id, Type::UUID),
                                (&name, Type::TEXT),
                                (&email, Type::TEXT),
                            ],
                        )
                        .await?;
                    (true, row.get(0))
                }
            };
            let group_id: Uuid = tx
                .query_typed_one(
                    sql::ENSURE_GROUP,
                    &[(&tenant_id, Type::UUID), (&group, Type::TEXT)],
                )
                .await?
                .get(0);
            tx.execute_typed(
                sql::ADD_MEMBER,
                &[(&group_id, Type::UUID), (&id, Type::UUID)],
            )
            .await?;
            let some = Some(id);
            let row = tx
                .query_typed_one(
                    sql::LIST,
                    &[
                        (&tenant_id, Type::UUID),
                        (&group, Type::TEXT),
                        (&some, Type::UUID),
                    ],
                )
                .await?;
            Ok(Saved(created, alert_recipient(&row)))
        })
    })
    .await
}

async fn member(
    pg: &mut PgClient,
    tenant_id: Uuid,
    group: &'static str,
    id: Uuid,
    member: bool,
) -> Result<Put, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let has_email: bool = tx
                .query_typed_one(
                    sql::HAS_EMAIL,
                    &[(&tenant_id, Type::UUID), (&id, Type::UUID)],
                )
                .await?
                .get(0);
            if !has_email {
                return Ok(Put::NotFound);
            }
            if member {
                let group_id: Uuid = tx
                    .query_typed_one(
                        sql::ENSURE_GROUP,
                        &[(&tenant_id, Type::UUID), (&group, Type::TEXT)],
                    )
                    .await?
                    .get(0);
                tx.execute_typed(
                    sql::ADD_MEMBER,
                    &[(&group_id, Type::UUID), (&id, Type::UUID)],
                )
                .await?;
            } else {
                tx.execute_typed(
                    sql::REMOVE_MEMBER,
                    &[
                        (&tenant_id, Type::UUID),
                        (&group, Type::TEXT),
                        (&id, Type::UUID),
                    ],
                )
                .await?;
            }
            Ok(Put::Done)
        })
    })
    .await
}

async fn list(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Query(q): Query<GroupQuery>,
) -> Result<Json<serde_json::Value>, Response> {
    let group = q.group().map_err(bad_request)?;
    let mut pg = state.pg.lock().await;
    let l = load(&mut pg, tenant.0, group)
        .await
        .map_err(|e| state.db_fail("alert mail list", &e).into_response())?;
    Ok(Json(
        json!({ "group_exists": l.group_exists, "recipients": l.recipients }),
    ))
}

async fn create(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Query(q): Query<GroupQuery>,
    Json(input): Json<CreateInput>,
) -> Result<(StatusCode, Json<AlertRecipient>), Response> {
    let group = q.group().map_err(bad_request)?;
    let (name, email) = validate(&input).map_err(bad_request)?;
    let mut pg = state.pg.lock().await;
    let Saved(created, r) = save(&mut pg, tenant.0, group, name, email)
        .await
        .map_err(|e| state.db_fail("alert mail create", &e).into_response())?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(r)))
}

async fn set_member(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Path(id): Path<Uuid>,
    Query(q): Query<GroupQuery>,
    Json(input): Json<MemberInput>,
) -> Result<StatusCode, Response> {
    let group = q.group().map_err(bad_request)?;
    let mut pg = state.pg.lock().await;
    Ok(
        match member(&mut pg, tenant.0, group, id, input.member).await {
            Ok(Put::Done) => StatusCode::NO_CONTENT,
            Ok(Put::NotFound) => StatusCode::NOT_FOUND,
            Err(e) => state.db_fail("alert mail member", &e),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_selects_the_group() {
        let q = |dev: Option<&str>, group: Option<&str>| GroupQuery {
            dev: dev.map(str::to_owned),
            group: group.map(str::to_owned),
        };
        assert_eq!(q(Some("1"), None).group(), Ok("アルコール検知 (開発用)"));
        for other in [None, Some("0"), Some("true"), Some("")] {
            assert_eq!(q(other, None).group(), Ok("アルコール検知"), "{other:?}");
        }
        // group=tenko-book は dev より優先
        for dev in [None, Some("1")] {
            assert_eq!(q(dev, Some("tenko-book")).group(), Ok("点呼簿"), "{dev:?}");
        }
        // group=tenko-anomaly も dev より優先
        for dev in [None, Some("1"), Some("0")] {
            let g = q(dev, Some("tenko-anomaly")).group();
            assert_eq!(g, Ok("点呼の異常"), "{dev:?}");
        }
        // group=tenko-notice も dev より優先。改名後は「IT点呼通知」
        for dev in [None, Some("1"), Some("0")] {
            let g = q(dev, Some("tenko-notice")).group();
            assert_eq!(g, Ok("IT点呼通知"), "{dev:?}");
        }
        // group=tenko-normal・equipment-failure も dev より優先
        for dev in [None, Some("1"), Some("0")] {
            let g = q(dev, Some("tenko-normal")).group();
            assert_eq!(g, Ok("通常点呼通知"), "{dev:?}");
            let g = q(dev, Some("equipment-failure")).group();
            assert_eq!(g, Ok("機器故障"), "{dev:?}");
        }
        // 決まった値だけ。グループ名そのもの・空・大文字違いは 400
        for bad in [
            "",
            "点呼簿",
            "アルコール検知",
            "Tenko-Book",
            "tenko-book ",
            "点呼の異常",
            "Tenko-Anomaly",
            "tenko-anomaly ",
            "点呼通知",
            "Tenko-Notice",
            "tenko-notice ",
            "IT点呼通知",
            "通常点呼通知",
            "Tenko-Normal",
            "tenko-normal ",
            "機器故障",
            "Equipment-Failure",
            "equipment_failure",
            "equipment-failure ",
        ] {
            assert_eq!(q(None, Some(bad)).group(), Err("invalid_group"), "{bad:?}");
        }
    }

    #[test]
    fn email_shape() {
        for ok in ["a@b.jp", "x.y+z@ohishi.example.com"] {
            assert!(valid_email(ok), "{ok}");
        }
        for ng in [
            "", "a", "@b.jp", "a@", "a@b", "a@@b.jp", "a@b@c.jp", "a b@c.jp", "a@.jp", "a@b.",
            "a@b.jp\n",
        ] {
            assert!(!valid_email(ng), "{ng:?}");
        }
    }

    #[test]
    fn validate_words() {
        let v = |n: &str, e: &str| {
            validate(&CreateInput {
                name: n.into(),
                email: e.into(),
            })
        };
        assert_eq!(v(" ", "a@b.jp"), Err("name_required"));
        assert_eq!(v("x", "  "), Err("email_required"));
        assert_eq!(v("x", "nope"), Err("invalid_email"));
        assert_eq!(
            v(" 本多 ", " a@b.jp "),
            Ok(("本多".into(), "a@b.jp".into()))
        );
    }
}
