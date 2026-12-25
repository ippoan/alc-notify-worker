//! 名前の無い着信の LINE WORKS の知らせの宛先を編集する狭い口 (Refs ippoan/alc-app#1130)。alc-app のシステム管理者・運行管理者の
//! 画面のタブ「LINE WORKS 通知」が使う。
//!
//! | method | path | 成功 |
//! |---|---|---|
//! | GET | `/api/notify/lineworks-notice` | 200 `{bot, recipients: [{lineworks_user_id, name, member, enabled}]}` (メンバーが先、次に名前の順) |
//! | GET | `/api/notify/lineworks-notice/candidates` | 200 `{users: [{user_id, user_name}]}` (LINE WORKS のメンバー。失敗は [`crate::lineworks::relay_error`]) |
//! | PUT | `/api/notify/lineworks-notice` | 204 (`{lineworks_user_id, name, member}`) |
//!
//! 3 つの口とも `?group=` で扱うグループを選ぶ ([`NoticeQuery`]。この口専用の許可リストで、alert-mail のものとは別):
//! 無し・`phone-unnamed` = [`PHONE_UNNAMED_GROUP`]、`bug-report` = [`BUG_REPORT_GROUP`] (不具合の報告を届ける LINE WORKS の
//! グループの宛先。Refs ippoan/alc-app#1182)、`tenko-sheet` = [`TENKO_SHEET_GROUP`] (運行管理者席でも使える)。ほか (空を含む) は 400 `invalid_group` で、DB に何も作らない。
//! **`bug-report` は管理者 (`X-User-Role: admin`) だけ** (ほかは 403 `forbidden`。運行管理者席の鍵は `X-User-Role` を持たないので 403)。
//!
//! 「メンバー」はそのグループに入っていること。扱う宛先は、送る側 (alc-tenko-worker) の条件と同じ
//! `lineworks_user_id IS NOT NULL` (provider は見ない)。
//!
//! - GET は、使える bot (`bot` = true) が在りグループが無ければグループだけを作る (宛先は入れない)。bot が無ければ作らない
//! - PUT の `member: true` は、宛先が無ければ作ってグループに入れる (1 transaction)。在る宛先の名前・`enabled` は変えない。
//!   `member: false` はグループから外すだけ (宛先は消さない。居ない人でも 204)
//!
//! auth-worker は運行管理者席の鍵にもこの口を開ける。**メール・電話番号を応答に載せない。** role を見るのは `bug-report` だけ
//! (rust に無い口で、誰の不具合の報告を誰が読むかを決めるため)。ログは固定の語だけ (名前・ID を出さない)。

use alc_core_wasm::api_error::ApiError;
use alc_core_wasm::AuthUser;
use alc_core_wasm::TenantId;
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use crate::alert_mail::{bad_request, sql as group_sql};
use crate::recipients::{forbidden, is_admin};
use crate::{lineworks, NotifyState};

pub const LINEWORKS_NOTICE_PATH: &str = "/api/notify/lineworks-notice";
pub const CANDIDATES_PATH: &str = "/api/notify/lineworks-notice/candidates";

/// 名前の無い着信の知らせの宛先のグループ (alc-tenko-worker の `phone_calls::NOTICE_GROUP` と同じ名前)
pub const PHONE_UNNAMED_GROUP: &str = "着信の名前なし";

/// 不具合の報告を届ける LINE WORKS のグループの宛先 ([`crate::bug_report`] が読む)。`?group=bug-report`
pub const BUG_REPORT_GROUP: &str = "不具合報告";

/// 点呼簿の振り分けの 13 時の知らせの宛先 (alc-tenko-worker の `sheet_runs::NOTICE_GROUP` と同じ名前)。`?group=tenko-sheet`
pub const TENKO_SHEET_GROUP: &str = "点呼簿の振り分け";

/// 3 つの口の query
#[derive(Debug, Default, Deserialize)]
pub struct NoticeQuery {
    pub group: Option<String>,
}

impl NoticeQuery {
    /// 扱うグループの名前。知らない `group` は 400 `invalid_group`、`bug-report` を admin 以外が引けば 403 `forbidden`
    fn group(
        &self,
        auth_user: &Option<Extension<AuthUser>>,
    ) -> Result<&'static str, Box<Response>> {
        match self.group.as_deref() {
            None | Some("phone-unnamed") => Ok(PHONE_UNNAMED_GROUP),
            Some("tenko-sheet") => Ok(TENKO_SHEET_GROUP),
            Some("bug-report") if is_admin(auth_user) => Ok(BUG_REPORT_GROUP),
            Some("bug-report") => Err(Box::new(forbidden())),
            Some(_) => Err(Box::new(bad_request("invalid_group"))),
        }
    }
}

pub mod sql {
    /// 使える bot が在るか (正本は alc-lineworks-worker の `BOT_CONFIG_FOR_TENANT` の条件)
    pub const BOT_EXISTS: &str = "SELECT EXISTS (SELECT 1 FROM alc_api.bot_configs \
         WHERE tenant_id = $1 AND provider = 'lineworks' AND enabled)";

    /// グループが無ければ作る。id を引き直さないので、同時に開いても失敗しない
    pub const CREATE_GROUP: &str = "INSERT INTO notify_groups (tenant_id, name) VALUES ($1, $2) \
         ON CONFLICT (tenant_id, name) DO NOTHING";

    pub const LIST: &str = "SELECT * FROM (SELECT r.lineworks_user_id, r.name, \
         EXISTS (SELECT 1 FROM notify_recipient_groups m JOIN notify_groups g ON g.id = m.group_id \
                 WHERE m.recipient_id = r.id AND g.tenant_id = $1 AND g.name = $2) AS member, r.enabled \
         FROM notify_recipients r WHERE r.tenant_id = $1 AND r.lineworks_user_id IS NOT NULL) x \
         ORDER BY x.member DESC, x.name, x.lineworks_user_id";

    pub const INSERT_RECIPIENT: &str =
        "INSERT INTO notify_recipients (tenant_id, name, provider, lineworks_user_id) \
         VALUES ($1, $2, 'lineworks', $3) \
         ON CONFLICT (tenant_id, lineworks_user_id) WHERE lineworks_user_id IS NOT NULL DO NOTHING";

    pub const FIND_RECIPIENT: &str =
        "SELECT id FROM notify_recipients WHERE tenant_id = $1 AND lineworks_user_id = $2";
}

/// 宛先 1 件 (応答の形)
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NoticeRecipient {
    pub lineworks_user_id: String,
    pub name: String,
    pub member: bool,
    pub enabled: bool,
}

/// 一覧 (応答の形)
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Listing {
    pub bot: bool,
    pub recipients: Vec<NoticeRecipient>,
}

impl TxOutput for Listing {}

#[derive(Debug, Deserialize)]
pub struct PutInput {
    #[serde(default)]
    pub lineworks_user_id: String,
    #[serde(default)]
    pub name: String,
    pub member: bool,
}

/// 名前が無い (空白だけも) なら LINE WORKS の user_id を名前にする
fn name_or_id(name: Option<&str>, user_id: &str) -> String {
    name.map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or(user_id)
        .to_owned()
}

pub fn router() -> Router<NotifyState> {
    Router::new()
        .route(LINEWORKS_NOTICE_PATH, get(list).put(set_member))
        .route(CANDIDATES_PATH, get(candidates))
}

async fn load(pg: &mut PgClient, tenant_id: Uuid, group: &'static str) -> Result<Listing, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let bot: bool = tx
                .query_typed_one(sql::BOT_EXISTS, &[(&tenant_id, Type::UUID)])
                .await?
                .get(0);
            if bot {
                tx.execute_typed(
                    sql::CREATE_GROUP,
                    &[(&tenant_id, Type::UUID), (&group, Type::TEXT)],
                )
                .await?;
            }
            let rows = tx
                .query_typed(sql::LIST, &[(&tenant_id, Type::UUID), (&group, Type::TEXT)])
                .await?;
            Ok(Listing {
                bot,
                recipients: rows
                    .iter()
                    .map(|r| NoticeRecipient {
                        lineworks_user_id: r.get(0),
                        name: r.get(1),
                        member: r.get(2),
                        enabled: r.get(3),
                    })
                    .collect(),
            })
        })
    })
    .await
}

async fn add(
    pg: &mut PgClient,
    tenant_id: Uuid,
    group: &'static str,
    user_id: String,
    name: String,
) -> Result<(), Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            tx.execute_typed(
                sql::INSERT_RECIPIENT,
                &[
                    (&tenant_id, Type::UUID),
                    (&name, Type::TEXT),
                    (&user_id, Type::TEXT),
                ],
            )
            .await?;
            let id: Uuid = tx
                .query_typed_one(
                    sql::FIND_RECIPIENT,
                    &[(&tenant_id, Type::UUID), (&user_id, Type::TEXT)],
                )
                .await?
                .get(0);
            let group_id: Uuid = tx
                .query_typed_one(
                    group_sql::ENSURE_GROUP,
                    &[(&tenant_id, Type::UUID), (&group, Type::TEXT)],
                )
                .await?
                .get(0);
            tx.execute_typed(
                group_sql::ADD_MEMBER,
                &[(&group_id, Type::UUID), (&id, Type::UUID)],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

async fn remove(
    pg: &mut PgClient,
    tenant_id: Uuid,
    group: &'static str,
    user_id: String,
) -> Result<(), Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let found = tx
                .query_typed_opt(
                    sql::FIND_RECIPIENT,
                    &[(&tenant_id, Type::UUID), (&user_id, Type::TEXT)],
                )
                .await?;
            if let Some(row) = found {
                let id: Uuid = row.get(0);
                tx.execute_typed(
                    group_sql::REMOVE_MEMBER,
                    &[
                        (&tenant_id, Type::UUID),
                        (&group, Type::TEXT),
                        (&id, Type::UUID),
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

async fn list(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    auth_user: Option<Extension<AuthUser>>,
    Query(q): Query<NoticeQuery>,
) -> Response {
    let group = match q.group(&auth_user) {
        Ok(g) => g,
        Err(resp) => return *resp,
    };
    let mut pg = state.pg.lock().await;
    match load(&mut pg, tenant.0, group).await {
        Ok(listing) => Json(listing).into_response(),
        Err(e) => state.db_fail("lineworks notice list", &e).into_response(),
    }
}

async fn candidates(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    auth_user: Option<Extension<AuthUser>>,
    Query(q): Query<NoticeQuery>,
) -> Response {
    if let Err(resp) = q.group(&auth_user) {
        return *resp;
    }
    match candidate_users(&state, tenant.0).await {
        Ok(users) => Json(users).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn candidate_users(state: &NotifyState, tenant_id: Uuid) -> Result<Value, ApiError> {
    let users: Vec<Value> = lineworks::members(state, tenant_id)
        .await?
        .into_iter()
        .map(|m| {
            let name = name_or_id(m.user_name.as_deref(), &m.user_id);
            json!({ "user_id": m.user_id, "user_name": name })
        })
        .collect();
    Ok(json!({ "users": users }))
}

async fn set_member(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    auth_user: Option<Extension<AuthUser>>,
    Query(q): Query<NoticeQuery>,
    Json(input): Json<PutInput>,
) -> Response {
    let group = match q.group(&auth_user) {
        Ok(g) => g,
        Err(resp) => return *resp,
    };
    let user_id = input.lineworks_user_id.trim().to_owned();
    if user_id.is_empty() {
        return bad_request("lineworks_user_id_required");
    }
    let mut pg = state.pg.lock().await;
    let done = if input.member {
        let name = name_or_id(Some(&input.name), &user_id);
        add(&mut pg, tenant.0, group, user_id, name).await
    } else {
        remove(&mut pg, tenant.0, group, user_id).await
    };
    match done {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(e) => state.db_fail("lineworks notice member", &e),
    }
    .into_response()
}
