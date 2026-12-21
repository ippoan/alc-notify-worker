//! 宛先 (notify_recipients) の口。rust-alc-api の `crates/alc-notify/src/recipients.rs` と同じ path・method・JSON・status。
//!
//! | method | path | 成功 |
//! |---|---|---|
//! | GET | `/api/notify/recipients` | 200 名前の順の配列 |
//! | POST | `/api/notify/recipients` | 201 作った行 (provider が `line` / `lineworks` / `email` 以外・provider ごとの必須が空なら 400 `invalid_provider` / `line_user_id_required` / `lineworks_user_id_required` / `email_required`。rust に無い検査) |
//! | POST | `/api/notify/recipients/bulk` | 200 `{created, updated, skipped, touched_recipient_ids}` |
//! | GET | `/api/notify/recipients/{id}` | 200 / 無ければ 404 |
//! | PUT | `/api/notify/recipients/{id}` | 200 直した行 (無ければ 500。rust と同じ。既存の行と合成して POST と同じ 400 の検査) |
//! | DELETE | `/api/notify/recipients/{id}` | 204 (無くても 204) |
//! | GET | `/api/notify/employees` | 200 `[{id, name, code, role}]` (社員マスタ。role は役割の配列。削除済みを除く。社員コードの順。admin だけ。宛先の画面の選択肢。rust に無い口) |
//! | POST | `/api/notify/recipients/link-employees-by-name` | 200 `{dry_run, candidates, skipped, linked}` (admin だけ。rust に無い口。[`link_employees_by_name`]) |
//!
//! 宛先の応答には `employee_id` (社員マスタの社員。結び付けていなければ null。migration 184) が載る。PUT で `employee_id` を
//! UUID にすれば結び付け、`null` なら外し、送らなければ変えない (admin だけ。他の宛先に結び付いた社員は 409 `employee_already_linked`、
//! この tenant に無い・削除済みの社員は 400 `employee_not_found`)。
//!
//! メールの送り先の確認は要らない (送信は Cloudflare Email Sending で、確認していない宛先にも届く)。宛先の保存で Cloudflare に何も登録しない。

use std::collections::HashMap;

use alc_core_wasm::{AuthUser, TenantId};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::pg::{self, CreateNotifyRecipient, UpdateNotifyRecipient};
use crate::{groups, NotifyState};

pub const RECIPIENTS_PATH: &str = "/api/notify/recipients";
pub const RECIPIENTS_BULK_PATH: &str = "/api/notify/recipients/bulk";
pub const RECIPIENT_PATH: &str = "/api/notify/recipients/{id}";
pub const EMPLOYEES_PATH: &str = "/api/notify/employees";
pub const LINK_EMPLOYEES_PATH: &str = "/api/notify/recipients/link-employees-by-name";

/// admin か (auth-worker が付ける `X-User-Role`)
pub(crate) fn is_admin(auth_user: &Option<Extension<AuthUser>>) -> bool {
    auth_user
        .as_ref()
        .is_some_and(|Extension(u)| u.role == "admin")
}

pub fn router() -> Router<NotifyState> {
    Router::new()
        .route(RECIPIENTS_PATH, get(list).post(create))
        .route(RECIPIENTS_BULK_PATH, post(bulk_upsert))
        .route(EMPLOYEES_PATH, get(list_employees))
        .route(LINK_EMPLOYEES_PATH, post(link_employees_by_name))
        .route(RECIPIENT_PATH, get(get_one).put(update).delete(delete))
}

#[derive(Debug, Deserialize)]
pub struct BulkUpsertInput {
    pub recipients: Vec<CreateNotifyRecipient>,
    /// 作った・直した宛先を、これらのグループにも入れる
    #[serde(default)]
    pub group_ids: Vec<Uuid>,
}

/// `lineworks_user_id` で既存の行と突き合わせ、在れば直し・無ければ作る (rust の `bulk_upsert` と同じ)。
/// 行ごとに別の transaction で、失敗した行は `skipped` に `db_error` として載せて続ける。
/// グループへの追加は best-effort (失敗はログだけで、応答は変えない)
async fn bulk_upsert(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Json(input): Json<BulkUpsertInput>,
) -> Result<Json<Value>, StatusCode> {
    let mut pg = state.pg.lock().await;
    let mut created = 0usize;
    let mut updated = 0usize;
    let mut skipped: Vec<Value> = Vec::new();
    let mut touched_ids: Vec<Uuid> = Vec::new();

    // lineworks_user_id → id の対応を 1 回だけ作る
    let existing = pg::list_recipients(&mut pg, tenant.0)
        .await
        .map_err(|e| state.db_fail("bulk list recipients", &e))?;
    let existing_by_lw: HashMap<String, Uuid> = existing
        .into_iter()
        .filter_map(|r| r.lineworks_user_id.map(|id| (id, r.id)))
        .collect();

    for (idx, r) in input.recipients.into_iter().enumerate() {
        let Some(lw_id) = r.lineworks_user_id.clone() else {
            skipped.push(json!({"index": idx, "reason": "missing_lineworks_user_id"}));
            continue;
        };
        let pre_existing_id = existing_by_lw.get(&lw_id).copied();
        let result = match pre_existing_id {
            Some(id) => {
                let input = UpdateNotifyRecipient {
                    name: Some(r.name),
                    provider: Some(r.provider),
                    lineworks_user_id: Some(lw_id),
                    line_user_id: None,
                    phone_number: r.phone_number,
                    email: r.email,
                    enabled: None,
                    employee_id: None,
                };
                pg::update_recipient(&mut pg, tenant.0, id, input).await
            }
            None => pg::create_recipient(&mut pg, tenant.0, r).await,
        };
        match result {
            Ok(rec) => {
                if pre_existing_id.is_some() {
                    updated += 1;
                } else {
                    created += 1;
                }
                touched_ids.push(rec.id);
            }
            Err(e) => {
                state.db_fail("bulk upsert recipient", &e);
                skipped.push(json!({"index": idx, "reason": "db_error"}));
            }
        }
    }

    for group_id in input.group_ids {
        if let Err(e) = pg::add_members(&mut pg, tenant.0, group_id, touched_ids.clone()).await {
            groups::add_members_fail(&state, "bulk add members", e);
        }
    }

    Ok(Json(json!({
        "created": created,
        "updated": updated,
        "skipped": skipped,
        "touched_recipient_ids": touched_ids,
    })))
}

async fn list(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
) -> Result<Json<Value>, StatusCode> {
    let mut pg = state.pg.lock().await;
    let recipients = pg::list_recipients(&mut pg, tenant.0)
        .await
        .map_err(|e| state.db_fail("list recipients", &e))?;
    Ok(Json(json!(recipients)))
}

async fn get_one(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>, StatusCode> {
    let mut pg = state.pg.lock().await;
    let recipient = pg::get_recipient(&mut pg, tenant.0, id)
        .await
        .map_err(|e| state.db_fail("get recipient", &e))?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(json!(recipient)))
}

/// provider ごとの必須項目を検査する (`line` は line_user_id・`lineworks` は lineworks_user_id・`email` は email。空白だけも空)。
/// DB の CHECK (`at_least_one_messaging_id`) 違反を 500 にしないため、400 の固定の語を返す。
/// DB の失敗の 500 は従来どおり本文なしなので、create / update の戻り型は `Response`
fn validate_destination(
    provider: &str,
    lineworks_user_id: Option<&str>,
    line_user_id: Option<&str>,
    email: Option<&str>,
) -> Result<(), &'static str> {
    let blank = |v: Option<&str>| v.is_none_or(|s| s.trim().is_empty());
    let missing = match provider {
        "line" => blank(line_user_id).then_some("line_user_id_required"),
        "lineworks" => blank(lineworks_user_id).then_some("lineworks_user_id_required"),
        "email" => blank(email).then_some("email_required"),
        _ => Some("invalid_provider"),
    };
    missing.map_or(Ok(()), Err)
}

/// 検査の失敗の語を 400 `{"error": <語>}` にする
fn bad_request(error: &'static str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": error }))).into_response()
}

async fn create(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Json(input): Json<CreateNotifyRecipient>,
) -> Result<(StatusCode, Json<Value>), Response> {
    validate_destination(
        &input.provider,
        input.lineworks_user_id.as_deref(),
        input.line_user_id.as_deref(),
        input.email.as_deref(),
    )
    .map_err(bad_request)?;
    let recipient = {
        let mut pg = state.pg.lock().await;
        pg::create_recipient(&mut pg, tenant.0, input).await
    }
    .map_err(|e| state.db_fail("create recipient", &e).into_response())?;
    Ok((StatusCode::CREATED, Json(json!(recipient))))
}

async fn update(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    auth_user: Option<Extension<AuthUser>>,
    Path(id): Path<Uuid>,
    Json(input): Json<UpdateNotifyRecipient>,
) -> Result<Json<Value>, Response> {
    let admin = is_admin(&auth_user);
    // 社員との結び付けは、誰の測定結果が誰に届くかを決めるので admin だけ
    if input.employee_id.is_some() && !admin {
        return Err(forbidden());
    }
    let fail = |e: &_| link_fail(&state, "update recipient", e);
    let recipient = {
        let mut pg = state.pg.lock().await;
        if let Some(Some(employee_id)) = input.employee_id {
            if !pg::employee_exists(&mut pg, tenant.0, employee_id)
                .await
                .map_err(|e| fail(&e))?
            {
                return Err(bad_request("employee_not_found"));
            }
        }
        // 既存の行を読み、入力 (送らなかった項目は既存の値のまま = COALESCE) と合成してから検査する。
        // 行が無ければ検査せず、update が従来どおり失敗する
        let existing = pg::get_recipient(&mut pg, tenant.0, id)
            .await
            .map_err(|e| fail(&e))?;
        if let Some(cur) = &existing {
            validate_destination(
                input.provider.as_deref().unwrap_or(&cur.provider),
                input
                    .lineworks_user_id
                    .as_deref()
                    .or(cur.lineworks_user_id.as_deref()),
                input
                    .line_user_id
                    .as_deref()
                    .or(cur.line_user_id.as_deref()),
                input.email.as_deref().or(cur.email.as_deref()),
            )
            .map_err(bad_request)?;
        }
        pg::update_recipient(&mut pg, tenant.0, id, input).await
    }
    .map_err(|e| fail(&e))?;
    Ok(Json(json!(recipient)))
}

/// 403 `{"error":"forbidden"}`
pub(crate) fn forbidden() -> Response {
    (StatusCode::FORBIDDEN, Json(json!({ "error": "forbidden" }))).into_response()
}

/// 社員の部分 UNIQUE (migration 184) に当たった失敗か (その社員は既に他の宛先に結び付いている)
fn is_employee_conflict(e: &tokio_postgres::Error) -> bool {
    e.as_db_error()
        .is_some_and(|d| d.constraint() == Some("idx_notify_recipients_employee"))
}

/// 結び付けの書き込みの失敗: 部分 UNIQUE なら 409 `employee_already_linked`、それ以外は DB の失敗の 500 (本文なし)
fn link_fail(state: &NotifyState, what: &str, e: &tokio_postgres::Error) -> Response {
    if is_employee_conflict(e) {
        return (
            StatusCode::CONFLICT,
            Json(json!({ "error": "employee_already_linked" })),
        )
            .into_response();
    }
    state.db_fail(what, e).into_response()
}

/// 社員マスタ (宛先の画面の選択肢)。admin だけ
async fn list_employees(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    auth_user: Option<Extension<AuthUser>>,
) -> Result<Json<Value>, Response> {
    if !is_admin(&auth_user) {
        return Err(forbidden());
    }
    let mut pg = state.pg.lock().await;
    let employees = pg::list_employees(&mut pg, tenant.0)
        .await
        .map_err(|e| state.db_fail("list employees", &e).into_response())?;
    Ok(Json(json!(employees)))
}

#[derive(Debug, Deserialize)]
pub struct LinkEmployeesInput {
    /// 既定は `true` (候補を返すだけで何も書かない)。`false` で確定して書く
    #[serde(default = "default_true")]
    pub dry_run: bool,
}

fn default_true() -> bool {
    true
}

/// 宛先の名前と社員の名前を、空白 (半角・全角) を全部除いて比べ、一致する社員がちょうど 1 人で、その宛先がまだ結び付いておらず、
/// その社員もまだ他の宛先に結び付いていないものだけを結ぶ。admin だけ。
/// 応答は `{dry_run, candidates: [{recipient_id, recipient_name, employee_id, employee_name, employee_code}], skipped: [{recipient_id, recipient_name, reason}], linked}`。
/// `dry_run` (既定) は `candidates` を返すだけで `linked` は 0。`false` なら `candidates` を 1 つの transaction で書き、`linked` はその数。
/// `reason` は `already_linked`・`no_match`・`multiple_employees`・`employee_already_linked`・`multiple_recipients` ([`pg::LinkSkipped`])。
/// 確定の途中で他の呼び出しに先を越され部分 UNIQUE に当たったら、何も書かず 409 `employee_already_linked`
async fn link_employees_by_name(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    auth_user: Option<Extension<AuthUser>>,
    body: Option<Json<LinkEmployeesInput>>,
) -> Result<Json<Value>, Response> {
    if !is_admin(&auth_user) {
        return Err(forbidden());
    }
    let dry_run = body.is_none_or(|Json(b)| b.dry_run);
    let plan = {
        let mut pg = state.pg.lock().await;
        pg::link_employees_by_name(&mut pg, tenant.0, dry_run).await
    }
    .map_err(|e| link_fail(&state, "link employees by name", &e))?;
    let linked = if dry_run { 0 } else { plan.candidates.len() };
    Ok(Json(json!({
        "dry_run": dry_run,
        "candidates": plan.candidates,
        "skipped": plan.skipped,
        "linked": linked,
    })))
}

async fn delete(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    let mut pg = state.pg.lock().await;
    pg::delete_recipient(&mut pg, tenant.0, id)
        .await
        .map_err(|e| state.db_fail("delete recipient", &e))?;
    Ok(StatusCode::NO_CONTENT)
}
