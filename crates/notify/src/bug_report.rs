//! 不具合の報告を、報告者ごとの LINE WORKS のグループ「alc報告 <報告者名>」へ投稿する内部口 (Refs ippoan/alc-app#1182)。
//!
//! | method | path | 成功 |
//! |---|---|---|
//! | POST | `/api/internal/notify/bug-report` | 204 本文なし |
//!
//! 呼び手は alc-app の recorder の Service Binding だけ (`X-Tenant-ID` 付き。tenant の layer の中)。
//! **auth-worker の振り分け表に載せない** (載せると画面から誰の名でも投稿できる)。
//!
//! body `{reporter_user_id, reporter_name, text, path, images: [{content_type, data_base64}]}` (images は 0〜5 枚)。
//!
//! 1. 報告者の LINE WORKS の user_id を `users.lineworks_id` (tenant と `reporter_user_id` = JWT の sub) で引く。
//!    無ければ 404 `reporter_not_lineworks` (送らない)
//! 2. グループ「不具合報告」([`BUG_REPORT_GROUP`]) の有効な宛先の `lineworks_user_id` を引く。0 人なら 204 で何もしない
//! 3. 報告者のグループ (表 `bug_report_lineworks_channels`) が無ければ、lineworks-worker の
//!    `POST /api/internal/lineworks/channels` (`{members: [報告者, 宛先...], title}`、応答 `{channel_id, bot_config_id}`。
//!    tenant の既定の bot が作る) で作って保存する
//! 4. 行の bot で、本文 (名前・画面の path・text) をそのグループへ送り、画像を 1 枚ずつ `image_data` で送る
//! 5. 保存してあったグループへの最初の送信が 403 / 404 (bot が抜けた・グループが消えた) なら、**1 回だけ**作り直して
//!    行を更新し、送り直す
//!
//! 宛先の顔ぶれが後から変わっても、在るグループのメンバーは変えない (作るときだけ渡す)。
//! ログ・応答は固定の語だけ (本文・名前・id・画像を出さない)。lineworks-worker の断りは [`crate::lineworks::relay_error`]。

use alc_core_wasm::api_error::{internal_error_msg, not_found, ApiError};
use alc_core_wasm::TenantId;
use alc_worker_db::{PgClient, TxOutput};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_postgres::types::Type;
use tokio_postgres::Error;
use uuid::Uuid;

use crate::lineworks::{LwRequest, LW_MESSAGES_PATH};
use crate::lineworks_notice::BUG_REPORT_GROUP;
use crate::NotifyState;

pub const BUG_REPORT_PATH: &str = "/api/internal/notify/bug-report";

/// lineworks-worker のグループを作る口
pub const LW_CHANNELS_PATH: &str = "/api/internal/lineworks/channels";

/// 画像の枚数の上限
pub const MAX_IMAGES: usize = 5;

/// 本文の上限 (画像 5 枚の base64 が収まる大きさ。intake と同じ 20 MiB)
pub const BODY_LIMIT: usize = 20 * 1024 * 1024;

/// グループ名に載せる名前の上限 (文字数)
pub const NAME_MAX_CHARS: usize = 40;

/// LINE WORKS の text の上限 (文字数)
pub const TEXT_MAX_CHARS: usize = 2000;

pub mod sql {
    /// 報告者の LINE WORKS の user_id (migration 047)
    pub const REPORTER: &str =
        "SELECT lineworks_id FROM users WHERE tenant_id = $1 AND id = $2 AND lineworks_id IS NOT NULL";

    /// グループ `$2` の有効な宛先の LINE WORKS の user_id
    pub const RECIPIENTS: &str = "SELECT DISTINCT r.lineworks_user_id FROM notify_recipients r \
         JOIN notify_recipient_groups m ON m.recipient_id = r.id \
         JOIN notify_groups g ON g.id = m.group_id \
         WHERE g.tenant_id = $1 AND g.name = $2 AND r.tenant_id = $1 AND r.enabled \
         AND r.lineworks_user_id IS NOT NULL ORDER BY r.lineworks_user_id";

    pub const CHANNEL: &str =
        "SELECT bot_config_id, channel_id FROM bug_report_lineworks_channels \
         WHERE tenant_id = $1 AND reporter_lineworks_user_id = $2";

    pub const UPSERT_CHANNEL: &str = "INSERT INTO bug_report_lineworks_channels \
         (tenant_id, reporter_lineworks_user_id, bot_config_id, channel_id) VALUES ($1, $2, $3, $4) \
         ON CONFLICT (tenant_id, reporter_lineworks_user_id) DO UPDATE \
         SET bot_config_id = EXCLUDED.bot_config_id, channel_id = EXCLUDED.channel_id, updated_at = NOW()";
}

#[derive(Debug, Deserialize)]
pub struct Image {
    pub content_type: String,
    pub data_base64: String,
}

#[derive(Debug, Deserialize)]
pub struct BugReportInput {
    pub reporter_user_id: Uuid,
    #[serde(default)]
    pub reporter_name: String,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub images: Vec<Image>,
}

/// 報告者のグループ (表の 1 行)
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Channel {
    pub bot_config_id: Uuid,
    pub channel_id: String,
}

/// 送る前に DB から引くもの
#[derive(Debug)]
struct Lookup {
    reporter: Option<String>,
    recipients: Vec<String>,
    channel: Option<Channel>,
}

impl TxOutput for Lookup {}

pub fn router() -> Router<NotifyState> {
    Router::new()
        .route(BUG_REPORT_PATH, post(report))
        .layer(DefaultBodyLimit::max(BODY_LIMIT))
}

/// 画像の拡張子。知らない形式は `None`
fn extension(content_type: &str) -> Option<&'static str> {
    match content_type {
        "image/png" => Some("png"),
        "image/jpeg" => Some("jpg"),
        "image/gif" => Some("gif"),
        "image/webp" => Some("webp"),
        _ => None,
    }
}

/// 制御文字を除き、前後の空白を落として `max` 文字に切る
fn clean(s: &str, max: usize) -> String {
    let s: String = s.chars().filter(|c| !c.is_control()).collect();
    s.trim().chars().take(max).collect()
}

/// グループ名。名前が空なら「alc報告」
fn title(name: &str) -> String {
    if name.is_empty() {
        "alc報告".to_owned()
    } else {
        format!("alc報告 {name}")
    }
}

/// 本文 (名前・画面の path・text)。LINE WORKS の上限で切る
fn message_text(name: &str, path: &str, text: &str) -> String {
    let mut out = if name.is_empty() {
        "不具合の報告".to_owned()
    } else {
        format!("{name} さんから不具合の報告")
    };
    let path = clean(path, 500);
    if !path.is_empty() {
        out.push_str(&format!("\n画面: {path}"));
    }
    let text = text.trim();
    if !text.is_empty() {
        out.push_str(&format!("\n\n{text}"));
    }
    out.chars().take(TEXT_MAX_CHARS).collect()
}

async fn lookup(pg: &mut PgClient, tenant_id: Uuid, user_id: Uuid) -> Result<Lookup, Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            let reporter: Option<String> = tx
                .query_typed_opt(
                    sql::REPORTER,
                    &[(&tenant_id, Type::UUID), (&user_id, Type::UUID)],
                )
                .await?
                .map(|r| r.get(0));
            let Some(reporter_id) = reporter.clone() else {
                return Ok(Lookup {
                    reporter,
                    recipients: Vec::new(),
                    channel: None,
                });
            };
            let recipients = tx
                .query_typed(
                    sql::RECIPIENTS,
                    &[(&tenant_id, Type::UUID), (&BUG_REPORT_GROUP, Type::TEXT)],
                )
                .await?
                .iter()
                .map(|r| r.get(0))
                .collect();
            let channel = tx
                .query_typed_opt(
                    sql::CHANNEL,
                    &[(&tenant_id, Type::UUID), (&reporter_id, Type::TEXT)],
                )
                .await?
                .map(|r| Channel {
                    bot_config_id: r.get(0),
                    channel_id: r.get(1),
                });
            Ok(Lookup {
                reporter,
                recipients,
                channel,
            })
        })
    })
    .await
}

async fn save(
    pg: &mut PgClient,
    tenant_id: Uuid,
    reporter_id: String,
    channel: Channel,
) -> Result<(), Error> {
    pg.tenant_tx(tenant_id, move |tx| {
        Box::pin(async move {
            tx.execute_typed(
                sql::UPSERT_CHANNEL,
                &[
                    (&tenant_id, Type::UUID),
                    (&reporter_id, Type::TEXT),
                    (&channel.bot_config_id, Type::UUID),
                    (&channel.channel_id, Type::TEXT),
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
}

/// 報告者と宛先でグループを作って保存する
async fn create_channel(
    state: &NotifyState,
    tenant_id: Uuid,
    reporter_id: &str,
    recipients: &[String],
    name: &str,
) -> Result<Channel, ApiError> {
    let mut members = vec![reporter_id.to_owned()];
    members.extend(recipients.iter().filter(|r| *r != reporter_id).cloned());
    let req = LwRequest {
        post: true,
        path: LW_CHANNELS_PATH.to_owned(),
        tenant_id,
        body: Some(json!({"members": members, "title": title(name)}).to_string()),
    };
    let channel: Channel = state
        .lineworks_json("bug report create channel", req)
        .await?;
    let mut pg = state.pg.lock().await;
    save(&mut pg, tenant_id, reporter_id.to_owned(), channel.clone())
        .await
        .map_err(|e| {
            state.db_fail("bug report save channel", &e);
            internal_error_msg("save_failed")
        })?;
    Ok(channel)
}

fn message(tenant_id: Uuid, channel: &Channel, content: Value) -> LwRequest {
    let body = json!({
        "bot_config_id": channel.bot_config_id,
        "to": {"channel_id": channel.channel_id},
        "content": content,
    });
    LwRequest {
        post: true,
        path: LW_MESSAGES_PATH.to_owned(),
        tenant_id,
        body: Some(body.to_string()),
    }
}

async fn report(
    State(state): State<NotifyState>,
    Extension(tenant): Extension<TenantId>,
    Json(input): Json<BugReportInput>,
) -> Response {
    match send(&state, tenant.0, input).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => e.into_response(),
    }
}

async fn send(state: &NotifyState, tenant_id: Uuid, input: BugReportInput) -> Result<(), ApiError> {
    if input.images.len() > MAX_IMAGES {
        return Err(bad("too_many_images"));
    }
    let mut images = Vec::with_capacity(input.images.len());
    for (i, image) in input.images.iter().enumerate() {
        let ext = extension(&image.content_type).ok_or_else(|| bad("invalid_image_type"))?;
        images.push(json!({
            "type": "image_data",
            "content_type": image.content_type,
            "data_base64": image.data_base64,
            "file_name": format!("{}.{ext}", i + 1),
        }));
    }

    let found = {
        let mut pg = state.pg.lock().await;
        lookup(&mut pg, tenant_id, input.reporter_user_id)
            .await
            .map_err(|e| {
                state.db_fail("bug report lookup", &e);
                internal_error_msg("lookup_failed")
            })?
    };
    let Some(reporter_id) = found.reporter else {
        return Err(not_found("reporter_not_lineworks"));
    };
    if found.recipients.is_empty() {
        return Ok(());
    }

    let name = clean(&input.reporter_name, NAME_MAX_CHARS);
    let text = json!({"type": "text", "text": message_text(&name, &input.path, &input.text)});
    let (mut channel, stored) = match found.channel {
        Some(c) => (c, true),
        None => (
            create_channel(state, tenant_id, &reporter_id, &found.recipients, &name).await?,
            false,
        ),
    };

    let what = "bug report send";
    let resp = state
        .lineworks_reach(what, message(tenant_id, &channel, text.clone()))
        .await?;
    if stored && matches!(resp.status, 403 | 404) {
        (state.log)(&format!(
            "notify: {what} failed: lineworks (status {}), recreating channel",
            resp.status
        ));
        channel = create_channel(state, tenant_id, &reporter_id, &found.recipients, &name).await?;
        state
            .lineworks_ok(what, message(tenant_id, &channel, text))
            .await?;
    } else {
        state.lineworks_check(what, resp)?;
    }

    for image in images {
        state
            .lineworks_ok("bug report send image", message(tenant_id, &channel, image))
            .await?;
    }
    Ok(())
}

fn bad(word: &'static str) -> ApiError {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": word })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_texts() {
        assert_eq!(clean(" 山田\n\u{7}太郎 ", 40), "山田太郎");
        assert_eq!(clean(&"あ".repeat(50), NAME_MAX_CHARS).chars().count(), 40);
        assert_eq!(title(""), "alc報告");
        assert_eq!(title("山田"), "alc報告 山田");
        assert_eq!(message_text("", "", " "), "不具合の報告");
        assert_eq!(
            message_text("山田", "/tenko", "動かない"),
            "山田 さんから不具合の報告\n画面: /tenko\n\n動かない"
        );
        assert_eq!(
            message_text("山田", "", &"x".repeat(3000)).chars().count(),
            TEXT_MAX_CHARS
        );
        assert_eq!(extension("image/jpeg"), Some("jpg"));
        assert_eq!(extension("image/svg+xml"), None);
    }
}
