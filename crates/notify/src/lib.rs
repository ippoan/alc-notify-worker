//! notify の配信・宛先の口 (Refs ippoan/rust-alc-api#747)。rust-alc-api の `crates/alc-notify` から、Cloud Run に残さない口を移す。
//!
//! - [`recipients`] — 宛先の CRUD と一括登録 (`/api/notify/recipients`)
//! - [`groups`] — 宛先のグループの CRUD とメンバー (`/api/notify/groups`)
//! - [`alert_mail`] — アルコール検知メールの宛先 (グループ「アルコール検知」とメールの宛先だけ) の狭い口 (`/api/notify/alert-mail`)
//! - [`lineworks_notice`] — 名前の無い着信の LINE WORKS の知らせの宛先 (グループ「着信の名前なし」だけ) の狭い口 (`/api/notify/lineworks-notice`)
//! - [`bug_report`] — 不具合の報告を報告者ごとの LINE WORKS のグループへ投稿する内部口 (`POST /api/internal/notify/bug-report`。
//!   呼び手は alc-app の recorder の Service Binding。tenant の layer の中で、auth-worker の振り分け表には載せない)
//! - [`line_config`] — LINE の設定 (`/api/notify/line-config`。秘密値は暗号化して保存)
//! - [`channels`] — LINE WORKS の Bot が招かれたトークルームの一覧・削除・試し送信 (`/api/notify/lineworks/channels`)
//! - [`lineworks`] — LINE WORKS の組織のメンバーとログイン状況 (`/api/notify/lineworks/users`・`/login-activity`)。
//!   LINE WORKS の API は ippoan/alc-lineworks-worker を Service Binding で呼ぶ ([`lineworks::LineworksApi`])
//! - [`distribute`] — 文書の配信と試し配信 (`/api/notify/documents/{id}/distribute`・`/api/notify/test-distribute`)。
//!   LINE は [`line`] (外への POST は [`http::Http`])、LINE WORKS は lineworks-worker、viewer の KV への登録は [`viewer_register`]
//! - [`line_webhook`] — LINE の webhook の受け口 (`POST /api/internal/notify/line/webhook`。auth-worker が raw body と署名を渡す)
//! - [`lineworks_webhook`] — LINE WORKS の webhook の受け口 (`GET /api/internal/lineworks/bot-secret/{bot_id}`・
//!   `POST /api/internal/lineworks/event`。auth-worker の Durable Object が呼ぶ。tenant 付きの `/api/internal/lineworks/tenant/…` の
//!   2 本は tenant の layer の中)
//! - [`documents`] — 文書とメールの閲覧 (`GET /api/notify/documents`・`/{id}`・`/{id}/preview`・`/{id}/download`・
//!   `GET /api/notify/emails`・`/{message_id}`)。ファイルは R2 ([`store::FileStore`])。削除 (DELETE) もここ
//! - [`intake`] — 文書の upload (`POST /api/notify/documents/upload`) とメールの取り込み (`POST /api/notify/ingest`。tenant の
//!   layer の外で、Service Binding の信頼だけ。auth-worker の振り分け表には載せない)
//! - [`recompute`] — 抽出・黒塗りのやり直し (`POST /api/notify/documents/{id}/redact-recompute`・`/extract-recompute`。
//!   Cloudflare Queues へ積む [`jobs`])
//! - [`background`] — 抽出と黒塗りの背景処理 (Queues の consumer。alc-redact を auth-worker の RPC 越しに呼ぶ)
//! - [`pg`] — SQL (`PgClient::tenant_tx` + `query_typed` 系だけ)
//!
//! path・method・JSON の形・status は rust と同じ (nuxt-notify と auth-worker がそのまま使う)。path の頭の `/api` は、
//! auth-worker の Service Binding が渡す path (`/api/...` のまま) に合わせる。
//! tenant は auth-worker が付ける `X-Tenant-ID` (無い・UUID でない → 401。`alc_core_wasm::require_tenant_header`)。
//! 例外は webhook の受け口 ([`line_webhook`]・[`lineworks_webhook`]) で、tenant のヘッダーを持たず、署名・bot_id から
//! SECURITY DEFINER の関数で tenant を引く (tenant の layer の外に置く)。
//! role の検査は rust にも無いので持たない (例外: 社員との結び付けの口と、lineworks-notice の `group=bug-report` は admin だけ)。
//!
//! 失敗の応答は rust と同じ (宛先・グループ・line-config は本文なしの status、LINE WORKS の口は `{"error": ...}`)。ログは固定の語と DB のエラーの kind だけ (識別子・入力の値を出さない)。

pub mod alert_mail;
pub mod background;
pub mod bug_report;
pub mod channels;
pub mod distribute;
pub mod documents;
pub mod groups;
pub mod http;
pub mod intake;
pub mod jobs;
pub mod line;
pub mod line_config;
pub mod line_webhook;
pub mod lineworks;
pub mod lineworks_notice;
pub mod lineworks_webhook;
pub mod pg;
pub mod recipients;
pub mod recompute;
pub mod store;
pub mod viewer_register;

use std::sync::Arc;

use alc_core_wasm::require_tenant_header;
use alc_worker_db::{kind, PgClient};
use axum::http::StatusCode;
use axum::{middleware, Router};
use distribute::Outbound;
use futures_util::lock::Mutex;
use jobs::SharedQueue;
use lineworks::LineworksApi;
use store::SharedStore;

pub type LogSink = Arc<dyn Fn(&str) + Send + Sync>;

#[derive(Clone)]
pub struct NotifyState {
    pub pg: Arc<Mutex<PgClient>>,
    /// ippoan/alc-lineworks-worker (Service Binding `ALC_LINEWORKS`)
    pub lineworks: Arc<dyn LineworksApi>,
    /// `SSO_ENCRYPTION_KEY` (Secrets Store)。worker は line-config の POST と配信の口でだけ引く (ほかは `None`)
    pub sso_key: Option<Arc<str>>,
    /// 配信の外への送信 (LINE・viewer の KV への登録) に要るもの
    pub outbound: Outbound,
    /// 文書のファイル (R2 の binding `NOTIFY_R2`)。無ければ preview は 503・download は 500 (rust の storage 無しと同じ)
    pub files: Option<SharedStore>,
    /// 抽出・黒塗りの queue (binding `NOTIFY_DOCS_QUEUE`)。無ければ送れずに 500
    pub jobs: SharedQueue,
    pub log: LogSink,
}

impl NotifyState {
    /// DB の失敗を 500 (本文なし) にし、固定の語と kind だけをログに出す
    pub(crate) fn db_fail(&self, what: &str, e: &tokio_postgres::Error) -> StatusCode {
        (self.log)(&format!("notify: {what} failed: db ({})", kind(e)));
        StatusCode::INTERNAL_SERVER_ERROR
    }

    /// 失敗しても止めない DB の書き込み (rust の `let _ = ...`)。失敗は [`Self::db_fail`] と同じログだけ
    pub(crate) fn best_effort(&self, what: &str, r: Result<(), tokio_postgres::Error>) {
        if let Err(e) = r {
            self.db_fail(what, &e);
        }
    }
}

/// webhook の受け口のほかの口に tenant の layer を掛ける (`route_layer` は、それより前に足した口にだけ掛かる)
pub fn router() -> Router<NotifyState> {
    Router::new()
        .merge(recipients::router())
        .merge(alert_mail::router())
        .merge(lineworks_notice::router())
        .merge(groups::router())
        .merge(line_config::router())
        .merge(channels::router())
        .merge(lineworks::router())
        .merge(distribute::router())
        .merge(documents::router())
        .merge(recompute::router())
        .merge(intake::upload_router())
        .merge(lineworks_webhook::router())
        .merge(bug_report::router())
        .route_layer(middleware::from_fn(require_tenant_header))
        .merge(intake::ingest_router())
        .merge(line_webhook::router())
}
