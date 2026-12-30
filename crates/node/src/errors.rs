use crate::cluster::AdminRejection;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

/// Errors the HTTP layer can return. Most "errors" a client sees (like
/// NotLeader) aren't failures of the API itself, they're normal cluster states,
/// so they get 200-with-redirect-info instead of a 4xx/5xx here. This type is
/// for the cases where the request genuinely could not be completed.
///
/// The two cases that matter most for writes are `LeadershipLost` and
/// `Timeout`: in both, the client does NOT know whether its write took effect.
/// The entry may already have reached a majority and will be committed by the
/// next leader, or it may be discarded. The response says so explicitly
/// (`outcome_unknown: true`) so a client never mistakes "no answer" for "not applied".
#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("request channel closed - node is shutting down")]
    ChannelClosed,
    /// The node stopped while a write was waiting for its answer. The write may already be in
    /// the log, and then the rest of the cluster can still commit it.
    #[error(
        "the node stopped before the write was confirmed; it may or may not have been applied"
    )]
    StoppedMidWrite,
    #[error("invalid key: {0}")]
    InvalidKey(String),
    /// The request itself is malformed (bad JSON, bad base64, both or neither of
    /// `value` / `value_b64`). Nothing was accepted; resending it unchanged fails again.
    #[error("{0}")]
    BadRequest(String),
    /// The value is bigger than this cluster accepts. Nothing was accepted.
    #[error("the value is too large: {detail}")]
    ValueTooLarge { detail: String },
    /// The body's content type is not one the key endpoints understand.
    #[error(
        "unsupported content type; send application/octet-stream (raw bytes) or application/json"
    )]
    UnsupportedMediaType,
    /// A transaction that is not sent as JSON.
    #[error("unsupported content type; send a transaction as application/json")]
    TransactionNotJson,
    /// A raw read of a key that does not exist on the leader.
    #[error("key not found")]
    KeyNotFound,
    /// A raw read sent to a node that is not the leader. A raw response has no room for
    /// the `is_leader` field a JSON one carries, so this gets its own status (421) and a
    /// small JSON body naming the leader, if this node knows it.
    #[error("this node is not the leader")]
    NotLeader { leader_hint: Option<u32> },
    /// The node is carrying all the work it will hold at once. The request was
    /// NOT accepted (nothing was logged or replicated), so retrying is always
    /// safe, unlike a timeout, where a write may already have taken effect.
    #[error("this node is overloaded and did not accept the request; retry shortly")]
    Overloaded,
    #[error(
        "this node lost leadership before the write was confirmed; \
         it may or may not have been applied"
    )]
    LeadershipLost,
    #[error("{}", timeout_message(*.may_have_applied))]
    Timeout { may_have_applied: bool },
    /// A membership change was refused and nothing was logged, so it is safe to
    /// retry once the reason has gone.
    #[error("{0}")]
    MembershipRejected(AdminRejection),
    /// A check of a transaction did not hold, so none of its writes was made. `failed_check` is
    /// its position in the request (from 0).
    #[error("the check on key {key:?} did not hold; nothing was written")]
    Conflict { failed_check: u32, key: String },
    /// Another backup is being taken from this node, or is still being downloaded.
    #[error("another backup is being taken from this node or is still being sent; retry later")]
    BackupInProgress,
    /// The backup's file could not be written, most likely for lack of disk space. The node
    /// carries on.
    #[error("the backup could not be written: {0}")]
    BackupFailed(String),
    /// The request carries no valid API token. Nothing was accepted. A missing token and a
    /// wrong one get the same answer, so the caller learns nothing from the difference.
    #[error("missing or invalid API token")]
    Unauthorized,
    /// The token is valid but its role is too low for this request. Nothing was accepted.
    #[error("this token may not do that; it needs the {needed} role")]
    Forbidden { needed: &'static str },
    /// A session write names a client session the cluster does not have: it was never
    /// opened, or it was closed for being idle or to make room. Nothing was applied by this
    /// request.
    #[error(
        "the client session is unknown (never opened, or closed for being idle or to make room); \
         open a new session"
    )]
    SessionUnknown,
    /// The session holds as many writes the client has not acknowledged as it may. Nothing
    /// was applied.
    #[error(
        "the client session holds too many unacknowledged writes; \
         send Quorum-First-Unanswered so settled ones can be forgotten"
    )]
    SessionFull,
}

fn timeout_message(may_have_applied: bool) -> &'static str {
    if may_have_applied {
        "timed out waiting for the cluster to confirm the write; \
         it may or may not have been applied"
    } else {
        "timed out waiting for the cluster to answer"
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
    /// True when a write may have taken effect even though this request failed.
    outcome_unknown: bool,
}

impl AppError {
    fn status(&self) -> StatusCode {
        match self {
            AppError::ChannelClosed | AppError::StoppedMidWrite => StatusCode::SERVICE_UNAVAILABLE,
            AppError::InvalidKey(_) | AppError::BadRequest(_) => StatusCode::BAD_REQUEST,
            AppError::ValueTooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            AppError::UnsupportedMediaType | AppError::TransactionNotJson => {
                StatusCode::UNSUPPORTED_MEDIA_TYPE
            }
            AppError::KeyNotFound => StatusCode::NOT_FOUND,
            AppError::NotLeader { .. } => StatusCode::MISDIRECTED_REQUEST,
            AppError::Overloaded => StatusCode::SERVICE_UNAVAILABLE,
            AppError::LeadershipLost => StatusCode::SERVICE_UNAVAILABLE,
            AppError::Timeout { .. } => StatusCode::GATEWAY_TIMEOUT,
            AppError::BackupInProgress | AppError::Conflict { .. } => StatusCode::CONFLICT,
            AppError::BackupFailed(_) => StatusCode::INTERNAL_SERVER_ERROR,
            AppError::Unauthorized => StatusCode::UNAUTHORIZED,
            AppError::Forbidden { .. } => StatusCode::FORBIDDEN,
            AppError::SessionUnknown => StatusCode::GONE,
            AppError::SessionFull => StatusCode::TOO_MANY_REQUESTS,
            AppError::MembershipRejected(reason) => match reason {
                // Not a conflict, just early: the new leader is still settling in.
                AdminRejection::NotReady => StatusCode::SERVICE_UNAVAILABLE,
                AdminRejection::BadAddress => StatusCode::BAD_REQUEST,
                AdminRejection::ChangeInProgress
                | AdminRejection::AlreadyMember
                | AdminRejection::NotMember
                | AdminRejection::LastMember
                | AdminRejection::CatchUpFailed
                | AdminRejection::TooOld => StatusCode::CONFLICT,
            },
        }
    }

    fn outcome_unknown(&self) -> bool {
        match self {
            AppError::LeadershipLost | AppError::StoppedMidWrite => true,
            AppError::Timeout { may_have_applied } => *may_have_applied,
            AppError::ChannelClosed
            | AppError::InvalidKey(_)
            | AppError::BadRequest(_)
            | AppError::ValueTooLarge { .. }
            | AppError::UnsupportedMediaType
            | AppError::TransactionNotJson
            | AppError::KeyNotFound
            | AppError::NotLeader { .. }
            | AppError::Overloaded
            | AppError::Unauthorized
            | AppError::Forbidden { .. }
            | AppError::SessionUnknown
            | AppError::SessionFull
            | AppError::BackupInProgress
            | AppError::Conflict { .. }
            | AppError::BackupFailed(_)
            | AppError::MembershipRejected(_) => false,
        }
    }
}

#[derive(Serialize)]
struct NotLeaderBody {
    error: String,
    outcome_unknown: bool,
    is_leader: bool,
    leader_hint: Option<u32>,
}

#[derive(Serialize)]
struct ConflictBody {
    error: String,
    outcome_unknown: bool,
    is_leader: bool,
    applied: bool,
    failed_check: u32,
    key: String,
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let status = self.status();
        if let AppError::NotLeader { leader_hint } = &self {
            let body = NotLeaderBody {
                error: self.to_string(),
                outcome_unknown: false,
                is_leader: false,
                leader_hint: *leader_hint,
            };
            return (status, Json(body)).into_response();
        }
        if let AppError::Conflict { failed_check, key } = &self {
            let body = ConflictBody {
                error: self.to_string(),
                outcome_unknown: false,
                is_leader: true,
                applied: false,
                failed_check: *failed_check,
                key: key.clone(),
            };
            return (status, Json(body)).into_response();
        }
        let retry_after = matches!(
            self,
            AppError::Overloaded | AppError::MembershipRejected(AdminRejection::NotReady)
        );
        let body = ErrorBody {
            error: self.to_string(),
            outcome_unknown: self.outcome_unknown(),
        };
        if matches!(self, AppError::Unauthorized) {
            // Tells a client how to authenticate (RFC 9110).
            return (
                status,
                [(header::WWW_AUTHENTICATE, "Bearer realm=\"quorum\"")],
                Json(body),
            )
                .into_response();
        }
        if retry_after {
            // Tells well-behaved clients to back off instead of hammering a node
            // that is already struggling.
            (status, [(header::RETRY_AFTER, "1")], Json(body)).into_response()
        } else {
            (status, Json(body)).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn render(error: AppError) -> (StatusCode, String) {
        let response = error.into_response();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn a_missing_token_is_401_with_a_challenge_and_nothing_was_applied() {
        let response = AppError::Unauthorized.into_response();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers().get(header::WWW_AUTHENTICATE).unwrap(),
            "Bearer realm=\"quorum\""
        );
        let (_, body) = render(AppError::Unauthorized).await;
        assert!(body.contains("\"outcome_unknown\":false"), "{body}");
    }

    #[tokio::test]
    async fn a_token_that_is_too_weak_is_403_and_names_the_role_it_needs() {
        let (status, body) = render(AppError::Forbidden { needed: "write" }).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body.contains("needs the write role"), "{body}");
        assert!(body.contains("\"outcome_unknown\":false"), "{body}");
    }

    #[tokio::test]
    async fn losing_leadership_is_503_and_says_the_outcome_is_unknown() {
        let (status, body) = render(AppError::LeadershipLost).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("\"outcome_unknown\":true"), "{body}");
    }

    #[tokio::test]
    async fn a_write_timeout_is_504_and_says_the_outcome_is_unknown() {
        let (status, body) = render(AppError::Timeout {
            may_have_applied: true,
        })
        .await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert!(body.contains("\"outcome_unknown\":true"), "{body}");
    }

    #[tokio::test]
    async fn a_read_timeout_is_504_but_has_no_unknown_outcome() {
        let (status, body) = render(AppError::Timeout {
            may_have_applied: false,
        })
        .await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert!(body.contains("\"outcome_unknown\":false"), "{body}");
    }

    #[tokio::test]
    async fn a_closed_channel_is_503_and_not_an_unknown_outcome() {
        let (status, body) = render(AppError::ChannelClosed).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("\"outcome_unknown\":false"), "{body}");
    }

    #[tokio::test]
    async fn a_write_cut_off_by_the_node_stopping_is_503_with_an_unknown_outcome() {
        let (status, body) = render(AppError::StoppedMidWrite).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("\"outcome_unknown\":true"), "{body}");
    }

    #[tokio::test]
    async fn an_invalid_key_is_400() {
        let (status, _) = render(AppError::InvalidKey("empty".into())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn overload_is_503_with_retry_after_and_is_safe_to_retry() {
        let response = AppError::Overloaded.into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8(bytes.to_vec()).unwrap();
        assert!(
            body.contains("\"outcome_unknown\":false"),
            "a rejected request took no effect: {body}"
        );
    }

    #[tokio::test]
    async fn only_overload_carries_a_retry_after_header() {
        for error in [AppError::LeadershipLost, AppError::ChannelClosed] {
            assert!(error
                .into_response()
                .headers()
                .get(header::RETRY_AFTER)
                .is_none());
        }
    }

    #[tokio::test]
    async fn a_refused_membership_change_is_409_and_is_safe_to_retry() {
        for reason in [
            AdminRejection::ChangeInProgress,
            AdminRejection::AlreadyMember,
            AdminRejection::NotMember,
            AdminRejection::LastMember,
            AdminRejection::CatchUpFailed,
        ] {
            let (status, body) = render(AppError::MembershipRejected(reason)).await;
            assert_eq!(status, StatusCode::CONFLICT, "{reason:?}");
            assert!(body.contains("\"outcome_unknown\":false"), "{body}");
        }
    }

    #[tokio::test]
    async fn a_leader_that_is_not_ready_yet_is_503_with_retry_after() {
        let response = AppError::MembershipRejected(AdminRejection::NotReady).into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");
    }

    #[tokio::test]
    async fn a_bad_address_is_400() {
        let (status, _) = render(AppError::MembershipRejected(AdminRejection::BadAddress)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn requests_that_can_never_succeed_are_4xx_and_safe_to_give_up_on() {
        for (error, status) in [
            (
                AppError::InvalidKey("empty".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                AppError::BadRequest("bad json".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                AppError::ValueTooLarge {
                    detail: "5 > 4".into(),
                },
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                AppError::UnsupportedMediaType,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ),
        ] {
            let (got, body) = render(error).await;
            assert_eq!(got, status);
            assert!(body.contains("\"outcome_unknown\":false"), "{body}");
        }
    }

    #[tokio::test]
    async fn a_missing_key_on_a_raw_read_is_404() {
        let (status, body) = render(AppError::KeyNotFound).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(body.contains("key not found"), "{body}");
    }

    #[tokio::test]
    async fn a_raw_read_on_a_follower_is_421_and_names_the_leader() {
        let (status, body) = render(AppError::NotLeader {
            leader_hint: Some(3),
        })
        .await;
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
        assert!(
            body.contains("\"is_leader\":false") && body.contains("\"leader_hint\":3"),
            "{body}"
        );
        let (_, body) = render(AppError::NotLeader { leader_hint: None }).await;
        assert!(body.contains("\"leader_hint\":null"), "{body}");
    }

    #[tokio::test]
    async fn none_of_the_new_errors_ask_the_client_to_retry_later() {
        for error in [
            AppError::KeyNotFound,
            AppError::BadRequest("x".into()),
            AppError::UnsupportedMediaType,
        ] {
            assert!(error
                .into_response()
                .headers()
                .get(header::RETRY_AFTER)
                .is_none());
        }
    }
}
