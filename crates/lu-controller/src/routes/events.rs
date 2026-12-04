use crate::auth::presented_token;
use crate::events::{parse_last_event_id, EventSubscription};
use crate::read_api::authenticate_read;
use crate::routes::with_version;
use crate::state::AppState;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{self, StreamExt};
use lu_serve::PeerAddr;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::time::{interval_at, Instant};

const HEARTBEAT: Duration = Duration::from_secs(15);
const RESYNC_GAP: &str = r#"{"reason":"gap"}"#;

fn still_authorized(state: &AppState, token: &str) -> bool {
    state
        .auth
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .token_is_valid(token)
}

pub async fn events(
    State(state): State<Arc<AppState>>,
    peer: axum::Extension<PeerAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(error) = authenticate_read(&headers, peer.0, &state) {
        return with_version(error.into_response());
    }
    let token = presented_token(&headers).unwrap_or_default().to_owned();
    let last = parse_last_event_id(&headers);
    let Some(sub) = state.events.subscribe(last) else {
        return with_version(
            crate::error::ApiError::unavailable("too many event subscribers").into_response(),
        );
    };
    let EventSubscription {
        replay,
        rx,
        permit,
        next_id,
    } = sub;

    let mut replay_events: Vec<Result<Event, Infallible>> = Vec::new();
    let gap = last.is_some_and(|last| {
        let resumes_at = last.saturating_add(1);
        // An id this run has not reached yet cannot be resumed from either.
        last >= next_id || replay.first().map_or(next_id, |first| first.id) > resumes_at
    });
    if gap {
        replay_events.push(Ok(Event::default().event("resync").data(RESYNC_GAP)));
    }
    replay_events.extend(replay.into_iter().map(|e| {
        Ok(Event::default()
            .id(e.id.to_string())
            .event(e.event.clone())
            .data(e.data.clone()))
    }));
    let replay = stream::iter(replay_events);

    // The permit rides in the unfold state so the subscriber slot is held by the response body.
    let heartbeat = interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
    let live = stream::unfold(
        (rx, permit, Arc::clone(&state), token, heartbeat),
        |(mut rx, permit, state, token, mut heartbeat)| async move {
            tokio::select! {
                _ = heartbeat.tick() => {
                    if !still_authorized(&state, &token) {
                        return None;
                    }
                    let ev = Event::default().comment("heartbeat");
                    Some((Ok::<_, Infallible>(ev), (rx, permit, state, token, heartbeat)))
                }
                received = rx.recv() => match received {
                    Ok(e) => {
                        if !still_authorized(&state, &token) {
                            return None;
                        }
                        let ev = Event::default()
                            .id(e.id.to_string())
                            .event(e.event.clone())
                            .data(e.data.clone());
                        Some((Ok::<_, Infallible>(ev), (rx, permit, state, token, heartbeat)))
                    }
                    Err(RecvError::Lagged(_)) => {
                        if !still_authorized(&state, &token) {
                            return None;
                        }
                        let ev = Event::default().event("resync").data(RESYNC_GAP);
                        Some((Ok::<_, Infallible>(ev), (rx, permit, state, token, heartbeat)))
                    }
                    Err(RecvError::Closed) => None,
                },
            }
        },
    );

    let stream = replay.chain(live);
    with_version(Sse::new(stream).into_response())
}
