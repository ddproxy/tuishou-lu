use crate::events::parse_last_event_id;
use crate::read_api::authenticate_read;
use crate::routes::with_version;
use crate::state::AppState;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{self, StreamExt};
use lu_serve::PeerAddr;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;

pub async fn events(
    State(state): State<Arc<AppState>>,
    peer: axum::Extension<PeerAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(error) = authenticate_read(&headers, peer.0, &state) {
        return with_version(error.into_response());
    }
    let last = parse_last_event_id(&headers);
    let Some(sub) = state.events.subscribe(last) else {
        return with_version(
            crate::error::ApiError::unavailable("too many event subscribers").into_response(),
        );
    };

    let mut replay_events: Vec<Result<Event, Infallible>> = Vec::new();
    let gap = match (last, sub.replay.first()) {
        (Some(last), Some(first)) => first.id > last.saturating_add(1),
        (Some(last), None) => state
            .events
            .oldest_id()
            .is_some_and(|oldest| oldest > last.saturating_add(1)),
        _ => false,
    };
    if gap {
        replay_events.push(Ok(Event::default().event("resync").data("{}")));
    }
    replay_events.extend(sub.replay.into_iter().map(|e| {
        Ok(Event::default()
            .id(e.id.to_string())
            .event(e.event.clone())
            .data(e.data.clone()))
    }));
    let replay = stream::iter(replay_events);

    let live = stream::unfold(sub.rx, |mut rx| async move {
        match rx.recv().await {
            Ok(e) => {
                let ev = Event::default()
                    .id(e.id.to_string())
                    .event(e.event.clone())
                    .data(e.data.clone());
                Some((Ok::<_, Infallible>(ev), rx))
            }
            Err(RecvError::Lagged(_)) => {
                let ev = Event::default().event("resync").data("{}");
                Some((Ok::<_, Infallible>(ev), rx))
            }
            Err(RecvError::Closed) => None,
        }
    });

    let stream = replay.chain(live);
    with_version(
        Sse::new(stream)
            .keep_alive(
                KeepAlive::new()
                    .interval(Duration::from_secs(15))
                    .text("heartbeat"),
            )
            .into_response(),
    )
}
