use super::{Principal, Scope, SharedState, V2Error, convert, missing, parse_session, pb};
use axum::response::{
    IntoResponse, Response, Sse,
    sse::{Event, KeepAlive},
};
use futures::{Stream, StreamExt};
use pb::{stream_event::Payload as P, stream_frame::Frame};

pub(super) fn sanitize(ev: &mut pb::StreamEvent) -> bool {
    match ev.payload.as_mut() {
        Some(P::SessionStarted(s)) => {
            s.parent.clear();
            true
        }
        Some(
            P::SessionUpdated(_)
            | P::MessageStarted(_)
            | P::MessageFinished(_)
            | P::PartStarted(_)
            | P::PartAppended(_)
            | P::PartCompleted(_)
            | P::ToolStateChanged(_)
            | P::QuestionRequested(_)
            | P::InteractionResolved(_)
            | P::TodoUpdated(_)
            | P::TokensRecorded(_)
            | P::CompactionApplied(_)
            | P::SessionDeleted(_)
            | P::PartReplaced(_)
            | P::PartDeleted(_)
            | P::ErrorReported(_)
            | P::SessionReverted(_)
            | P::JobUpdated(_)
            | P::CompactionProgress(_),
        ) => true,
        _ => false,
    }
}

/// Filter the typed frame, before either wire encoding. In particular a
/// server-wide catalog event must never be projected onto a session stream.
pub(in crate::server::v2) async fn frames(
    st: SharedState,
    p: Principal,
    session: Option<String>,
    since: u64,
    interactions_only: bool,
) -> Result<impl Stream<Item = pb::StreamFrame> + Send + 'static, V2Error> {
    let scope = Scope::load(&st, &p).await?;
    let (route, watch) = if let Some(ref id) = session {
        scope.check(&st, id).await?;
        let sid = parse_session(id)?;
        let watch = st.watchers.try_watch(sid).ok_or_else(missing)?;
        (
            convert::StreamScope::Session {
                session: sid,
                descendants: false,
            },
            Some(watch),
        )
    } else {
        (convert::StreamScope::Global { interactions_only }, None)
    };
    let cancel = p.cancellation().cancelled_owned();
    let scope = std::sync::Arc::new(scope);
    Ok(convert::frame_stream(st.clone(), route, since, watch)
        .take_until(cancel)
        .filter_map(move |(mut frame, deleted_project)| {
            let (st, p, session, scope) = (st.clone(), p.clone(), session.clone(), scope.clone());
            async move {
                if !p.valid() {
                    return None;
                }
                match frame.frame.as_mut()? {
                    Frame::Resync(_) => Some(frame),
                    Frame::Event(event) => {
                        if event.session.is_empty()
                            || !sanitize(event)
                            || session.as_ref().is_some_and(|id| event.session != *id)
                        {
                            return None;
                        }
                        // A grant change or revocation cancels `p`, and a
                        // session grant only gains forks: reload only on a miss.
                        let scope = match &*scope {
                            Scope::Sessions(ids) if !ids.contains(&event.session) => {
                                std::sync::Arc::new(Scope::load(&st, &p).await.ok()?)
                            }
                            _ => scope,
                        };
                        if matches!(event.payload, Some(P::SessionDeleted(_))) {
                            // The projection is gone. Use the placement captured
                            // at deletion, or the grant's explicit session set.
                            let allowed = match &*scope {
                                Scope::Sessions(ids) => ids.contains(&event.session),
                                Scope::Project(project) => {
                                    deleted_project? == super::v2::parse_project(project).ok()?
                                }
                            };
                            if !allowed {
                                return None;
                            }
                        } else {
                            scope.check(&st, &event.session).await.ok()?;
                        }
                        Some(frame)
                    }
                }
            }
        }))
}
pub(super) async fn sse(
    st: &SharedState,
    p: Principal,
    session: Option<String>,
    since: u64,
    interactions_only: bool,
) -> Result<Response, V2Error> {
    let stream = frames(st.clone(), p, session, since, interactions_only).await?;
    Ok(
        Sse::new(stream.map(|frame| Event::default().json_data(frame)))
            .keep_alive(KeepAlive::default())
            .into_response(),
    )
}
