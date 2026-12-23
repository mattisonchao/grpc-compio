use super::*;
use crate::routing::SlotId;
use crate::server::redirect::{Hinted, Placed, Primed, Routed};
use crate::server::relay;

/// A call's head, stream, response content type and deadline.
pub(in crate::server) type Parts<S> = (http::request::Parts, S, HeaderValue, Option<Instant>);

/// Serves a call whose stream can't leave the slot that accepted it
/// (HTTP/3, HTTP/1.1) as `routed` says: here; on its owner slot, which gets
/// a relayed stream while this slot keeps the real one; or refused. A router
/// that asks for the call's first message
/// ([`Route::ReadMessage`](crate::routing::Route::ReadMessage)) has it read
/// first, here.
pub(in crate::server) async fn serve_relayed<S: ServerStream>(
    routed: Routed,
    (mut head, mut stream, content_type, deadline): Parts<S>,
    routes: &Rc<SlotRoutes>,
    steered: Option<SlotId>,
    socket: Option<&Rc<SocketCounters>>,
) {
    let Routed::ReadMessage = routed else {
        let call = (head, stream, content_type, deadline);
        return serve_placed(routed, call, routes, socket).await;
    };
    // The router reads the call's first message first.
    let (ahead, held) = match routes.read_message(&head, &mut stream, deadline).await {
        Ok(Some(read)) => read,
        // No service serves the path: answered as any such call.
        Ok(None) => {
            let routed = Routed::Placed(Placed::Run { hint: None });
            let call = (head, stream, content_type, deadline);
            return serve_placed(routed, call, routes, socket).await;
        }
        Err(NotRead::Refused(status)) => {
            return refuse_call(head, stream, content_type, status, routes);
        }
        Err(NotRead::Gone) => return,
    };
    let routed = routes.slot.route_read(&mut head, &ahead, steered);
    let stream = Primed {
        inner: stream,
        ahead: Some(ahead),
    };
    // What was read stays on this slot's budget until the call is placed.
    let routed = match routed {
        Routed::Resolve(resolve) => Routed::Placed(routes.slot.resolve(resolve, deadline).await),
        routed => routed,
    };
    // The call counts its own bytes from here on (`CallState::preload`),
    // here or on its owner slot.
    drop(held);
    let call = (head, stream, content_type, deadline);
    serve_placed(routed, call, routes, socket).await;
}

/// As [`serve_relayed`], once the router has what it asks for.
async fn serve_placed<S: ServerStream>(
    routed: Routed,
    (head, mut stream, content_type, deadline): Parts<S>,
    routes: &Rc<SlotRoutes>,
    socket: Option<&Rc<SocketCounters>>,
) {
    let placed = match routed {
        Routed::Placed(placed) => placed,
        Routed::Reject(status) => {
            routes.slot.reject(&mut stream, &content_type, &status);
            return;
        }
        Routed::Bridge => {
            // The stream can't leave this thread: the call crosses with a
            // relayed stream, as a call handed to its owner slot does, and
            // this slot keeps the real one. A server without a bridge
            // answers the relayed stream, which the relay passes on.
            let (relayed, end) = relay::pair();
            let stop = routes.stop.watch();
            let _ended = match stream.take_read_ahead() {
                None => routes
                    .slot
                    .bridge_off(head, relayed, &content_type, deadline, stop),
                Some(ahead) => {
                    let relayed = Primed {
                        inner: relayed,
                        ahead: Some(ahead),
                    };
                    routes
                        .slot
                        .bridge_off(head, relayed, &content_type, deadline, stop)
                }
            };
            relay::run(end, stream, routes.load.hold(0)).await;
            return;
        }
        Routed::Forward(forward) => {
            let stop = routes.stop.watch();
            forward
                .run(head, stream, &content_type, deadline, stop)
                .await;
            return;
        }
        Routed::Resolve(resolve) => routes.slot.resolve(resolve, deadline).await,
        // coverage: unreachable (a router asks for the message once: `route_read` answers a second ask)
        Routed::ReadMessage => {
            let status =
                Status::internal("the server's router asked for the request message twice");
            routes.slot.reject(&mut stream, &content_type, &status);
            return;
        }
    };
    let hint = match placed {
        Placed::Run { hint } => hint,
        Placed::Move(owner) => {
            let (relayed, end) = relay::pair();
            // What was read for the router goes with the call.
            let _ended = match stream.take_read_ahead() {
                None => routes
                    .slot
                    .hand_off(head, relayed, &content_type, deadline, owner),
                Some(ahead) => {
                    let relayed = Primed {
                        inner: relayed,
                        ahead: Some(ahead),
                    };
                    routes
                        .slot
                        .hand_off(head, relayed, &content_type, deadline, owner)
                }
            };
            // What the relay reads ahead of the owner counts on this slot.
            relay::run(end, stream, routes.load.hold(0)).await;
            return;
        }
    };
    let from = CallSource {
        parent: None,
        socket,
    };
    start_call(
        head,
        Hinted::new(stream, hint),
        content_type,
        deadline,
        routes,
        from,
        || (),
    );
}
