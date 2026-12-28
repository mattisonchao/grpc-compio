//! Client interceptors: async code around each call a channel makes.

use std::fmt;
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use crate::client::ClientStream;
use crate::service::{HANDLER_PANICKED, panic_message};
use crate::{Request, Status};

/// Wraps every call a channel makes: async code around the opening of the
/// call that can read and change its metadata, deadline and extensions,
/// fail it without sending it, retry the opening, and attach a
/// [`CallHook`](super::CallHook) to the stream to see and change its
/// messages, response headers and final status.
///
/// Add one to a channel with
/// [`Channel::interceptor`](crate::client::Channel::interceptor) (a
/// [`SlotAwareChannel`](crate::client::SlotAwareChannel) has it too), or to one
/// client with [`InterceptedService`](super::InterceptedService) (a generated
/// client's `with_interceptor`). The first interceptor added is the outermost:
/// it sees the call first. Interceptors run before the channel's call
/// credentials and its config selector, and above the choice of connection and
/// transport (HTTP/2 or HTTP/3).
///
/// The interceptor's future ends when the call is open (`next` gives its
/// stream), before any response; what comes after, it follows with a hook. So
/// it can retry an opening that fails (`Unavailable` before anything was sent,
/// say), as [`ClientNext`] can run more than once, but not a call whose
/// messages already went out: the channel's retry policy (gRFC A6, from the
/// service config) does that, replaying what was sent. An interceptor that
/// panics fails the call `Unknown`.
///
/// ```
/// use grpc_compio::client::ClientStream;
/// use grpc_compio::service::{ClientInterceptor, ClientNext};
/// use grpc_compio::{Code, Request, Status};
///
/// /// Adds a token, and tries the opening again once when it is
/// /// `Unavailable`.
/// struct Token;
///
/// impl ClientInterceptor for Token {
///     async fn call(
///         &self,
///         path: &str,
///         mut request: Request<()>,
///         next: ClientNext<'_>,
///     ) -> Result<ClientStream, Status> {
///         request.metadata_mut().insert("authorization", "Bearer t".parse().unwrap());
///         // Kept for a second opening, with the call's options.
///         let (metadata, extensions, ()) = request.into_parts();
///         let again = Request::from_parts(metadata.clone(), extensions.clone(), ());
///         match next.run(path, Request::from_parts(metadata, extensions, ())).await {
///             Err(status) if status.code() == Code::Unavailable => next.run(path, again).await,
///             opened => opened,
///         }
///     }
/// }
///
/// let channel = grpc_compio::client::Endpoint::from_static("http://[::1]:50051")
///     .connect_lazy()
///     .interceptor(Token);
/// ```
///
/// # A plain check
///
/// An async closure or function over the call's path and its
/// [`&mut Request<()>`](Request), which holds its metadata and options, is an
/// interceptor too. `Ok` opens the call with what the closure changed; `Err`
/// fails it with that status, without sending it. This is what a client
/// interceptor of tonic's does, which returns the request it changed: here the
/// closure changes it in place, gets the method too, and may wait.
///
/// ```
/// use grpc_compio::Request;
/// use grpc_compio::client::Endpoint;
/// use grpc_compio::metadata::MetadataValue;
///
/// let token = MetadataValue::from_static("Bearer t");
/// let channel = Endpoint::from_static("http://[::1]:50051")
///     .connect_lazy()
///     .interceptor(async move |path: &str, request: &mut Request<()>| {
///         // The login itself has no token yet.
///         if path != "/acme.Auth/Login" {
///             request.metadata_mut().insert("authorization", token.clone());
///         }
///         Ok(())
///     });
/// ```
#[doc(alias = "ClientLayer")]
pub trait ClientInterceptor: 'static {
    /// Opens the call to `path` with the metadata and options of `request`:
    /// go on with [`next.run`](ClientNext::run), or return an error without
    /// it.
    fn call<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        next: ClientNext<'a>,
    ) -> impl Future<Output = Result<ClientStream, Status>> + 'a;
}

impl<F> ClientInterceptor for F
where
    F: AsyncFn(&str, &mut Request<()>) -> Result<(), Status> + 'static,
{
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        self(path, &mut request).await?;
        next.run(path, request).await
    }
}

/// The rest of a call's way out: the interceptors after this one, then the
/// channel. It is `Copy`: running it again opens the call again.
#[derive(Clone, Copy)]
pub struct ClientNext<'a> {
    interceptors: &'a [Rc<dyn DynClientInterceptor>],
    target: &'a dyn CallTarget,
    max_response_size: usize,
}

impl fmt::Debug for ClientNext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientNext")
            .field("interceptors", &self.interceptors.len())
            .field("max_response_size", &self.max_response_size)
            .finish_non_exhaustive()
    }
}

impl<'a> ClientNext<'a> {
    pub(crate) fn new(
        interceptors: &'a [Rc<dyn DynClientInterceptor>],
        target: &'a dyn CallTarget,
        max_response_size: usize,
    ) -> Self {
        ClientNext {
            interceptors,
            target,
            max_response_size,
        }
    }

    /// Opens the call through the rest of the interceptors and the channel, and
    /// gives its stream.
    pub async fn run(self, path: &str, request: Request<()>) -> Result<ClientStream, Status> {
        let Some((interceptor, interceptors)) = self.interceptors.split_first() else {
            return self
                .target
                .open(path, request, self.max_response_size)
                .await;
        };
        let next = ClientNext {
            interceptors,
            ..self
        };
        let mut opening = caught(|| interceptor.call(path, request, next))?;
        guarded(opening.as_mut()).await
    }
}

/// What `code`, of an interceptor, gives. A panic in it is logged, and is the
/// status its call fails with.
pub(super) fn caught<T>(code: impl FnOnce() -> T) -> Result<T, Status> {
    catch_unwind(AssertUnwindSafe(code)).map_err(|payload| {
        tracing::error!(
            panic = panic_message(payload.as_ref()),
            "a client interceptor panicked; the call fails UNKNOWN",
        );
        Status::unknown(HANDLER_PANICKED)
    })
}

/// Waits for `opening`, an interceptor's future: a panic in it fails its call,
/// not the caller's task.
pub(super) fn guarded<F>(mut opening: Pin<&mut F>) -> impl Future<Output = F::Output>
where
    F: Future<Output = Result<ClientStream, Status>> + ?Sized,
{
    poll_fn(move |cx| {
        caught(|| opening.as_mut().poll(cx)).unwrap_or_else(|status| Poll::Ready(Err(status)))
    })
}

/// What a call opens on once past the interceptors: a channel, or what an
/// [`InterceptedService`](super::InterceptedService) wraps.
pub(crate) trait CallTarget {
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>>;
}

/// A client interceptor, boxed so interceptors of different types can share a
/// channel.
pub(crate) trait DynClientInterceptor {
    fn call<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        next: ClientNext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>>;
}

impl<I: ClientInterceptor> DynClientInterceptor for I {
    fn call<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        next: ClientNext<'a>,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(ClientInterceptor::call(self, path, request, next))
    }
}

/// A channel's interceptors, outermost first.
#[derive(Clone, Default)]
pub(crate) struct ClientInterceptors(Option<Rc<[Rc<dyn DynClientInterceptor>]>>);

impl ClientInterceptors {
    /// These interceptors, then `interceptor`.
    pub(crate) fn push(&mut self, interceptor: impl ClientInterceptor) {
        let mut interceptors: Vec<_> = self.0.as_deref().unwrap_or_default().to_vec();
        interceptors.push(Rc::new(interceptor));
        self.0 = Some(interceptors.into());
    }

    /// The interceptors, unless there are none.
    pub(crate) fn get(&self) -> Option<&Rc<[Rc<dyn DynClientInterceptor>]>> {
        self.0.as_ref()
    }
}

impl fmt::Debug for ClientInterceptors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}",
            self.0.as_ref().map_or(0, |interceptors| interceptors.len())
        )
    }
}
