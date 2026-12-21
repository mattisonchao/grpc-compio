//! Where the handshaker service is, and the channel to it on each core.
//!
//! Every handshake on a core shares one channel to each handshaker service,
//! as gRPC C++ shares one: many ALTS connections cost one connection to the
//! service. A channel lives on the runtime that made it, so the runtime
//! owns the cache: a task that never ends holds it, and the runtime drops
//! it, with the channels, when it ends. The cache is found by the runtime's
//! generation (`rt::runtime_generation`), which no later runtime on the
//! thread (or, under compio-sim, no other simulated core, seed or restart)
//! shares, so a channel from an ended runtime is never handed out.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::rc::Rc;
use std::rc::Weak;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;

use crate::error::AltsError;

/// The handshaker service on Google Cloud: the metadata server.
const DEFAULT_ADDRESS: &str = "http://metadata.google.internal.:8080";

/// The file whose contents say what machine this is, on Linux.
const PRODUCT_NAME: &str = "/sys/class/dmi/id/product_name";

/// The handshaker service a client or server asks.
#[derive(Debug, Clone, Default)]
pub(crate) enum HandshakerService {
    /// Google Cloud's, usable only on Google Cloud.
    #[default]
    Default,
    /// One the application named, and what its channel is shared by.
    At(Box<Endpoint>, Key),
}

/// What handshakes share a channel by: the service's address, or, for an
/// endpoint the application gave whole (whose settings, or in-process
/// connector, an address doesn't capture), that service and its clones.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Key {
    Address(String),
    Endpoint(u64),
}

/// One runtime's channels to handshaker services.
type Channels = RefCell<HashMap<Key, Channel>>;

thread_local! {
    /// The channel caches of the runtimes on this thread, by runtime
    /// generation. Only the runtimes hold them; an ended runtime's entry is
    /// dead and pruned.
    static CACHES: RefCell<HashMap<u64, Weak<Channels>>> = RefCell::new(HashMap::new());
}

impl HandshakerService {
    /// The service at `address` (`host:port`, or a URI as endpoints take).
    pub(crate) fn at(address: &str) -> Result<Self, AltsError> {
        Endpoint::from_shared(address.to_owned())
            .map(|endpoint| {
                let key = Key::Address(endpoint.uri().to_string());
                HandshakerService::At(Box::new(endpoint), key)
            })
            .map_err(|source| AltsError::InvalidHandshakerAddress {
                address: address.to_owned(),
                source,
            })
    }

    /// The service at `endpoint`, as given: its channel is shared only by
    /// this service and its clones.
    pub(crate) fn endpoint_given(endpoint: Endpoint) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let key = Key::Endpoint(NEXT.fetch_add(1, Ordering::Relaxed));
        HandshakerService::At(Box::new(endpoint), key)
    }

    /// This core's channel to the service, shared by every handshake on the
    /// core that asks the same service. It connects on the first request,
    /// and lives as long as the runtime.
    ///
    /// # Errors
    ///
    /// For the default service, when this machine isn't on Google Cloud: as
    /// gRPC C++, ALTS works off Google Cloud only with a handshaker service
    /// named explicitly.
    pub(crate) fn channel(&self) -> io::Result<Channel> {
        let key = match self {
            HandshakerService::At(_, key) => key.clone(),
            HandshakerService::Default => Key::Address(DEFAULT_ADDRESS.to_owned()),
        };
        shared_channel(key, || {
            Ok(self.endpoint(is_running_on_google_cloud)?.connect_lazy())
        })
    }

    /// The endpoint of the service; `on_google_cloud` says whether the
    /// default one may be used.
    fn endpoint(&self, on_google_cloud: impl FnOnce() -> bool) -> io::Result<Endpoint> {
        match self {
            HandshakerService::At(endpoint, _) => Ok(Endpoint::clone(endpoint)),
            HandshakerService::Default if on_google_cloud() => {
                Ok(Endpoint::from_static(DEFAULT_ADDRESS))
            }
            HandshakerService::Default => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "ALTS needs Google Cloud, or a handshaker service address set explicitly",
            )),
        }
    }
}

/// This runtime's channel for `key`, made with `connect` if there is none.
fn shared_channel(key: Key, connect: impl FnOnce() -> io::Result<Channel>) -> io::Result<Channel> {
    let generation = grpc_compio::rt::runtime_generation();
    let channels = CACHES.with(|caches| {
        let mut caches = caches.borrow_mut();
        if let Some(channels) = caches.get(&generation).and_then(Weak::upgrade) {
            return channels;
        }
        caches.retain(|_, channels| channels.strong_count() > 0);
        let channels = Rc::new(Channels::default());
        caches.insert(generation, Rc::downgrade(&channels));
        let owned = Rc::clone(&channels);
        grpc_compio::rt::spawn(async move {
            let _owned = owned;
            std::future::pending::<()>().await;
        })
        .detach();
        channels
    });
    let mut channels = channels.borrow_mut();
    if let Some(channel) = channels.get(&key) {
        return Ok(channel.clone());
    }
    let channel = connect()?;
    channels.insert(key, channel.clone());
    Ok(channel)
}

/// `bytes` as a local record frame size: within what ALTS allows.
pub(crate) fn frame_size(bytes: usize) -> usize {
    bytes.clamp(
        crate::handshake::MIN_FRAME_SIZE,
        crate::handshake::MAX_FRAME_SIZE,
    )
}

/// Whether this is a Google Cloud VM, as gRPC C++ decides on Linux: the DMI
/// product name is "Google" or "Google Compute Engine". Read once per process;
/// false on other systems or when the file can't be read.
///
/// Linux only: gRPC C++ also checks the BIOS through the registry on Windows,
/// which this doesn't, so it is false on Windows.
///
/// ```no_run
/// if grpc_compio_alts::is_running_on_google_cloud() {
///     // ALTS with Google Cloud's handshaker service is available.
/// }
/// ```
pub fn is_running_on_google_cloud() -> bool {
    static ON_GOOGLE_CLOUD: OnceLock<bool> = OnceLock::new();
    *ON_GOOGLE_CLOUD.get_or_init(|| {
        grpc_compio::rt::on_the_real_disk(|| std::fs::read_to_string(PRODUCT_NAME))
            .is_ok_and(|name| is_google_product(&name))
    })
}

fn is_google_product(name: &str) -> bool {
    matches!(name.trim(), "Google" | "Google Compute Engine")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn google_machines_are_known_by_their_product_name() {
        assert!(is_google_product("Google Compute Engine\n"));
        assert!(is_google_product("Google"));
        assert!(!is_google_product("Standard PC (Q35 + ICH9, 2009)"));
    }

    #[test]
    fn the_default_service_is_the_metadata_server_on_google_cloud_only() {
        let on = HandshakerService::Default.endpoint(|| true).unwrap();
        assert_eq!(
            on.uri().to_string(),
            "http://metadata.google.internal.:8080/"
        );
        let off = HandshakerService::Default.endpoint(|| false).unwrap_err();
        assert_eq!(off.kind(), io::ErrorKind::Unsupported);
    }

    #[test]
    fn a_bad_address_is_an_error() {
        let error = HandshakerService::at("http://[::1").unwrap_err();
        assert!(error.to_string().contains("http://[::1"), "{error}");
        assert!(matches!(
            HandshakerService::at("127.0.0.1:8080"),
            Ok(HandshakerService::At(_, _))
        ));
    }

    /// Calls `shared_channel` for `key`, counting the channels made.
    fn channel_for(key: &Key, made: &std::cell::Cell<usize>) -> Channel {
        shared_channel(key.clone(), || {
            made.set(made.get() + 1);
            Ok(Endpoint::from_static("http://127.0.0.1:1").connect_lazy())
        })
        .unwrap()
    }

    #[test]
    fn a_runtime_shares_one_channel_per_service_and_the_next_runtime_makes_its_own() {
        let made = std::cell::Cell::new(0);
        let one = Key::Address("http://one/".to_owned());
        let two = Key::Address("http://two/".to_owned());
        grpc_compio::rt::block_on(async {
            channel_for(&one, &made);
            channel_for(&one, &made);
            assert_eq!(made.get(), 1, "one channel for one service");
            channel_for(&two, &made);
            assert_eq!(made.get(), 2, "another for another service");
        });
        // A new runtime on the same thread: the ended runtime's channels
        // went with it.
        grpc_compio::rt::block_on(async {
            channel_for(&one, &made);
            assert_eq!(made.get(), 3, "no channel from the ended runtime");
            channel_for(&one, &made);
            assert_eq!(made.get(), 3);
        });
        // Only the live runtimes' caches stay listed.
        assert!(
            CACHES.with(|caches| caches.borrow().values().all(|c| c.strong_count() == 0)),
            "the runtimes own the caches"
        );
    }

    #[test]
    fn a_failed_connect_is_not_cached() {
        let key = Key::Address("http://failing/".to_owned());
        grpc_compio::rt::block_on(async {
            let failed = shared_channel(key.clone(), || Err(io::Error::other("no")));
            assert!(failed.is_err());
            let made = std::cell::Cell::new(0);
            channel_for(&key, &made);
            assert_eq!(made.get(), 1);
        });
    }

    #[test]
    fn an_endpoint_given_whole_is_shared_by_its_clones_only() {
        let endpoint = Endpoint::from_static("http://127.0.0.1:1");
        let given = HandshakerService::endpoint_given(endpoint.clone());
        let other = HandshakerService::endpoint_given(endpoint);
        let key = |service: &HandshakerService| match service {
            HandshakerService::At(_, key) => key.clone(),
            HandshakerService::Default => unreachable!(),
        };
        assert_eq!(key(&given), key(&given.clone()));
        assert_ne!(key(&given), key(&other));
        // Addresses are shared by address.
        let a = HandshakerService::at("http://127.0.0.1:1").unwrap();
        let b = HandshakerService::at("http://127.0.0.1:1").unwrap();
        assert_eq!(key(&a), key(&b));
    }
}
