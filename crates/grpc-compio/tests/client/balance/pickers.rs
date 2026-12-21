//! Custom pickers choosing the backend by request header or address.

use super::*;

/// Sends calls with `x-backend: <n>` to the n-th ready backend.
struct ByHeader;

impl Picker for ByHeader {
    fn pick(&self, call: &PickInfo<'_>, _ready: &[Backend]) -> usize {
        assert_eq!(call.path(), "/test.Who/Who");
        call.metadata()
            .get("x-backend")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }
}

fn by_header(n: usize) -> Request<Num> {
    let mut req = Request::new(Num { value: 0 });
    req.metadata_mut()
        .insert("x-backend", MetadataValue::try_from(n.to_string()).unwrap());
    req
}

#[test]
fn a_custom_picker_chooses_the_backend() {
    rt::test(|| async {
        let [b1, b2] = [backend(1).await, backend(2).await];
        let resolver = StaticResolver::new([b1.addr, b2.addr]);
        let channel = Channel::balance_with(template(), resolver, Policy::custom(ByHeader));
        let c = Client::new(channel.clone());
        // Until both backends are ready.
        for _ in 0..1000 {
            let first = who_with(&c, by_header(0)).await.ok();
            let second = who_with(&c, by_header(1)).await.ok();
            if (first, second) == (Some(1), Some(2)) {
                break;
            }
            rt::sleep(Duration::from_millis(5)).await;
        }
        for (n, want) in [(0, 1), (1, 2), (2, 1), (1, 2)] {
            assert_eq!(who_with(&c, by_header(n)).await.unwrap(), want);
        }
        channel.close();
        b1.shutdown().await;
        b2.shutdown().await;
    });
}

/// Sends calls with `x-addr: <address>` to the ready backend the resolver
/// found at that address, and keeps how it saw the backends.
struct ByAddress(std::rc::Rc<std::cell::RefCell<Vec<String>>>);

impl Picker for ByAddress {
    fn pick(&self, call: &PickInfo<'_>, ready: &[Backend]) -> usize {
        let mut seen = self.0.borrow_mut();
        for backend in ready {
            seen.push(format!("{backend:?} {}", backend.uri()));
        }
        let want = call.metadata().get("x-addr").and_then(|v| v.to_str().ok());
        ready
            .iter()
            .position(|b| b.address().map(|a| a.to_string()).as_deref() == want)
            .unwrap_or(0)
    }
}

/// A custom picker sees each backend's address and the URI it was dialed
/// with, and can choose by address.
#[test]
fn a_custom_picker_chooses_by_backend_address() {
    rt::test(|| async {
        let [b1, b2] = [backend(1).await, backend(2).await];
        let seen = std::rc::Rc::default();
        let resolver = StaticResolver::new([b1.addr, b2.addr]);
        let picker = Policy::custom(ByAddress(std::rc::Rc::clone(&seen)));
        let channel = Channel::balance_with(template(), resolver, picker);
        let c = Client::new(channel.clone());
        let to = |addr: SocketAddr| {
            let mut req = Request::new(Num { value: 0 });
            req.metadata_mut()
                .insert("x-addr", MetadataValue::try_from(addr.to_string()).unwrap());
            req
        };
        // Until both backends are ready.
        for _ in 0..1000 {
            let first = who_with(&c, to(b1.addr)).await.ok();
            let second = who_with(&c, to(b2.addr)).await.ok();
            if (first, second) == (Some(1), Some(2)) {
                break;
            }
            rt::sleep(Duration::from_millis(5)).await;
        }
        for (addr, want) in [(b2.addr, 2), (b1.addr, 1)] {
            assert_eq!(who_with(&c, to(addr)).await.unwrap(), want);
        }
        let last = seen.borrow().last().cloned().expect("a pick");
        assert!(
            last.starts_with("Backend { uri: http://backends:50051/, address: Some(")
                && last.ends_with(" http://backends:50051/"),
            "{last}"
        );
        channel.close();
        b1.shutdown().await;
        b2.shutdown().await;
    });
}
