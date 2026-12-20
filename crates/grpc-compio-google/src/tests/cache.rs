//! The token cache: sharing one fetch, refreshing, failing.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use grpc_compio::{Code, rt};

use crate::cache::{Token, TokenCache};

/// A cache whose fetches count themselves, take `delay`, and return tokens
/// valid for `lifetime` named after the fetch's number.
fn counting(delay: Duration, lifetime: Duration) -> (TokenCache, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let cache = {
        let count = count.clone();
        TokenCache::new(move || {
            let n = count.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                rt::sleep(delay).await;
                Token::new(&format!("Bearer t{n}"), lifetime)
            }
        })
    };
    (cache, count)
}

async fn value(cache: &TokenCache) -> String {
    cache.get().await.unwrap().to_str().unwrap().to_owned()
}

#[test]
fn calls_share_one_fetch() {
    rt::test(|| async {
        let (cache, count) = counting(Duration::from_millis(50), Duration::from_secs(3600));
        let calls: Vec<_> = (0..5)
            .map(|_| {
                let cache = cache.clone();
                rt::spawn(async move { value(&cache).await })
            })
            .collect();
        for call in calls {
            assert_eq!(call.await.unwrap(), "Bearer t1");
        }
        assert_eq!(value(&cache).await, "Bearer t1");
        assert_eq!(count.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn a_token_about_to_expire_is_fetched_again() {
    rt::test(|| async {
        let (cache, count) = counting(Duration::ZERO, Duration::from_secs(30));
        assert_eq!(value(&cache).await, "Bearer t1");
        assert_eq!(value(&cache).await, "Bearer t2");
        assert_eq!(count.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn a_token_near_expiry_is_refreshed_in_the_background() {
    rt::test(|| async {
        let (cache, count) = counting(Duration::from_millis(50), Duration::from_secs(200));
        assert_eq!(value(&cache).await, "Bearer t1");
        // Served from the cache while one refresh runs.
        assert_eq!(value(&cache).await, "Bearer t1");
        assert_eq!(value(&cache).await, "Bearer t1");
        rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert_eq!(value(&cache).await, "Bearer t2");
    });
}

#[test]
fn a_failed_fetch_fails_the_call_unavailable() {
    rt::test(|| async {
        let cache = TokenCache::new(|| async { Err("no token for you".to_owned()) });
        let status = cache.get().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(status.message(), "no token for you");
    });
}

#[test]
fn a_slow_fetch_times_out() {
    rt::test(|| async {
        let (cache, _) = counting(Duration::from_secs(10), Duration::from_secs(3600));
        let cache = cache.fetch_timeout(Duration::from_millis(100));
        let status = cache.get().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(
            status.message().contains("timed out"),
            "{}",
            status.message()
        );
    });
}

#[test]
fn a_cancelled_call_doesnt_strand_the_others() {
    rt::test(|| async {
        let (cache, count) = counting(Duration::from_millis(50), Duration::from_secs(3600));
        let first = {
            let cache = cache.clone();
            rt::spawn(async move { value(&cache).await })
        };
        rt::sleep(Duration::from_millis(10)).await;
        drop(first);
        assert_eq!(value(&cache).await, "Bearer t1");
        assert_eq!(count.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn a_fetch_that_never_reports_back_fails_its_waiters() {
    rt::test(|| async {
        // The fetch panics, so its task drops the waiters' senders.
        let cache = TokenCache::new(|| async {
            if true {
                panic!("the fetch broke");
            }
            Err(String::new())
        });
        let status = cache.get().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("cancelled"));
    });
}

#[test]
fn tokens_must_be_header_values() {
    rt::test(|| async {
        assert!(Token::new("Bearer \n", Duration::from_secs(1)).is_err());
        assert!(format!("{:?}", counting(Duration::ZERO, Duration::ZERO).0).contains("TokenCache"));
    });
}
