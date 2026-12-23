use super::*;
use crate::rt;

/// A channel shut down opens no forwarded stream.
#[test]
fn a_shut_channel_forwards_nothing() {
    rt::test(|| async {
        let channel = Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        channel.shutdown();
        let mut head = Request::new(());
        *head.uri_mut() = Uri::from_static("http://127.0.0.1:1/pkg.Svc/Method");
        let opened = channel.open_forwarded(head, None).await;
        assert_eq!(
            opened.err().map(|status| status.code()),
            Some(crate::Code::Cancelled)
        );
    });
}
