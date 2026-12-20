//! A balanced channel over the three `lb-backends`: makes 30 calls under a
//! policy given as a `loadBalancingConfig` list, and prints which backend
//! took how many.
//!
//! ```text
//! cargo run -p skill-load-balancing --bin lb-client
//! cargo run -p skill-load-balancing --bin lb-client -- '[{"pick_first": {}}]'
//! cargo run -p skill-load-balancing --bin lb-client -- \
//!     '[{"ring_hash_experimental": {"requestHashHeader": "x-user"}}]'
//! ```
//!
//! With ring_hash, every call carries `x-user: alice`, so all 30 go to one
//! backend.

use std::collections::BTreeMap;

use grpc_compio::Request;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::resolver::StaticResolver;
use grpc_compio::client::{Channel, Endpoint};

use lb::NameRequest;
use lb::who_client::WhoClient;

#[allow(missing_docs)]
pub mod lb {
    grpc_compio::include_proto!("lb");
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = std::env::args()
        .nth(1)
        .unwrap_or_else(|| r#"[{"round_robin": {}}]"#.to_owned());
    let policy = Policy::from_json(&config)?;
    println!("policy: {policy:?}");
    let backends = [50061, 50062, 50063].map(|port| ([127, 0, 0, 1], port).into());
    let channel = Channel::balanced(
        Endpoint::from_static("http://lb-backends"),
        StaticResolver::new(backends),
    )
    .policy(policy)
    .build();
    let client = WhoClient::new(channel);
    let mut took = BTreeMap::<String, usize>::new();
    for _ in 0..30 {
        let mut request = Request::new(NameRequest {});
        request.metadata_mut().insert("x-user", "alice".parse()?);
        let reply = client.name(request).await?.into_inner();
        *took.entry(reply.backend).or_default() += 1;
    }
    for (backend, calls) in took {
        println!("{backend}: {calls} calls");
    }
    Ok(())
}
