//! Runs the examples of the migrating-from-tonic skill: all of them, or
//! the ones named.
//!
//! ```text
//! cargo run -p skill-migrating-from-tonic
//! cargo run -p skill-migrating-from-tonic -- tls layers
//! ```

use skill_migrating_from_tonic::{health, layers, per_slot, reflection, streaming, tls};

#[compio::main]
async fn main() -> skill_migrating_from_tonic::Result {
    let mut names: Vec<String> = std::env::args().skip(1).collect();
    if names.is_empty() {
        names = [
            "streaming",
            "tls",
            "layers",
            "health",
            "reflection",
            "per_slot",
        ]
        .map(String::from)
        .to_vec();
    }
    for name in names {
        match name.as_str() {
            "streaming" => streaming::run().await?,
            "tls" => tls::run().await?,
            "layers" => layers::run().await?,
            "health" => health::run().await?,
            "reflection" => reflection::run().await?,
            "per_slot" | "per-slot" => per_slot::run().await?,
            other => return Err(format!("no example named {other}").into()),
        }
        println!("{name}: ok");
    }
    Ok(())
}
