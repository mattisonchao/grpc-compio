//! The route guide client: calls each method of the server on
//! `[::1]:10000`.
//!
//! ```text
//! cargo run -p examples --bin routeguide-client
//! ```

use futures_util::stream;
use grpc_compio::Request;

use routeguide::route_guide_client::RouteGuideClient;
use routeguide::{Point, Rectangle, RouteNote};

#[allow(missing_docs)]
pub mod routeguide {
    grpc_compio::include_proto!("routeguide");
}

fn point(latitude: i32, longitude: i32) -> Point {
    Point {
        latitude,
        longitude,
    }
}

fn note(latitude: i32, longitude: i32, message: &str) -> RouteNote {
    RouteNote {
        location: Some(point(latitude, longitude)),
        message: message.to_string(),
    }
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = RouteGuideClient::connect("http://[::1]:10000").await?;

    // Unary.
    let feature = client
        .get_feature(Request::new(point(409146138, -746188906)))
        .await?;
    println!("FEATURE = {:?}", feature.into_inner());

    // Server streaming.
    let rect = Rectangle {
        lo: Some(point(400000000, -750000000)),
        hi: Some(point(420000000, -730000000)),
    };
    let mut features = client.list_features(rect).await?.into_inner();
    while let Some(feature) = features.message().await? {
        println!("FEATURE = {feature:?}");
    }

    // Client streaming.
    let route = [
        point(407838351, -746143763),
        point(408122808, -743999179),
        point(413628156, -749015468),
    ];
    let summary = client.record_route(stream::iter(route)).await?;
    println!("SUMMARY = {:?}", summary.into_inner());

    // Bidirectional streaming.
    let notes = [
        note(0, 1, "first message"),
        note(0, 2, "second message"),
        note(0, 1, "third message"),
        note(0, 2, "fourth message"),
    ];
    let mut replies = client.route_chat(stream::iter(notes)).await?.into_inner();
    while let Some(note) = replies.message().await? {
        println!("NOTE = {note:?}");
    }
    Ok(())
}
