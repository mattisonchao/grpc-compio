//! The route guide server on `[::1]:10000`: all four kinds of method.
//!
//! ```text
//! cargo run -p skill-streaming --bin routeguide-server
//! ```

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::Instant;

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::server::Server;
use grpc_compio::{Request, Response, Status};

use routeguide::route_guide_server::{RouteGuide, RouteGuideServer};
use routeguide::{Feature, Point, Rectangle, RouteNote, RouteSummary};

#[allow(missing_docs)]
pub mod routeguide {
    grpc_compio::include_proto!("routeguide");
}

mod data;

/// The route guide. Its notes live in an `Rc<RefCell<..>>`: the service
/// runs on one slot and needs no `Arc` or locks.
struct RouteGuideService {
    features: Vec<Feature>,
    notes: Rc<RefCell<HashMap<Point, Vec<RouteNote>>>>,
}

impl RouteGuide for RouteGuideService {
    async fn get_feature(&self, request: Request<Point>) -> Result<Response<Feature>, Status> {
        let point = request.into_inner();
        let feature = self
            .features
            .iter()
            .find(|f| f.location.as_ref() == Some(&point))
            .cloned()
            .unwrap_or(Feature {
                name: String::new(),
                location: Some(point),
            });
        Ok(Response::new(feature))
    }

    type ListFeaturesStream = stream::Iter<std::vec::IntoIter<Result<Feature, Status>>>;

    async fn list_features(
        &self,
        request: Request<Rectangle>,
    ) -> Result<Response<Self::ListFeaturesStream>, Status> {
        let rect = request.into_inner();
        let found: Vec<_> = self
            .features
            .iter()
            .filter(|f| f.location.as_ref().is_some_and(|p| in_range(p, &rect)))
            .cloned()
            .map(Ok)
            .collect();
        Ok(Response::new(stream::iter(found)))
    }

    async fn record_route(
        &self,
        request: Request<Streaming<Point>>,
    ) -> Result<Response<RouteSummary>, Status> {
        let mut points = request.into_inner();
        let start = Instant::now();
        let mut summary = RouteSummary::default();
        let mut last: Option<Point> = None;
        while let Some(point) = points.message().await? {
            summary.point_count += 1;
            if self
                .features
                .iter()
                .any(|f| f.location.as_ref() == Some(&point))
            {
                summary.feature_count += 1;
            }
            if let Some(last) = last {
                summary.distance += calc_distance(&last, &point);
            }
            last = Some(point);
        }
        summary.elapsed_time = start.elapsed().as_secs() as i32;
        Ok(Response::new(summary))
    }

    type RouteChatStream = LocalBoxStream<'static, Result<RouteNote, Status>>;

    async fn route_chat(
        &self,
        request: Request<Streaming<RouteNote>>,
    ) -> Result<Response<Self::RouteChatStream>, Status> {
        // The response stream outlives `&self`, so it takes its own handle
        // to the notes. For each note, it answers with the notes sent
        // earlier at the same location.
        let notes = self.notes.clone();
        let replies = request.into_inner().map(move |note| {
            let note = note?;
            let location = note.location.unwrap_or_default();
            let mut notes = notes.borrow_mut();
            let seen = notes.entry(location).or_default();
            let earlier = seen.clone();
            seen.push(note);
            Ok::<_, Status>(stream::iter(earlier.into_iter().map(Ok)))
        });
        let replies = replies.flat_map(|r| match r {
            Ok(earlier) => earlier.left_stream(),
            Err(status) => stream::once(async { Err(status) }).right_stream(),
        });
        Ok(Response::new(replies.boxed_local()))
    }
}

fn in_range(point: &Point, rect: &Rectangle) -> bool {
    let (lo, hi) = (rect.lo.unwrap_or_default(), rect.hi.unwrap_or_default());
    let (left, right) = (
        lo.longitude.min(hi.longitude),
        lo.longitude.max(hi.longitude),
    );
    let (bottom, top) = (lo.latitude.min(hi.latitude), lo.latitude.max(hi.latitude));
    (left..=right).contains(&point.longitude) && (bottom..=top).contains(&point.latitude)
}

/// The great-circle distance between two points, in metres (the haversine
/// formula).
fn calc_distance(p1: &Point, p2: &Point) -> i32 {
    const CORD_FACTOR: f64 = 1e7;
    const R: f64 = 6_371_000.0;
    let lat1 = p1.latitude as f64 / CORD_FACTOR;
    let lat2 = p2.latitude as f64 / CORD_FACTOR;
    let lng1 = p1.longitude as f64 / CORD_FACTOR;
    let lng2 = p2.longitude as f64 / CORD_FACTOR;
    let (lat_rad1, lat_rad2) = (lat1.to_radians(), lat2.to_radians());
    let delta_lat = (lat2 - lat1).to_radians();
    let delta_lng = (lng2 - lng1).to_radians();
    let a = (delta_lat / 2f64).sin() * (delta_lat / 2f64).sin()
        + lat_rad1.cos() * lat_rad2.cos() * (delta_lng / 2f64).sin() * (delta_lng / 2f64).sin();
    let c = 2f64 * a.sqrt().atan2((1f64 - a).sqrt());
    (R * c) as i32
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "[::1]:10000".parse()?;
    println!("RouteGuideServer listening on {addr}");
    let service = RouteGuideService {
        features: data::features(),
        notes: Rc::default(),
    };
    Server::builder()
        .listen(addr)
        .add_service(RouteGuideServer::new(service))
        .serve()
        .await?;
    Ok(())
}
