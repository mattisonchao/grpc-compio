//! A few features for the route guide, from gRPC's example database
//! (`route_guide_db.json`, Apache-2.0).

use crate::routeguide::{Feature, Point};

const FEATURES: &[(i32, i32, &str)] = &[
    (
        407838351,
        -746143763,
        "Patriots Path, Mendham, NJ 07945, USA",
    ),
    (
        408122808,
        -743999179,
        "101 New Jersey 10, Whippany, NJ 07981, USA",
    ),
    (413628156, -749015468, "U.S. 6, Shohola, PA 18458, USA"),
    (
        419999544,
        -740371136,
        "5 Conners Road, Kingston, NY 12401, USA",
    ),
    (
        414008389,
        -743951297,
        "4090 Broadway, Kingston, NY 12401, USA",
    ),
    (
        419611318,
        -746524769,
        "4001 Tremley Point Road, Linden, NJ 07036, USA",
    ),
    (
        406109563,
        -742186778,
        "352 South Mountain Road, Wallkill, NY 12589, USA",
    ),
    (
        416802456,
        -742370183,
        "Bailey Turn Road, Harriman, NY 10926, USA",
    ),
    (
        412950425,
        -741077389,
        "193-199 Wawayanda Road, Hewitt, NJ 07421, USA",
    ),
    (
        412144655,
        -743949739,
        "406-496 Ward Avenue, Pine Bush, NY 12566, USA",
    ),
];

/// The features the server knows.
pub fn features() -> Vec<Feature> {
    FEATURES
        .iter()
        .map(|&(latitude, longitude, name)| Feature {
            name: name.to_string(),
            location: Some(Point {
                latitude,
                longitude,
            }),
        })
        .collect()
}
