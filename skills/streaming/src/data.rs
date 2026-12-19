//! The features the example server knows about: made-up places scattered
//! over a box from 40.2°N to 41.9°N and 73.4°W to 74.9°W. Coordinates are
//! in degrees multiplied by 10^7, as `Point` expects.

use crate::routeguide::{Feature, Point};

/// (latitude, longitude, name)
const PLACES: &[(i32, i32, &str)] = &[
    (
        402_315_870,
        -741_906_420,
        "Saltmarsh boardwalk, east entrance",
    ),
    (404_872_113, -743_350_067, "Old quarry overlook"),
    (406_001_250, -748_220_904, "Footbridge over Mill Creek"),
    (407_444_019, -739_870_338, "Ferry pier 3"),
    (408_250_600, -745_512_771, "Orchard farm stand"),
    (409_730_485, -742_048_116, "Fire lookout, Hemlock Ridge"),
    (410_366_002, -747_691_350, "Covered bridge, County Road 12"),
    (411_118_904, -736_802_455, "Lighthouse museum"),
    (
        412_590_337,
        -744_177_200,
        "Picnic shelter by the reservoir dam",
    ),
    (
        413_402_778,
        -749_105_643,
        "Trailhead parking, Blue Blaze loop",
    ),
    (414_857_010, -740_633_918, "Granite steps to the summit"),
    (416_029_561, -738_460_207, "Railway water tower"),
    (417_715_394, -746_928_480, "Beaver pond observation deck"),
    (418_900_120, -734_512_066, "Stone chapel ruin"),
    // Places nobody has named yet.
    (405_500_000, -737_250_000, ""),
    (415_250_000, -742_750_000, ""),
];

/// Every feature, as the server serves them.
pub fn features() -> Vec<Feature> {
    PLACES
        .iter()
        .map(|&(latitude, longitude, name)| Feature {
            name: name.to_owned(),
            location: Some(Point {
                latitude,
                longitude,
            }),
        })
        .collect()
}
