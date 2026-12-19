//! Binary logs (gRFC A16): an entry of the `grpc.binarylog.v1` proto for
//! each event of the calls a filter picks.

mod filter;
pub mod pb;

pub use self::filter::{FILTER_ENV, Filter, FilterError, Limits};
