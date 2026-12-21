use std::time::Duration;

use prost::Message;

use super::{VResult, ValidationError, bail};
use crate::pb;

/// The message name of a type URL: what follows the last `/`.
pub(crate) fn type_name(type_url: &str) -> &str {
    type_url.rsplit('/').next().unwrap_or(type_url)
}

/// The type name of an extension's config, looking through a `TypedStruct`
/// wrapper, and the config bytes when it is not wrapped.
pub(crate) fn extension_type(any: &prost_types::Any) -> VResult<(String, Option<&[u8]>)> {
    let name = type_name(&any.type_url);
    if name == "xds.type.v3.TypedStruct" {
        let ts = pb::xds::r#type::v3::TypedStruct::decode(&*any.value)
            .map_err(|e| ValidationError::new(format!("cannot decode TypedStruct: {e}")))?;
        return Ok((type_name(&ts.type_url).to_owned(), None));
    }
    if name == "udpa.type.v1.TypedStruct" {
        let ts = pb::udpa::r#type::v1::TypedStruct::decode(&*any.value)
            .map_err(|e| ValidationError::new(format!("cannot decode TypedStruct: {e}")))?;
        return Ok((type_name(&ts.type_url).to_owned(), None));
    }
    Ok((name.to_owned(), Some(&any.value)))
}

pub(crate) fn decode_msg<M: Message + Default>(bytes: &[u8], what: &str) -> VResult<M> {
    #[cfg(test)]
    record_fuzz_seed(bytes, what);
    M::decode(bytes).map_err(|e| ValidationError::new(format!("cannot decode {what}: {e}")))
}

/// A protobuf `Duration` as a std one. Negative or malformed durations are
/// rejected.
pub(crate) fn duration(d: &prost_types::Duration) -> VResult<Duration> {
    if d.seconds < 0 || d.nanos < 0 {
        bail!("negative duration {}s {}ns", d.seconds, d.nanos);
    }
    if d.seconds > 315_576_000_000 || d.nanos > 999_999_999 {
        bail!("duration out of range: {}s {}ns", d.seconds, d.nanos);
    }
    Ok(Duration::new(d.seconds as u64, d.nanos as u32))
}

/// A `FractionalPercent` as parts per million, capped at one million.
pub(crate) fn per_million(f: &pb::envoy::r#type::v3::FractionalPercent) -> VResult<u32> {
    use pb::envoy::r#type::v3::fractional_percent::DenominatorType;
    let scale = match DenominatorType::try_from(f.denominator) {
        Ok(DenominatorType::Hundred) => 10_000,
        Ok(DenominatorType::TenThousand) => 100,
        Ok(DenominatorType::Million) => 1,
        Err(_) => bail!("unknown denominator {}", f.denominator),
    };
    Ok(f.numerator.saturating_mul(scale).min(1_000_000))
}

/// Whether a `ConfigSource` points at the ADS stream or the server the
/// resource came from: the only sources gRPC follows.
pub(crate) fn check_config_source(
    cs: Option<&pb::envoy::config::core::v3::ConfigSource>,
) -> VResult<()> {
    use pb::envoy::config::core::v3::config_source::ConfigSourceSpecifier;
    match cs.and_then(|c| c.config_source_specifier.as_ref()) {
        Some(ConfigSourceSpecifier::Ads(_)) | Some(ConfigSourceSpecifier::Self_(_)) => Ok(()),
        Some(_) => bail!("ConfigSource is neither ads nor self"),
        None => bail!("ConfigSource is missing"),
    }
}

/// With `GRPC_COMPIO_FUZZ_SEEDS=<dir>` set, writes each top-level resource a
/// test decodes to `<dir>/xds_resource/`, in the `xds_resource` fuzz
/// target's input format (a byte naming the type, then the message), to seed
/// its corpus: `just fuzz-seeds`.
#[cfg(test)]
// coverage: unreachable (runs only under just fuzz-seeds (GRPC_COMPIO_FUZZ_SEEDS))
fn record_fuzz_seed(bytes: &[u8], what: &str) {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let Some(dir) = std::env::var_os("GRPC_COMPIO_FUZZ_SEEDS") else {
        return;
    };
    let types = [
        "Listener",
        "RouteConfiguration",
        "Cluster",
        "ClusterLoadAssignment",
    ];
    let Some(kind) = types.iter().position(|name| *name == what) else {
        return;
    };
    let mut input = vec![kind as u8];
    input.extend_from_slice(bytes);
    let mut hasher = DefaultHasher::new();
    input.hash(&mut hasher);
    let dir = std::path::Path::new(&dir).join("xds_resource");
    std::fs::create_dir_all(&dir).expect("create the seed directory");
    std::fs::write(dir.join(format!("{:016x}", hasher.finish())), input).expect("write a seed");
}

/// A protobuf `Struct` as a JSON object. A number that isn't finite
/// becomes `null`, as JSON has no such numbers.
pub(crate) fn struct_json(s: &prost_types::Struct) -> serde_json::Map<String, serde_json::Value> {
    s.fields
        .iter()
        .map(|(key, value)| (key.clone(), value_json(value)))
        .collect()
}

fn value_json(value: &prost_types::Value) -> serde_json::Value {
    use prost_types::value::Kind;
    use serde_json::Value as J;
    match &value.kind {
        None | Some(Kind::NullValue(_)) => J::Null,
        Some(Kind::NumberValue(n)) => serde_json::Number::from_f64(*n).map_or(J::Null, J::Number),
        Some(Kind::StringValue(s)) => J::String(s.clone()),
        Some(Kind::BoolValue(b)) => J::Bool(*b),
        Some(Kind::StructValue(s)) => J::Object(struct_json(s)),
        Some(Kind::ListValue(l)) => J::Array(l.values.iter().map(value_json).collect()),
    }
}
