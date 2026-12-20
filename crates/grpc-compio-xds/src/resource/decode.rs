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
