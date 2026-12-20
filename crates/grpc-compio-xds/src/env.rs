//! Experimental environment variables, read as gRPC C++ reads them
//! (`IsExperimentEnvVarEnabled`): unset means the default; `true`, `yes` or
//! `1` turn the feature on and `false`, `no` or `0` turn it off, in any case;
//! any other value turns it off, even when the default is on.

use std::ffi::OsStr;

/// Turns on gRFC A88's data error handling (off by default, as in C++).
pub(crate) const XDS_DATA_ERROR_HANDLING: &str = "GRPC_EXPERIMENTAL_XDS_DATA_ERROR_HANDLING";

/// Turns on gRFC A113's normalized endpoint weights for pick_first's weighted
/// shuffling (off by default, as in C++).
pub(crate) const PF_WEIGHTED_SHUFFLING: &str = "GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING";

/// Turns off gRFC A101's SNI fields when false (on by default, as in C++).
pub(crate) const XDS_SNI: &str = "GRPC_EXPERIMENTAL_XDS_SNI";
/// Reads `call_creds` in bootstrap `xds_servers` entries (gRFC A97; off by
/// default, as in C++).
pub(crate) const XDS_BOOTSTRAP_CALL_CREDS: &str = "GRPC_EXPERIMENTAL_XDS_BOOTSTRAP_CALL_CREDS";
/// Sends the channel's host as SNI when no SNI applies, as before gRFC A101
/// (off by default, as in C++).
pub(crate) const USE_CHANNEL_AUTHORITY_IF_NO_SNI: &str =
    "GRPC_USE_CHANNEL_AUTHORITY_IF_NO_SNI_APPLICABLE";

/// Whether the experiment `name` is on.
pub(crate) fn enabled(name: &str, default: bool) -> bool {
    parse(std::env::var_os(name).as_deref(), default)
}

fn parse(value: Option<&OsStr>, default: bool) -> bool {
    let Some(value) = value else {
        return default;
    };
    value.to_str().is_some_and(|v| {
        v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("yes") || v == "1"
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_as_cpp_does() {
        let p = |v: Option<&str>, default| parse(v.map(OsStr::new), default);
        assert!(!p(None, false));
        assert!(p(None, true));
        for on in ["true", "TRUE", "Yes", "yes", "1"] {
            assert!(p(Some(on), false), "{on}");
        }
        for off in ["false", "No", "0", "", "on", "2", "truthy"] {
            assert!(!p(Some(off), true), "{off}");
        }
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            assert!(!parse(Some(OsStr::from_bytes(b"\xff")), true));
        }
        // Unset in tests.
        assert!(!enabled(XDS_DATA_ERROR_HANDLING, false));
    }
}
