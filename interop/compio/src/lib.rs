//! Shared parts of grpc-compio's interop client and server: the generated
//! `grpc.testing` services and the command-line flags.

use std::collections::HashMap;

#[allow(missing_docs, clippy::all)]
pub mod pb {
    grpc_compio::include_proto!("grpc.testing");

    /// The encoded `FileDescriptorSet` of `grpc/testing/test.proto` and the
    /// files it imports, for reflection.
    pub const FILE_DESCRIPTOR_SET: &[u8] =
        include_bytes!(concat!(env!("OUT_DIR"), "/grpc_testing.bin"));
}

/// Flags in the `--name=value` form that gRPC's interop binaries take.
#[derive(Debug, Default)]
pub struct Flags(HashMap<String, String>);

impl Flags {
    /// Parses the process arguments. `--name` alone means `--name=true`.
    pub fn from_env() -> Result<Self, String> {
        let mut flags = HashMap::new();
        for arg in std::env::args().skip(1) {
            let Some(flag) = arg.strip_prefix("--") else {
                return Err(format!("unexpected argument {arg:?}"));
            };
            let (name, value) = flag.split_once('=').unwrap_or((flag, "true"));
            flags.insert(name.replace('-', "_"), value.to_string());
        }
        Ok(Flags(flags))
    }

    /// The flag's value, or `default`.
    pub fn str<'a>(&'a self, name: &str, default: &'a str) -> &'a str {
        self.0.get(name).map_or(default, String::as_str)
    }

    /// The flag parsed as a number, or `default`.
    pub fn num<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T, String> {
        match self.0.get(name) {
            None => Ok(default),
            Some(v) => v.parse().map_err(|_| format!("bad --{name}={v}")),
        }
    }

    /// The flag as a boolean, or `default`.
    pub fn bool(&self, name: &str, default: bool) -> bool {
        self.0
            .get(name)
            .map_or(default, |v| v == "true" || v == "1")
    }
}

/// A payload of `size` zero bytes, as the interop cases use.
pub fn payload(size: i32) -> pb::Payload {
    pb::Payload {
        r#type: pb::PayloadType::Compressable as i32,
        body: vec![0; size.max(0) as usize],
    }
}
