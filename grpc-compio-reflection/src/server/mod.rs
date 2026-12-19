/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

// Adapted from tonic-reflection 0.14.11 `src/server/mod.rs` for grpc-compio:
// the builder and the descriptor index follow tonic-reflection; extensions
// and transitive dependencies are indexed too, as grpc-go does.

//! The reflection service and its builder.

use std::collections::{BTreeSet, HashMap};
use std::fmt::{Display, Formatter};
use std::sync::Arc;

use prost::encoding::{WireType, decode_key, decode_varint};
use prost::{DecodeError, Message};
use prost_types::{
    DescriptorProto, EnumDescriptorProto, FieldDescriptorProto, FileDescriptorProto,
    FileDescriptorSet,
};

mod version;

/// The `grpc.reflection.v1` service.
pub mod v1 {
    pub use super::version::v1::*;
}

/// The `grpc.reflection.v1alpha` service.
pub mod v1alpha {
    pub use super::version::v1alpha::*;
}

/// Builds a reflection service from the descriptors of the services served.
///
/// ```
/// use grpc_compio_reflection::server::Builder;
///
/// let reflection = Builder::configure()
///     .register_encoded_file_descriptor_set(grpc_compio_health::pb::FILE_DESCRIPTOR_SET)
///     .build()
///     .unwrap();
/// // On each core, add both to the server:
/// let v1 = reflection.v1();
/// let v1alpha = reflection.v1alpha();
/// ```
#[derive(Debug)]
pub struct Builder<'b> {
    file_descriptor_sets: Vec<FileDescriptorSet>,
    encoded_file_descriptor_sets: Vec<&'b [u8]>,
    include_reflection_service: bool,

    service_names: Vec<String>,
    use_all_service_names: bool,
}

impl<'b> Builder<'b> {
    /// A builder with no descriptors yet.
    pub fn configure() -> Self {
        Builder {
            file_descriptor_sets: Vec::new(),
            encoded_file_descriptor_sets: Vec::new(),
            include_reflection_service: true,

            service_names: Vec::new(),
            use_all_service_names: true,
        }
    }

    /// Registers a decoded `FileDescriptorSet`. Custom options it carried
    /// are lost in decoding; prefer
    /// [`register_encoded_file_descriptor_set`](Self::register_encoded_file_descriptor_set).
    pub fn register_file_descriptor_set(mut self, file_descriptor_set: FileDescriptorSet) -> Self {
        self.file_descriptor_sets.push(file_descriptor_set);
        self
    }

    /// Registers an encoded `FileDescriptorSet`, as
    /// `prost_build::Config::file_descriptor_set_path` writes it. Each file
    /// is served byte for byte, custom options included.
    pub fn register_encoded_file_descriptor_set(
        mut self,
        encoded_file_descriptor_set: &'b [u8],
    ) -> Self {
        self.encoded_file_descriptor_sets
            .push(encoded_file_descriptor_set);
        self
    }

    /// Whether the reflection service describes itself too. On by default.
    pub fn include_reflection_service(mut self, include: bool) -> Self {
        self.include_reflection_service = include;
        self
    }

    /// Lists only the named services, given in full (`package.Service`).
    /// Without a call, every service in the registered descriptors is
    /// listed.
    pub fn with_service_name(mut self, name: impl Into<String>) -> Self {
        self.use_all_service_names = false;
        self.service_names.push(name.into());
        self
    }

    /// Indexes the descriptors into a [`Reflection`], which makes the
    /// per-core services.
    pub fn build(self) -> Result<Reflection, Error> {
        let mut state = ReflectionServiceState::default();
        for encoded in self.encoded_file_descriptor_sets {
            state.register_encoded(encoded, self.use_all_service_names)?;
        }
        for fds in self.file_descriptor_sets {
            for fd in fds.file {
                let raw = fd.encode_to_vec();
                state.register_file(&fd, Arc::from(raw), self.use_all_service_names)?;
            }
        }
        if !self.use_all_service_names {
            state.service_names = self.service_names;
        }
        if self.include_reflection_service {
            state.register_encoded(crate::pb::v1::FILE_DESCRIPTOR_SET, false)?;
            state.register_encoded(crate::pb::v1alpha::FILE_DESCRIPTOR_SET, false)?;
        }
        Ok(Reflection {
            state: Arc::new(state),
            include_reflection_service: self.include_reflection_service,
        })
    }

    /// Builds a v1 reflection server for the current core.
    pub fn build_v1(self) -> Result<v1::ServerReflectionServer<v1::ReflectionService>, Error> {
        Ok(self.build()?.v1())
    }

    /// Builds a v1alpha reflection server for the current core.
    pub fn build_v1alpha(
        self,
    ) -> Result<v1alpha::ServerReflectionServer<v1alpha::ReflectionService>, Error> {
        Ok(self.build()?.v1alpha())
    }
}

/// The indexed descriptors, ready to serve.
///
/// `Send + Sync` and cheap to clone: build it once, then make each core's
/// servers with [`v1`](Self::v1) and [`v1alpha`](Self::v1alpha).
#[derive(Debug, Clone)]
pub struct Reflection {
    state: Arc<ReflectionServiceState>,
    include_reflection_service: bool,
}

impl Reflection {
    /// A v1 reflection server for the current core.
    pub fn v1(&self) -> v1::ServerReflectionServer<v1::ReflectionService> {
        v1::ServerReflectionServer::new(v1::ReflectionService::new(
            self.state.clone(),
            self.own_name(v1::SERVICE_NAME),
        ))
    }

    /// A v1alpha reflection server for the current core.
    pub fn v1alpha(&self) -> v1alpha::ServerReflectionServer<v1alpha::ReflectionService> {
        v1alpha::ServerReflectionServer::new(v1alpha::ReflectionService::new(
            self.state.clone(),
            self.own_name(v1alpha::SERVICE_NAME),
        ))
    }

    fn own_name(&self, name: &'static str) -> Option<&'static str> {
        self.include_reflection_service.then_some(name)
    }
}

/// A file, as served: its original bytes and the files it imports.
#[derive(Debug)]
struct File {
    raw: Arc<[u8]>,
    dependencies: Vec<String>,
}

#[derive(Debug, Default)]
pub(crate) struct ReflectionServiceState {
    service_names: Vec<String>,
    // The original, encoded bytes of each `FileDescriptorProto` are stored (and
    // served) verbatim rather than a decoded `prost_types::FileDescriptorProto`.
    // prost silently drops unknown fields on decode, so a decode/re-encode
    // round-trip strips custom options / extensions (e.g. `google.api.http`);
    // keeping the raw bytes preserves them for reflection consumers.
    files: HashMap<String, File>,
    /// The file that defines each symbol.
    symbols: HashMap<String, String>,
    /// The message types, by name, with their extension numbers.
    extensions: HashMap<String, BTreeSet<i32>>,
    /// The file that defines each extension, by extended type and number.
    extension_files: HashMap<(String, i32), String>,
}

/// What a request asks for, whatever the version.
pub(crate) enum Lookup<'a> {
    File(&'a str),
    Symbol(&'a str),
    Extension(&'a str, i32),
}

/// A failed lookup: the error the response reports.
pub(crate) struct NotFound(pub(crate) String);

impl ReflectionServiceState {
    fn register_encoded(
        &mut self,
        encoded: &[u8],
        use_all_service_names: bool,
    ) -> Result<(), Error> {
        // Each encoded set is split into its per-file byte ranges without
        // decoding the inner message, so the original bytes (including custom
        // options such as `google.api.http`) are retained and served unchanged.
        for raw in split_file_descriptor_set(encoded)? {
            let fd = FileDescriptorProto::decode(raw.as_slice())?;
            self.register_file(&fd, Arc::from(raw), use_all_service_names)?;
        }
        Ok(())
    }

    fn register_file(
        &mut self,
        fd: &FileDescriptorProto,
        raw: Arc<[u8]>,
        use_all_service_names: bool,
    ) -> Result<(), Error> {
        let name = match fd.name.clone() {
            None => {
                return Err(Error::InvalidFileDescriptorSet("missing name".to_string()));
            }
            Some(n) => n,
        };

        // First registration for a file name wins; later duplicates are ignored.
        // Encoded sets are registered before the re-encoded ones, so a file
        // present in both keeps its original bytes.
        if self.files.contains_key(&name) {
            return Ok(());
        }

        self.files.insert(
            name.clone(),
            File {
                raw,
                dependencies: fd.dependency.clone(),
            },
        );
        self.process_file(fd, &name, use_all_service_names)
    }

    fn process_file(
        &mut self,
        fd: &FileDescriptorProto,
        file: &str,
        use_all_service_names: bool,
    ) -> Result<(), Error> {
        let prefix = &fd.package.clone().unwrap_or_default();

        for msg in &fd.message_type {
            self.process_message(file, prefix, msg)?;
        }

        for en in &fd.enum_type {
            self.process_enum(file, prefix, en)?;
        }

        for ext in &fd.extension {
            self.process_extension(file, prefix, ext)?;
        }

        for service in &fd.service {
            let service_name = extract_name(prefix, "service", service.name.as_ref())?;
            if use_all_service_names {
                self.service_names.push(service_name.clone());
            }
            self.symbols.insert(service_name.clone(), file.to_owned());

            for method in &service.method {
                let method_name = extract_name(&service_name, "method", method.name.as_ref())?;
                self.symbols.insert(method_name, file.to_owned());
            }
        }

        Ok(())
    }

    fn process_message(
        &mut self,
        file: &str,
        prefix: &str,
        msg: &DescriptorProto,
    ) -> Result<(), Error> {
        let message_name = extract_name(prefix, "message", msg.name.as_ref())?;
        self.symbols.insert(message_name.clone(), file.to_owned());
        self.extensions.entry(message_name.clone()).or_default();

        for nested in &msg.nested_type {
            self.process_message(file, &message_name, nested)?;
        }

        for en in &msg.enum_type {
            self.process_enum(file, &message_name, en)?;
        }

        for field in &msg.field {
            self.process_field(file, &message_name, field)?;
        }

        for ext in &msg.extension {
            self.process_extension(file, &message_name, ext)?;
        }

        for oneof in &msg.oneof_decl {
            let oneof_name = extract_name(&message_name, "oneof", oneof.name.as_ref())?;
            self.symbols.insert(oneof_name, file.to_owned());
        }

        Ok(())
    }

    fn process_enum(
        &mut self,
        file: &str,
        prefix: &str,
        en: &EnumDescriptorProto,
    ) -> Result<(), Error> {
        let enum_name = extract_name(prefix, "enum", en.name.as_ref())?;
        self.symbols.insert(enum_name.clone(), file.to_owned());

        for value in &en.value {
            // Enum values are scoped like the enum itself, as in protobuf.
            let value_name = extract_name(&enum_name, "enum value", value.name.as_ref())?;
            self.symbols.insert(value_name, file.to_owned());
        }

        Ok(())
    }

    fn process_field(
        &mut self,
        file: &str,
        prefix: &str,
        field: &FieldDescriptorProto,
    ) -> Result<(), Error> {
        let field_name = extract_name(prefix, "field", field.name.as_ref())?;
        self.symbols.insert(field_name, file.to_owned());
        Ok(())
    }

    fn process_extension(
        &mut self,
        file: &str,
        prefix: &str,
        ext: &FieldDescriptorProto,
    ) -> Result<(), Error> {
        let name = extract_name(prefix, "extension", ext.name.as_ref())?;
        self.symbols.insert(name, file.to_owned());
        let (Some(extendee), Some(number)) = (ext.extendee.as_ref(), ext.number) else {
            return Err(Error::InvalidFileDescriptorSet(
                "extension without extendee or number".to_string(),
            ));
        };
        let extendee = extendee.trim_start_matches('.').to_owned();
        self.extensions
            .entry(extendee.clone())
            .or_default()
            .insert(number);
        self.extension_files
            .insert((extendee, number), file.to_owned());
        Ok(())
    }

    pub(crate) fn list_services(&self) -> &[String] {
        &self.service_names
    }

    /// The file a lookup names.
    fn find(&self, lookup: Lookup<'_>) -> Result<&str, NotFound> {
        match lookup {
            Lookup::File(name) => self
                .files
                .get_key_value(name)
                .map(|(name, _)| name.as_str())
                .ok_or_else(|| NotFound(format!("file '{name}' not found"))),
            Lookup::Symbol(symbol) => self
                .symbols
                .get(symbol)
                .map(String::as_str)
                .ok_or_else(|| NotFound(format!("symbol '{symbol}' not found"))),
            Lookup::Extension(extendee, number) => self
                .extension_files
                .get(&(extendee.to_owned(), number))
                .map(String::as_str)
                .ok_or_else(|| NotFound(format!("extension {number} of '{extendee}' not found"))),
        }
    }

    /// The file a lookup names, then each file it imports, directly or not,
    /// skipping the files in `sent` (the ones this stream has already
    /// sent), which it then adds to.
    pub(crate) fn file_with_dependencies(
        &self,
        lookup: Lookup<'_>,
        sent: &mut BTreeSet<String>,
    ) -> Result<Vec<Vec<u8>>, NotFound> {
        let first = self.find(lookup)?;
        let mut out = Vec::new();
        let mut pending = vec![first];
        let mut first_file = true;
        while let Some(name) = pending.pop() {
            // The file asked for is always sent, even if sent before.
            if !first_file && sent.contains(name) {
                continue;
            }
            first_file = false;
            let Some(file) = self.files.get(name) else {
                // An import that wasn't registered: the client asks for it
                // by name if it needs it.
                continue;
            };
            sent.insert(name.to_owned());
            out.push(file.raw.to_vec());
            pending.extend(file.dependencies.iter().rev().map(String::as_str));
        }
        Ok(out)
    }

    /// The extension numbers of message type `name`.
    pub(crate) fn extension_numbers(&self, name: &str) -> Result<Vec<i32>, NotFound> {
        self.extensions
            .get(name)
            .map(|numbers| numbers.iter().copied().collect())
            .ok_or_else(|| NotFound(format!("type '{name}' not found")))
    }
}

/// Splits an encoded `FileDescriptorSet` into the raw, unmodified bytes of each
/// contained `FileDescriptorProto` (wire field 1), without decoding the inner
/// messages.
///
/// Serving these original bytes preserves custom options / extensions (e.g.
/// `google.api.http`) that prost silently drops when a `FileDescriptorProto` is
/// decoded and re-encoded.
fn split_file_descriptor_set(mut buf: &[u8]) -> Result<Vec<Vec<u8>>, Error> {
    // Field number of `repeated FileDescriptorProto file = 1;`.
    const FILE_FIELD_TAG: u32 = 1;

    let truncated = || {
        Error::InvalidFileDescriptorSet("unexpected end of FileDescriptorSet buffer".to_string())
    };

    let mut files = Vec::new();
    while !buf.is_empty() {
        let (tag, wire_type) = decode_key(&mut buf)?;
        match wire_type {
            WireType::LengthDelimited => {
                let len = decode_varint(&mut buf)? as usize;
                if len > buf.len() {
                    return Err(truncated());
                }
                let (field, rest) = buf.split_at(len);
                if tag == FILE_FIELD_TAG {
                    files.push(field.to_vec());
                }
                buf = rest;
            }
            WireType::Varint => {
                decode_varint(&mut buf)?;
            }
            WireType::ThirtyTwoBit => {
                if buf.len() < 4 {
                    return Err(truncated());
                }
                buf = &buf[4..];
            }
            WireType::SixtyFourBit => {
                if buf.len() < 8 {
                    return Err(truncated());
                }
                buf = &buf[8..];
            }
            WireType::StartGroup | WireType::EndGroup => {
                return Err(Error::InvalidFileDescriptorSet(
                    "unexpected group wire type in FileDescriptorSet".to_string(),
                ));
            }
        }
    }

    Ok(files)
}

fn extract_name(
    prefix: &str,
    name_type: &str,
    maybe_name: Option<&String>,
) -> Result<String, Error> {
    match maybe_name {
        None => Err(Error::InvalidFileDescriptorSet(format!(
            "missing {name_type} name"
        ))),
        Some(name) => {
            if prefix.is_empty() {
                Ok(name.to_string())
            } else {
                Ok(format!("{prefix}.{name}"))
            }
        }
    }
}

/// An error building a reflection service.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// An encoded `FileDescriptorSet` failed to decode.
    DecodeError(prost::DecodeError),
    /// A `FileDescriptorProto` is missing something it needs.
    InvalidFileDescriptorSet(String),
}

impl From<DecodeError> for Error {
    fn from(e: DecodeError) -> Self {
        Error::DecodeError(e)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::DecodeError(e) => Some(e),
            Error::InvalidFileDescriptorSet(_) => None,
        }
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::DecodeError(_) => f.write_str("error decoding FileDescriptorSet from buffer"),
            Error::InvalidFileDescriptorSet(s) => {
                write!(f, "invalid FileDescriptorSet - {s}")
            }
        }
    }
}
