//! Reads services out of `.proto` files with `prost-build` and generates
//! their clients and servers.

use std::collections::HashSet;
use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};

use proc_macro2::TokenStream;
use prost_build::Config;
use quote::quote;

use crate::{Attributes, CodeGenBuilder};

#[cfg(test)]
mod tests;

/// The codec the generated code uses unless [`Builder::codec_path`] names
/// another.
const PROST_CODEC: &str = "grpc_compio::codec::ProstCodec";

/// The Rust types, other than paths, that `prost-build` may give as a
/// message type. `()` stands for `google.protobuf.Empty`.
const UNIT_ONLY: &[&str] = &["()"];

/// Like [`UNIT_ONLY`], plus the primitives the wrapper well-known types map
/// to when [`Builder::with_extended_rust_types`] is on.
const WITH_PRIMITIVES: &[&str] = &["()", "bool", "i32", "i64", "u32", "u64", "f32", "f64"];

/// Starts a [`Builder`] with the default settings.
///
/// Use [`compile_protos`] when the defaults are enough.
pub fn configure() -> Builder {
    Builder {
        build_client: true,
        build_server: true,
        build_transport: true,
        emit_package: true,
        generate_default_stubs: false,
        use_rc_self: false,
        compile_well_known_types: false,
        with_extended_rust_types: false,
        proto_path: "super".to_owned(),
        codec_path: PROST_CODEC.to_owned(),
        server_attributes: Attributes::default(),
        client_attributes: Attributes::default(),
        disable_comments: HashSet::new(),
        out_dir: None,
        emit_rerun_if_changed: std::env::var_os("CARGO").is_some(),
        file_descriptor_set_path: None,
        skip_protoc_run: false,
        include_file: None,
        extern_paths: Vec::new(),
        field_attributes: Vec::new(),
        message_attributes: Vec::new(),
        enum_attributes: Vec::new(),
        type_attributes: Vec::new(),
        boxed: Vec::new(),
        btree_map: Vec::new(),
        bytes: Vec::new(),
        skip_debug: HashSet::new(),
        protoc_args: Vec::new(),
    }
}

/// Generates code for one `.proto` file with the default settings.
///
/// The file's directory is the only include directory. Use [`configure`]
/// for anything else.
pub fn compile_protos(proto: impl AsRef<Path>) -> io::Result<()> {
    let proto = proto.as_ref();
    let dir = proto.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has no parent directory", proto.display()),
        )
    })?;
    configure().compile_protos(&[proto], &[dir])
}

/// Generates code for an already parsed [`FileDescriptorSet`] with the
/// default settings. Use [`configure`] for anything else.
///
/// [`FileDescriptorSet`]: prost_types::FileDescriptorSet
pub fn compile_fds(fds: prost_types::FileDescriptorSet) -> io::Result<()> {
    configure().compile_fds(fds)
}

/// Settings for generating code from `.proto` files.
///
/// Made by [`configure`]. Settings that say they are passed to
/// `prost-build` change the generated messages; the rest change the
/// generated services.
#[derive(Debug, Clone)]
pub struct Builder {
    // Service generation.
    build_client: bool,
    build_server: bool,
    build_transport: bool,
    emit_package: bool,
    generate_default_stubs: bool,
    use_rc_self: bool,
    compile_well_known_types: bool,
    with_extended_rust_types: bool,
    proto_path: String,
    codec_path: String,
    server_attributes: Attributes,
    client_attributes: Attributes,
    disable_comments: HashSet<String>,
    // Where things go and when Cargo reruns the build.
    out_dir: Option<PathBuf>,
    emit_rerun_if_changed: bool,
    file_descriptor_set_path: Option<PathBuf>,
    skip_protoc_run: bool,
    include_file: Option<PathBuf>,
    // Passed to `prost-build`.
    extern_paths: Vec<(String, String)>,
    field_attributes: Vec<(String, String)>,
    message_attributes: Vec<(String, String)>,
    enum_attributes: Vec<(String, String)>,
    type_attributes: Vec<(String, String)>,
    boxed: Vec<String>,
    btree_map: Vec<String>,
    bytes: Vec<String>,
    skip_debug: HashSet<String>,
    protoc_args: Vec<OsString>,
}

/// Pushes `(path, value)` onto a list of pairs.
fn push_pair(list: &mut Vec<(String, String)>, path: impl AsRef<str>, value: impl AsRef<str>) {
    list.push((path.as_ref().to_owned(), value.as_ref().to_owned()));
}

impl Builder {
    /// Whether to generate clients. On by default.
    pub fn build_client(mut self, enable: bool) -> Self {
        self.build_client = enable;
        self
    }

    /// Whether to generate servers. On by default.
    pub fn build_server(mut self, enable: bool) -> Self {
        self.build_server = enable;
        self
    }

    /// Whether clients get a `connect` function that opens a
    /// `grpc_compio::client::Channel`. On by default.
    pub fn build_transport(mut self, enable: bool) -> Self {
        self.build_transport = enable;
        self
    }

    /// The directory the generated files are written to. Defaults to the
    /// `OUT_DIR` Cargo gives build scripts.
    pub fn out_dir(mut self, out_dir: impl AsRef<Path>) -> Self {
        self.out_dir = Some(out_dir.as_ref().to_owned());
        self
    }

    /// Uses Rust types that exist elsewhere for a proto package or type
    /// instead of generating them, as in
    /// `.extern_path(".google.type", "::google_types")`. Both paths are
    /// absolute. Passed to `prost-build`.
    pub fn extern_path(mut self, proto_path: impl AsRef<str>, rust_path: impl AsRef<str>) -> Self {
        push_pair(&mut self.extern_paths, proto_path, rust_path);
        self
    }

    /// Adds an attribute to the matching message fields. Passed to
    /// `prost-build`.
    pub fn field_attribute<P: AsRef<str>, A: AsRef<str>>(mut self, path: P, attribute: A) -> Self {
        push_pair(&mut self.field_attributes, path, attribute);
        self
    }

    /// Adds an attribute to the matching messages. Passed to
    /// `prost-build`.
    pub fn message_attribute<P: AsRef<str>, A: AsRef<str>>(
        mut self,
        path: P,
        attribute: A,
    ) -> Self {
        push_pair(&mut self.message_attributes, path, attribute);
        self
    }

    /// Adds an attribute to the matching enums and `oneof`s. Passed to
    /// `prost-build`.
    pub fn enum_attribute<P: AsRef<str>, A: AsRef<str>>(mut self, path: P, attribute: A) -> Self {
        push_pair(&mut self.enum_attributes, path, attribute);
        self
    }

    /// Adds an attribute to the matching messages, enums and `oneof`s.
    /// Passed to `prost-build`.
    pub fn type_attribute<P: AsRef<str>, A: AsRef<str>>(mut self, path: P, attribute: A) -> Self {
        push_pair(&mut self.type_attributes, path, attribute);
        self
    }

    /// Puts the matching fields in a `Box`. Passed to `prost-build`.
    pub fn boxed<P: AsRef<str>>(mut self, path: P) -> Self {
        self.boxed.push(path.as_ref().to_owned());
        self
    }

    /// Generates the matching map fields as `BTreeMap` rather than
    /// `HashMap`. Passed to `prost-build`.
    pub fn btree_map<P: AsRef<str>>(mut self, path: P) -> Self {
        self.btree_map.push(path.as_ref().to_owned());
        self
    }

    /// Generates the matching `bytes` fields as `bytes::Bytes` rather than
    /// `Vec<u8>`. Passed to `prost-build`.
    pub fn bytes<P: AsRef<str>>(mut self, path: P) -> Self {
        self.bytes.push(path.as_ref().to_owned());
        self
    }

    /// Adds an attribute to the server modules of the matching packages.
    pub fn server_mod_attribute<P: AsRef<str>, A: AsRef<str>>(
        mut self,
        path: P,
        attribute: A,
    ) -> Self {
        self.server_attributes
            .push_mod(path.as_ref(), attribute.as_ref());
        self
    }

    /// Adds an attribute to the server types of the matching services.
    pub fn server_attribute<P: AsRef<str>, A: AsRef<str>>(mut self, path: P, attribute: A) -> Self {
        self.server_attributes
            .push_struct(path.as_ref(), attribute.as_ref());
        self
    }

    /// Adds an attribute to the client modules of the matching packages.
    pub fn client_mod_attribute<P: AsRef<str>, A: AsRef<str>>(
        mut self,
        path: P,
        attribute: A,
    ) -> Self {
        self.client_attributes
            .push_mod(path.as_ref(), attribute.as_ref());
        self
    }

    /// Adds an attribute to the client types of the matching services.
    pub fn client_attribute<P: AsRef<str>, A: AsRef<str>>(mut self, path: P, attribute: A) -> Self {
        self.client_attributes
            .push_struct(path.as_ref(), attribute.as_ref());
        self
    }

    /// Adds an attribute to the service traits of the matching services.
    pub fn trait_attribute<P: AsRef<str>, A: AsRef<str>>(mut self, path: P, attribute: A) -> Self {
        self.server_attributes
            .push_trait(path.as_ref(), attribute.as_ref());
        self
    }

    /// The Rust path, seen from a generated client or server module, under
    /// which the generated message types live. Defaults to `super`.
    ///
    /// Change it when the messages are generated somewhere else, for
    /// example by another crate: with `.proto_path("::shared_types")` a
    /// message `pkg.Ping` is referred to as `::shared_types::pkg::Ping`.
    /// Combine it with [`extern_path`](Self::extern_path) so `prost-build`
    /// doesn't generate the messages again.
    pub fn proto_path(mut self, proto_path: impl AsRef<str>) -> Self {
        self.proto_path = proto_path.as_ref().to_owned();
        self
    }

    /// Whether the well-known types (`google.protobuf.*`) are generated
    /// from their `.proto` files rather than taken from `prost-types`. Off
    /// by default, in which case the crate that includes the generated code
    /// depends on `prost-types`. Passed to `prost-build` as well.
    pub fn compile_well_known_types(mut self, enable: bool) -> Self {
        self.compile_well_known_types = enable;
        self
    }

    /// Accepts the Rust primitives `bool`, `i32`, `i64`, `u32`, `u64`, `f32`
    /// and `f64` as request and response types, for services that take or
    /// return the wrapper well-known types. Off by default.
    pub fn extended_rust_types(mut self, enable: bool) -> Self {
        self.with_extended_rust_types = enable;
        self
    }

    /// Whether the proto package is part of the services' gRPC names and
    /// method paths, as in `/helloworld.Greeter/SayHello`. On by default.
    pub fn emit_package(mut self, enable: bool) -> Self {
        self.emit_package = enable;
        self
    }

    /// Also writes the encoded `FileDescriptorSet` of the compiled files to
    /// `path`, for example to serve reflection. Passed to `prost-build`.
    pub fn file_descriptor_set_path(mut self, path: impl AsRef<Path>) -> Self {
        self.file_descriptor_set_path = Some(path.as_ref().to_owned());
        self
    }

    /// Doesn't run `protoc`, and reads the descriptors from the file given
    /// to [`file_descriptor_set_path`](Self::file_descriptor_set_path)
    /// instead. Passed to `prost-build`.
    pub fn skip_protoc_run(mut self) -> Self {
        self.skip_protoc_run = true;
        self
    }

    /// Passes one more argument to `protoc`.
    pub fn protoc_arg<A: AsRef<str>>(mut self, arg: A) -> Self {
        self.protoc_args.push(OsString::from(arg.as_ref()));
        self
    }

    /// Also writes a file, at `path` under the output directory, that
    /// `include!`s every generated file in nested modules. Passed to
    /// `prost-build`.
    pub fn include_file(mut self, path: impl AsRef<Path>) -> Self {
        self.include_file = Some(path.as_ref().to_owned());
        self
    }

    /// Whether to tell Cargo to rerun the build script when one of the
    /// `.proto` files or include directories changes. On by default when
    /// run by Cargo.
    pub fn emit_rerun_if_changed(mut self, enable: bool) -> Self {
        self.emit_rerun_if_changed = enable;
        self
    }

    /// Leaves the proto comments of the given services and methods, by full
    /// gRPC name such as `pkg.Service` or `pkg.Service.Method`, out of the
    /// generated docs.
    pub fn disable_comments<I, S>(mut self, path: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let names = path.into_iter().map(|s| s.as_ref().to_owned());
        self.disable_comments.extend(names);
        self
    }

    /// Gives every method of the service traits a default body that fails
    /// with `Unimplemented`, so implementations only write the methods they
    /// serve. Methods with streaming responses then return
    /// `grpc_compio::codegen::BoxStream<grpc_compio::codec::Outgoing<Resp>>`,
    /// so each message can carry its `WriteOptions`, and the traits have no
    /// associated stream types; `grpc_compio::codegen::box_stream` boxes a
    /// stream of plain messages, messages with options, or both. Off by
    /// default.
    pub fn generate_default_stubs(mut self, enable: bool) -> Self {
        self.generate_default_stubs = enable;
        self
    }

    /// Has the methods of the service traits take `self: Rc<Self>` instead
    /// of `&self`, so a handler can keep its service past the call, as in a
    /// task it spawns. tonic's `use_arc_self`: handlers here run on one core
    /// and need no `Send`, so the server shares the implementation through
    /// an `Rc`. Off by default.
    #[doc(alias = "use_arc_self")]
    pub fn use_rc_self(mut self, enable: bool) -> Self {
        self.use_rc_self = enable;
        self
    }

    /// The codec type the generated code uses, by path. Defaults to
    /// `grpc_compio::codec::ProstCodec`.
    ///
    /// The codec is made with `Default::default()`, with its message type
    /// parameters left to inference.
    pub fn codec_path(mut self, path: impl AsRef<str>) -> Self {
        self.codec_path = path.as_ref().to_owned();
        self
    }

    /// Leaves the derived `Debug` off the matching messages so the crate
    /// can implement it by hand. Passed to `prost-build`.
    pub fn skip_debug<I, S>(mut self, paths: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let paths = paths.into_iter().map(|s| s.as_ref().to_owned());
        self.skip_debug.extend(paths);
        self
    }

    /// Runs `protoc` on `protos`, searching `includes` for imports, and
    /// generates the messages and services.
    pub fn compile_protos<P>(self, protos: &[P], includes: &[P]) -> io::Result<()>
    where
        P: AsRef<Path>,
    {
        self.compile_with_config(Config::new(), protos, includes)
    }

    /// Like [`compile_protos`](Self::compile_protos), starting from a
    /// `prost-build` [`Config`] the caller has already set up.
    ///
    /// [`disable_comments`](Self::disable_comments) only applies to
    /// services, so the config's own comment settings for messages stay as
    /// they are.
    pub fn compile_with_config<P>(
        self,
        mut config: Config,
        protos: &[P],
        includes: &[P],
    ) -> io::Result<()>
    where
        P: AsRef<Path>,
    {
        if self.emit_rerun_if_changed {
            for path in protos.iter().chain(includes) {
                println!("cargo:rerun-if-changed={}", path.as_ref().display());
            }
        }
        self.apply(&mut config)?;
        point_at_bundled_protoc(&mut config)?;
        config.compile_protos(protos, includes)
    }

    /// Generates the messages and services of an already parsed
    /// [`FileDescriptorSet`](prost_types::FileDescriptorSet). No `protoc`
    /// is run.
    pub fn compile_fds(self, fds: prost_types::FileDescriptorSet) -> io::Result<()> {
        self.compile_fds_with_config(fds, Config::new())
    }

    /// Like [`compile_fds`](Self::compile_fds), starting from a
    /// `prost-build` [`Config`] the caller has already set up.
    pub fn compile_fds_with_config(
        self,
        fds: prost_types::FileDescriptorSet,
        mut config: Config,
    ) -> io::Result<()> {
        self.apply(&mut config)?;
        config.compile_fds(fds)
    }

    /// The service generator for these settings, for callers that drive
    /// `prost-build` themselves through `Config::service_generator`.
    pub fn service_generator(self) -> Box<dyn prost_build::ServiceGenerator> {
        Box::new(Generator::from(&self))
    }

    /// Copies the settings into `config` and, if any services are wanted,
    /// installs the service generator.
    fn apply(&self, config: &mut Config) -> io::Result<()> {
        let out_dir = match &self.out_dir {
            Some(dir) => dir.clone(),
            None => std::env::var_os("OUT_DIR").map(PathBuf::from).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "no output directory: OUT_DIR is unset outside a build script, so call `out_dir`",
                )
            })?,
        };
        config.out_dir(out_dir);

        for (proto, rust) in &self.extern_paths {
            config.extern_path(proto, rust);
        }
        for (path, attr) in &self.field_attributes {
            config.field_attribute(path, attr);
        }
        for (path, attr) in &self.message_attributes {
            config.message_attribute(path, attr);
        }
        for (path, attr) in &self.enum_attributes {
            config.enum_attribute(path, attr);
        }
        for (path, attr) in &self.type_attributes {
            config.type_attribute(path, attr);
        }
        for path in &self.boxed {
            config.boxed(path);
        }
        if !self.btree_map.is_empty() {
            config.btree_map(&self.btree_map);
        }
        if !self.bytes.is_empty() {
            config.bytes(&self.bytes);
        }
        if !self.skip_debug.is_empty() {
            config.skip_debug(&self.skip_debug);
        }
        if self.compile_well_known_types {
            config.compile_well_known_types();
        }
        for arg in &self.protoc_args {
            config.protoc_arg(arg);
        }
        if let Some(path) = &self.include_file {
            config.include_file(path);
        }
        if let Some(path) = &self.file_descriptor_set_path {
            config.file_descriptor_set_path(path);
        }
        if self.skip_protoc_run {
            config.skip_protoc_run();
        }
        if self.build_client || self.build_server {
            config.service_generator(Box::new(Generator::from(self)));
        }
        Ok(())
    }
}

/// Uses the `protoc` that ships with `protoc-bin-vendored`, and its copy
/// of the well-known `.proto` files, unless `PROTOC` names another one.
fn point_at_bundled_protoc(config: &mut Config) -> io::Result<()> {
    if std::env::var_os("PROTOC").is_some() {
        return Ok(());
    }
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path().map_err(io::Error::other)?);
    let mut include = OsString::from("--proto_path=");
    include.push(protoc_bin_vendored::include_path().map_err(io::Error::other)?);
    config.protoc_arg(include);
    Ok(())
}

/// The part of a [`Builder`] that `prost-build` calls back for every
/// service it finds.
#[derive(Debug)]
struct Generator {
    build_client: bool,
    build_server: bool,
    codegen: CodeGenBuilder,
    server_attributes: Attributes,
    client_attributes: Attributes,
    proto_path: String,
    types: TypeRules,
}

impl From<&Builder> for Generator {
    fn from(b: &Builder) -> Self {
        let mut codegen = CodeGenBuilder::new();
        codegen
            .emit_package(b.emit_package)
            .compile_well_known_types(b.compile_well_known_types)
            .build_transport(b.build_transport)
            .generate_default_stubs(b.generate_default_stubs)
            .use_rc_self(b.use_rc_self)
            .disable_comments(b.disable_comments.clone());
        Generator {
            build_client: b.build_client,
            build_server: b.build_server,
            codegen,
            server_attributes: b.server_attributes.clone(),
            client_attributes: b.client_attributes.clone(),
            proto_path: b.proto_path.clone(),
            types: TypeRules {
                codec_path: b.codec_path.clone(),
                primitives: if b.with_extended_rust_types {
                    WITH_PRIMITIVES
                } else {
                    UNIT_ONLY
                },
            },
        }
    }
}

impl prost_build::ServiceGenerator for Generator {
    fn generate(&mut self, service: prost_build::Service, buf: &mut String) {
        let service = ProstService::new(service, &self.types);
        let mut tokens = TokenStream::new();
        if self.build_server {
            self.codegen.attributes(self.server_attributes.clone());
            tokens.extend(self.codegen.generate_server(&service, &self.proto_path));
        }
        if self.build_client {
            self.codegen.attributes(self.client_attributes.clone());
            tokens.extend(self.codegen.generate_client(&service, &self.proto_path));
        }
        if tokens.is_empty() {
            return;
        }
        let file = syn::parse2(tokens).expect("generated service code is valid Rust");
        buf.push_str(&prettyplease::unparse(&file));
    }
}

/// How a `prost-build` method's message types and codec are turned into
/// Rust.
#[derive(Debug, Clone)]
struct TypeRules {
    codec_path: String,
    /// Non-path Rust types that are used as they are.
    primitives: &'static [&'static str],
}

impl TypeRules {
    /// The Rust type for a message type as `prost-build` reports it.
    ///
    /// In order: well-known types come from `prost-types` (with `Empty` as
    /// `()` and `StringValue` as `String`) unless they are compiled too;
    /// allowed primitives and absolute paths (`::…`, `crate::…`) are used
    /// as they are; anything else is a dotted name under `proto_path`.
    fn resolve(&self, ty: &str, proto_path: &str, compile_well_known_types: bool) -> TokenStream {
        if !compile_well_known_types && let Some(name) = ty.strip_prefix(".google.protobuf.") {
            return match name {
                "Empty" => quote!(()),
                "StringValue" => quote!(::prost::alloc::string::String),
                _ => parse_type(&format!("::prost_types::{name}")),
            };
        }
        if self.primitives.contains(&ty) || ty.starts_with("::") || ty.starts_with("crate::") {
            return parse_type(ty);
        }
        let relative = ty.trim_start_matches('.').replace('.', "::");
        parse_type(&format!("{proto_path}::{relative}"))
    }
}

fn parse_type(text: &str) -> TokenStream {
    text.parse()
        .unwrap_or_else(|e| panic!("`{text}` is not a Rust type: {e}"))
}

/// A `prost-build` service with its methods wrapped for
/// [`crate::Service`].
struct ProstService {
    inner: prost_build::Service,
    methods: Vec<ProstMethod>,
}

impl ProstService {
    fn new(mut inner: prost_build::Service, types: &TypeRules) -> Self {
        let methods = std::mem::take(&mut inner.methods)
            .into_iter()
            .map(|inner| ProstMethod {
                inner,
                types: types.clone(),
            })
            .collect();
        ProstService { inner, methods }
    }
}

impl crate::Service for ProstService {
    type Comment = String;
    type Method = ProstMethod;

    fn name(&self) -> &str {
        &self.inner.name
    }

    fn package(&self) -> &str {
        &self.inner.package
    }

    fn identifier(&self) -> &str {
        &self.inner.proto_name
    }

    fn methods(&self) -> &[ProstMethod] {
        &self.methods
    }

    fn comment(&self) -> &[String] {
        &self.inner.comments.leading
    }
}

/// A `prost-build` method together with the rules for its types.
struct ProstMethod {
    inner: prost_build::Method,
    types: TypeRules,
}

impl crate::Method for ProstMethod {
    type Comment = String;

    fn name(&self) -> &str {
        &self.inner.name
    }

    fn identifier(&self) -> &str {
        &self.inner.proto_name
    }

    fn codec_path(&self) -> &str {
        &self.types.codec_path
    }

    fn client_streaming(&self) -> bool {
        self.inner.client_streaming
    }

    fn server_streaming(&self) -> bool {
        self.inner.server_streaming
    }

    fn comment(&self) -> &[String] {
        &self.inner.comments.leading
    }

    fn deprecated(&self) -> bool {
        self.inner.options.deprecated()
    }

    fn idempotent(&self) -> bool {
        use prost_types::method_options::IdempotencyLevel;
        matches!(
            self.inner.options.idempotency_level(),
            IdempotencyLevel::NoSideEffects | IdempotencyLevel::Idempotent
        )
    }

    fn request_response_name(
        &self,
        proto_path: &str,
        compile_well_known_types: bool,
    ) -> (TokenStream, TokenStream) {
        let resolve = |ty: &str| self.types.resolve(ty, proto_path, compile_well_known_types);
        (
            resolve(&self.inner.input_type),
            resolve(&self.inner.output_type),
        )
    }
}
