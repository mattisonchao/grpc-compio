//! How a [`Builder`]'s settings reach a `prost-build` [`Config`], and the
//! bundled `protoc`.

use std::ffi::OsString;
use std::io;
use std::path::PathBuf;

use prost_build::Config;

use super::Builder;
use super::generator::Generator;

impl Builder {
    /// Copies the settings into `config` and, if any services are wanted,
    /// installs the service generator.
    pub(super) fn apply(&self, config: &mut Config) -> io::Result<()> {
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
pub(super) fn point_at_bundled_protoc(config: &mut Config) -> io::Result<()> {
    if std::env::var_os("PROTOC").is_some() {
        return Ok(());
    }
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path().map_err(io::Error::other)?);
    let mut include = OsString::from("--proto_path=");
    include.push(protoc_bin_vendored::include_path().map_err(io::Error::other)?);
    config.protoc_arg(include);
    Ok(())
}
