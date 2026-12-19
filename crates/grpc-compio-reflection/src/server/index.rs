//! The lookup tables a reflection service answers from.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;

use prost::Message;
use prost::encoding::{WireType, decode_key, decode_varint};
use prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorProto};

use super::Error;

/// One registered `.proto` file.
struct Entry {
    /// The file's `FileDescriptorProto` exactly as it was registered, so
    /// options prost doesn't model survive.
    bytes: Vec<u8>,
    imports: Vec<String>,
}

/// Everything known about the registered files.
#[derive(Default)]
pub(crate) struct Index {
    files: HashMap<String, Entry>,
    /// Fully qualified symbol name to the file that declares it.
    symbols: HashMap<String, String>,
    /// For each message type (and each type something extends): the
    /// extension field numbers and the file declaring each one.
    extensions: HashMap<String, BTreeMap<i32, String>>,
    /// What `ListServices` answers, minus the reflection service itself.
    services: Vec<String>,
}

impl fmt::Debug for Index {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Index")
            .field("files", &self.files.len())
            .field("symbols", &self.symbols.len())
            .field("services", &self.services)
            .finish()
    }
}

/// Why a lookup came back empty, in words for the client.
pub(crate) struct Missing(pub(crate) String);

impl Index {
    /// Registers every file in an encoded `FileDescriptorSet`, keeping each
    /// file's bytes as they are.
    pub(crate) fn add_encoded_set(&mut self, set: &[u8], list_services: bool) -> Result<(), Error> {
        for bytes in files_of_encoded_set(set)? {
            let file = FileDescriptorProto::decode(bytes.as_slice())?;
            self.add_file(&file, bytes, list_services)?;
        }
        Ok(())
    }

    /// Registers `file`, whose encoding is `bytes`. A file whose name is
    /// already registered is skipped. With `list_services`, the file's
    /// services are added to the `ListServices` answer.
    pub(crate) fn add_file(
        &mut self,
        file: &FileDescriptorProto,
        bytes: Vec<u8>,
        list_services: bool,
    ) -> Result<(), Error> {
        let name = file
            .name
            .as_deref()
            .ok_or_else(|| invalid("a file has no name"))?;
        if self.files.contains_key(name) {
            return Ok(());
        }
        self.files.insert(
            name.to_owned(),
            Entry {
                bytes,
                imports: file.dependency.clone(),
            },
        );

        let mut walk = Walk {
            index: self,
            file: name,
        };
        let package = file.package.as_deref().unwrap_or("");
        for message in &file.message_type {
            walk.message(package, message)?;
        }
        for enumeration in &file.enum_type {
            walk.enumeration(package, enumeration)?;
        }
        for extension in &file.extension {
            walk.extension(package, extension)?;
        }
        for service in &file.service {
            let service_name = walk.declare(package, service.name.as_deref(), "service")?;
            for method in &service.method {
                walk.declare(&service_name, method.name.as_deref(), "method")?;
            }
            if list_services {
                walk.index.services.push(service_name);
            }
        }
        Ok(())
    }

    /// Replaces the services `ListServices` answers with.
    pub(crate) fn set_services(&mut self, services: Vec<String>) {
        self.services = services;
    }

    pub(crate) fn services(&self) -> &[String] {
        &self.services
    }

    pub(crate) fn file_named(&self, name: &str) -> Result<&str, Missing> {
        match self.files.get_key_value(name) {
            Some((name, _)) => Ok(name),
            None => Err(Missing(format!("no file named {name:?} is registered"))),
        }
    }

    pub(crate) fn file_declaring(&self, symbol: &str) -> Result<&str, Missing> {
        match self.symbols.get(symbol) {
            Some(file) => Ok(file),
            None => Err(Missing(format!("no registered file declares {symbol:?}"))),
        }
    }

    pub(crate) fn file_extending(&self, message: &str, number: i32) -> Result<&str, Missing> {
        match self
            .extensions
            .get(message)
            .and_then(|ext| ext.get(&number))
        {
            Some(file) => Ok(file),
            None => Err(Missing(format!(
                "no registered file declares extension {number} of {message:?}"
            ))),
        }
    }

    /// The extension numbers of `message`, in ascending order.
    pub(crate) fn extension_numbers(&self, message: &str) -> Result<Vec<i32>, Missing> {
        match self.extensions.get(message) {
            Some(ext) => Ok(ext.keys().copied().collect()),
            None => Err(Missing(format!(
                "no message type {message:?} is registered"
            ))),
        }
    }

    /// The bytes of `file` followed by those of its imports, depth first
    /// in declaration order. Imports already in `sent` are skipped and the
    /// files returned are added to it; `file` itself is returned even if it
    /// was sent before. Imports that aren't registered are left out.
    pub(crate) fn with_imports(&self, file: &str, sent: &mut HashSet<String>) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        if let Some(entry) = self.files.get(file) {
            sent.insert(file.to_owned());
            out.push(entry.bytes.clone());
            for import in &entry.imports {
                self.gather(import, sent, &mut out);
            }
        }
        out
    }

    fn gather(&self, file: &str, sent: &mut HashSet<String>, out: &mut Vec<Vec<u8>>) {
        let Some(entry) = self.files.get(file) else {
            return;
        };
        if !sent.insert(file.to_owned()) {
            return;
        }
        out.push(entry.bytes.clone());
        for import in &entry.imports {
            self.gather(import, sent, out);
        }
    }
}

/// Records the symbols of one file.
struct Walk<'a> {
    index: &'a mut Index,
    file: &'a str,
}

impl Walk<'_> {
    /// Records `name`, declared in `scope`, and returns its full name.
    fn declare(&mut self, scope: &str, name: Option<&str>, kind: &str) -> Result<String, Error> {
        let name = name.ok_or_else(|| invalid(format!("a {kind} has no name")))?;
        let full = if scope.is_empty() {
            name.to_owned()
        } else {
            format!("{scope}.{name}")
        };
        self.index
            .symbols
            .insert(full.clone(), self.file.to_owned());
        Ok(full)
    }

    fn message(&mut self, scope: &str, message: &DescriptorProto) -> Result<(), Error> {
        let full = self.declare(scope, message.name.as_deref(), "message")?;
        self.index.extensions.entry(full.clone()).or_default();
        for field in &message.field {
            self.declare(&full, field.name.as_deref(), "field")?;
        }
        for oneof in &message.oneof_decl {
            self.declare(&full, oneof.name.as_deref(), "oneof")?;
        }
        for nested in &message.nested_type {
            self.message(&full, nested)?;
        }
        for enumeration in &message.enum_type {
            self.enumeration(&full, enumeration)?;
        }
        for extension in &message.extension {
            self.extension(&full, extension)?;
        }
        Ok(())
    }

    fn enumeration(&mut self, scope: &str, enumeration: &EnumDescriptorProto) -> Result<(), Error> {
        let full = self.declare(scope, enumeration.name.as_deref(), "enum")?;
        for value in &enumeration.value {
            self.declare(&full, value.name.as_deref(), "enum value")?;
        }
        Ok(())
    }

    fn extension(
        &mut self,
        scope: &str,
        extension: &prost_types::FieldDescriptorProto,
    ) -> Result<(), Error> {
        let full = self.declare(scope, extension.name.as_deref(), "extension")?;
        let (Some(extendee), Some(number)) = (extension.extendee.as_deref(), extension.number)
        else {
            return Err(invalid(format!(
                "extension {full} lacks the type it extends or its number"
            )));
        };
        let extendee = extendee.strip_prefix('.').unwrap_or(extendee);
        self.index
            .extensions
            .entry(extendee.to_owned())
            .or_default()
            .insert(number, self.file.to_owned());
        Ok(())
    }
}

fn invalid(reason: impl Into<String>) -> Error {
    Error::InvalidFileDescriptorSet(reason.into())
}

/// Pulls the still-encoded `file` entries (field 1) out of an encoded
/// `FileDescriptorSet`, passing over any other field.
fn files_of_encoded_set(mut rest: &[u8]) -> Result<Vec<Vec<u8>>, Error> {
    let cut_short = || invalid("the encoded FileDescriptorSet ends in the middle of a field");
    let mut files = Vec::new();
    while !rest.is_empty() {
        let (field, wire_type) = decode_key(&mut rest)?;
        let skip = match wire_type {
            WireType::Varint => {
                decode_varint(&mut rest)?;
                0
            }
            WireType::SixtyFourBit => 8,
            WireType::ThirtyTwoBit => 4,
            WireType::LengthDelimited => {
                let len = usize::try_from(decode_varint(&mut rest)?).map_err(|_| cut_short())?;
                if len > rest.len() {
                    return Err(cut_short());
                }
                if field == 1 {
                    files.push(rest[..len].to_vec());
                }
                len
            }
            WireType::StartGroup | WireType::EndGroup => {
                return Err(invalid(
                    "the encoded FileDescriptorSet uses the unsupported group encoding",
                ));
            }
        };
        rest = rest.get(skip..).ok_or_else(cut_short)?;
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use prost::encoding::{encode_key, encode_varint};
    use prost_types::{FieldDescriptorProto, FileDescriptorSet};

    use super::*;

    fn file(name: &str, package: &str, imports: &[&str]) -> FileDescriptorProto {
        FileDescriptorProto {
            name: Some(name.to_owned()),
            package: Some(package.to_owned()),
            dependency: imports.iter().map(|s| (*s).to_owned()).collect(),
            ..Default::default()
        }
    }

    fn message(name: &str) -> DescriptorProto {
        DescriptorProto {
            name: Some(name.to_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn nested_declarations_get_qualified_names() {
        let mut shapes = file("shapes.proto", "geo.v2", &[]);
        let mut polygon = message("Polygon");
        polygon.field.push(FieldDescriptorProto {
            name: Some("corners".to_owned()),
            ..Default::default()
        });
        polygon.nested_type.push(message("Corner"));
        polygon.enum_type.push(EnumDescriptorProto {
            name: Some("Kind".to_owned()),
            value: vec![prost_types::EnumValueDescriptorProto {
                name: Some("CONVEX".to_owned()),
                ..Default::default()
            }],
            ..Default::default()
        });
        shapes.message_type.push(polygon);

        let mut index = Index::default();
        index
            .add_file(&shapes, shapes.encode_to_vec(), true)
            .unwrap();
        for symbol in [
            "geo.v2.Polygon",
            "geo.v2.Polygon.corners",
            "geo.v2.Polygon.Corner",
            "geo.v2.Polygon.Kind",
            "geo.v2.Polygon.Kind.CONVEX",
        ] {
            assert_eq!(index.file_declaring(symbol).ok(), Some("shapes.proto"));
        }
        assert!(index.file_declaring("geo.v2.Corner").is_err());
        assert_eq!(index.extension_numbers("geo.v2.Polygon").ok(), Some(vec![]));
    }

    #[test]
    fn imports_are_sent_once_per_call() {
        // top -> {left, right}, left -> base, right -> base, base -> ghost
        // (ghost is never registered).
        let mut index = Index::default();
        for f in [
            file("base.proto", "", &["ghost.proto"]),
            file("left.proto", "", &["base.proto"]),
            file("right.proto", "", &["base.proto"]),
            file("top.proto", "", &["left.proto", "right.proto"]),
        ] {
            index.add_file(&f, f.encode_to_vec(), false).unwrap();
        }
        let names = |files: Vec<Vec<u8>>| -> Vec<String> {
            files
                .iter()
                .map(|b| {
                    FileDescriptorProto::decode(b.as_slice())
                        .unwrap()
                        .name()
                        .to_owned()
                })
                .collect()
        };

        let mut sent = HashSet::new();
        assert_eq!(
            names(index.with_imports("top.proto", &mut sent)),
            ["top.proto", "left.proto", "base.proto", "right.proto"]
        );
        assert_eq!(
            names(index.with_imports("right.proto", &mut sent)),
            ["right.proto"]
        );
        assert!(index.with_imports("ghost.proto", &mut sent).is_empty());
    }

    #[test]
    fn first_registration_of_a_name_wins() {
        let mut index = Index::default();
        let first = file("x.proto", "one", &[]);
        let second = file("x.proto", "two", &[]);
        index.add_file(&first, vec![1], false).unwrap();
        index.add_file(&second, vec![2], false).unwrap();
        assert_eq!(
            index.with_imports("x.proto", &mut HashSet::new()),
            [vec![1]]
        );
    }

    #[test]
    fn extensions_need_a_target_and_a_number() {
        let mut f = file("ext.proto", "p", &[]);
        f.extension.push(FieldDescriptorProto {
            name: Some("loose".to_owned()),
            number: Some(7),
            ..Default::default()
        });
        let err = Index::default()
            .add_file(&f, Vec::new(), false)
            .unwrap_err();
        assert!(matches!(err, Error::InvalidFileDescriptorSet(_)), "{err}");
    }

    #[test]
    fn splitting_an_encoded_set() {
        let set = FileDescriptorSet {
            file: vec![file("a.proto", "", &[]), file("b.proto", "", &[])],
        };
        let mut encoded = set.encode_to_vec();
        // Unrelated fields of every non-group wire type are passed over.
        encode_key(9, WireType::Varint, &mut encoded);
        encode_varint(300, &mut encoded);
        encode_key(10, WireType::ThirtyTwoBit, &mut encoded);
        encoded.extend_from_slice(&[0; 4]);
        encode_key(11, WireType::SixtyFourBit, &mut encoded);
        encoded.extend_from_slice(&[0; 8]);
        let files = files_of_encoded_set(&encoded).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[1], set.file[1].encode_to_vec());

        let mut short = Vec::new();
        encode_key(11, WireType::SixtyFourBit, &mut short);
        short.extend_from_slice(&[0; 3]);
        assert!(files_of_encoded_set(&short).is_err());

        let mut grouped = Vec::new();
        encode_key(2, WireType::StartGroup, &mut grouped);
        assert!(files_of_encoded_set(&grouped).is_err());
    }
}
