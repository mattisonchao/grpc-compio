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
