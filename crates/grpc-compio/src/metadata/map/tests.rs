use super::*;

fn text(s: &'static str) -> MetadataValue<Ascii> {
    MetadataValue::from_static(s)
}

fn sample() -> MetadataMap {
    let mut md = MetadataMap::new();
    md.append("x-color", text("red"));
    md.append("x-color", text("green"));
    md.insert_bin("x-blob-bin", MetadataValue::from_bytes(b"\x00\x01"));
    md.insert("x-size", text("9"));
    md
}

#[test]
fn wraps_existing_headers() {
    let mut headers = http::HeaderMap::new();
    headers.insert("x-origin", HeaderValue::from_static("edge"));
    headers.insert("x-proof-bin", HeaderValue::from_static("AQ"));
    let md = MetadataMap::from_headers(headers);
    assert_eq!(md.get("x-origin").unwrap(), "edge");
    assert_eq!(md.get_bin("x-proof-bin").unwrap(), [1u8].as_slice());
    assert_eq!(md.as_ref().len(), 2);
}

#[test]
fn sanitizing_drops_only_reserved_headers() {
    let mut md = sample();
    for reserved in &MetadataMap::GRPC_RESERVED_HEADERS {
        md.insert(
            MetadataKey::unchecked_from_header_name(reserved.clone()),
            text("x"),
        );
    }
    md.insert(GRPC_TIMEOUT_HEADER, text("1S"));
    let headers = md.into_sanitized_headers();
    for reserved in &MetadataMap::GRPC_RESERVED_HEADERS {
        assert!(!headers.contains_key(reserved), "{reserved}");
    }
    assert!(headers.contains_key(GRPC_TIMEOUT_HEADER));
    assert_eq!(headers.get_all("x-color").iter().count(), 2);
    assert!(headers.contains_key("x-blob-bin"));
}

#[test]
fn sanitizing_drops_a_content_length() {
    // The transport frames the body: a handler's content-length would
    // contradict it (#200).
    let mut md = sample();
    md.insert("content-length", text("45"));
    let headers = md.into_sanitized_headers();
    assert!(!headers.contains_key(http::header::CONTENT_LENGTH));
    assert_eq!(headers["x-size"], "9");
}

#[test]
fn names_of_the_wrong_kind_never_match() {
    let mut md = sample();
    assert!(md.get("x-blob-bin").is_none());
    assert!(md.get_bin("x-color").is_none());
    assert!(md.get_mut("x-blob-bin").is_none());
    assert_eq!(md.get_all_bin("x-color").iter().count(), 0);
    assert!(md.remove("x-blob-bin").is_none());
    assert!(md.remove_bin("x-size").is_none());
    assert!(md.entry_bin("x-size").is_err());
    assert!(md.entry("x-blob-bin").is_err());
    assert!(md.entry("not a name").is_err());
    assert!(md.contains_key("x-blob-bin"));
    assert!(md.contains_key(String::from("x-size")));
    assert_eq!(md.len(), 4);
}

#[test]
fn every_key_form_works_for_lookup() {
    let md = sample();
    let key = AsciiMetadataKeyAlias::from_static("x-size");
    let owned = String::from("x-size");
    assert_eq!(md.get(&key).unwrap(), "9");
    assert_eq!(md.get(key.clone()).unwrap(), "9");
    assert_eq!(md.get(&owned).unwrap(), "9");
    assert_eq!(md.get(owned).unwrap(), "9");
    assert!(md.contains_key(&key));
    assert!(md.contains_key(key));
}

type AsciiMetadataKeyAlias = MetadataKey<Ascii>;

#[test]
#[should_panic]
fn inserting_under_a_wrong_kind_static_name_panics() {
    MetadataMap::new().insert_bin("x-plain", MetadataValue::from_bytes(b""));
}

#[test]
fn iteration_sorts_entries_by_kind() {
    let mut md = sample();
    let mut text_names = Vec::new();
    let mut binary_names = Vec::new();
    for item in md.iter() {
        match item {
            KeyAndValueRef::Ascii(k, _) => text_names.push(k.as_str().to_owned()),
            KeyAndValueRef::Binary(k, v) => {
                assert_eq!(v, [0u8, 1].as_slice());
                binary_names.push(k.as_str().to_owned())
            }
        }
    }
    assert_eq!(text_names, ["x-color", "x-color", "x-size"]);
    assert_eq!(binary_names, ["x-blob-bin"]);

    let keys: Vec<_> = md
        .keys()
        .map(|k| match k {
            KeyRef::Ascii(_) => 'a',
            KeyRef::Binary(_) => 'b',
        })
        .collect();
    assert_eq!(keys.len(), md.keys().len());
    assert_eq!(keys.iter().filter(|&&c| c == 'b').count(), 1);

    let binaries = md
        .values()
        .filter(|v| matches!(v, ValueRef::Binary(_)))
        .count();
    assert_eq!(binaries, 1);

    for item in md.iter_mut() {
        if let KeyAndMutValueRef::Ascii(k, v) = item
            && k == "x-size"
        {
            *v = text("10");
        }
    }
    for value in md.values_mut() {
        if let ValueRefMut::Binary(v) = value {
            *v = MetadataValue::from_bytes(b"\xff");
        }
    }
    assert_eq!(md.get("x-size").unwrap(), "10");
    assert_eq!(md.get_bin("x-blob-bin").unwrap(), [0xffu8].as_slice());
}

#[test]
fn get_all_walks_both_ways() {
    let md = sample();
    let colors = md.get_all("x-color");
    let forward: Vec<_> = colors.iter().collect();
    let backward: Vec<_> = colors.iter().rev().collect();
    assert_eq!(forward, ["red", "green"]);
    assert_eq!(backward, ["green", "red"]);
    assert!(colors == md.get_all("x-color"));
    assert!(colors != md.get_all("x-size"));
    assert_eq!((&colors).into_iter().count(), 2);
    assert_eq!(colors.into_iter().count(), 2);
}

#[test]
fn entries_cover_the_occupied_and_vacant_cases() {
    let mut md = sample();

    match md.entry("x-new").unwrap() {
        Entry::Vacant(vacant) => {
            assert_eq!(vacant.key(), "x-new");
            let mut occupied = vacant.insert_entry(text("1"));
            occupied.append(text("2"));
            assert_eq!(occupied.iter().count(), 2);
        }
        Entry::Occupied(_) => panic!("x-new should be vacant"),
    }

    let Ok(Entry::Occupied(mut colors)) = md.entry("x-color") else {
        panic!("x-color should be occupied");
    };
    assert_eq!(colors.get(), "red");
    *colors.get_mut() = text("crimson");
    for value in colors.iter_mut() {
        value.set_sensitive(true);
    }
    assert!((&colors).into_iter().all(MetadataValue::is_sensitive));
    let (key, drained) = colors.remove_entry_mult();
    assert_eq!(key, "x-color");
    assert_eq!(drained.collect::<Vec<_>>(), ["crimson", "green"]);
    assert!(!md.contains_key("x-color"));

    let Ok(Entry::Vacant(vacant)) = md.entry_bin("x-key-bin") else {
        panic!("x-key-bin should be vacant");
    };
    assert_eq!(vacant.into_key().as_str(), "x-key-bin");

    let Ok(Entry::Occupied(mut size)) = md.entry("x-size") else {
        panic!("x-size should be occupied");
    };
    assert_eq!(size.insert(text("11")), "9");
    let (key, value) = size.remove_entry();
    assert_eq!((key.as_str(), value), ("x-size", text("11")));

    let e = md.entry("x-new").unwrap();
    assert_eq!(e.key(), "x-new");
    assert_eq!(*e.or_insert(text("ignored")), "1");
    let Ok(Entry::Occupied(new)) = md.entry("x-new") else {
        panic!("x-new should be occupied");
    };
    assert_eq!(new.remove(), "1");

    let Ok(Entry::Occupied(mut blob)) = md.entry_bin("x-blob-bin") else {
        panic!("x-blob-bin should be occupied");
    };
    for value in &mut blob {
        *value = MetadataValue::from_bytes(b"\x02");
    }
    assert_eq!(md.get_bin("x-blob-bin").unwrap(), [2u8].as_slice());
}

#[test]
fn size_and_capacity_track_contents() {
    let mut md = MetadataMap::with_capacity(4);
    assert!(md.capacity() >= 4);
    md.reserve(32);
    assert!(md.capacity() >= 32);
    md.append("x-a", text("1"));
    md.append("x-a", text("2"));
    assert_eq!((md.len(), md.keys_len()), (2, 1));
    md.clear();
    assert!(md.is_empty());
}

#[test]
fn merge_appends_and_keeps_existing_values() {
    let mut md = sample();
    let mut extra = MetadataMap::new();
    extra.append("x-color", text("blue"));
    extra.append("x-color", text("black"));
    extra.insert("x-shape", text("round"));
    extra.insert_bin("x-blob-bin", MetadataValue::from_bytes(b"\x09"));
    md.merge(extra);

    let colors: Vec<_> = md.get_all("x-color").iter().collect();
    assert_eq!(colors, ["red", "green", "blue", "black"]);
    assert_eq!(md.get("x-shape").unwrap(), "round");
    assert_eq!(md.get("x-size").unwrap(), "9");
    let blobs: Vec<_> = md.get_all_bin("x-blob-bin").iter().collect();
    assert_eq!(blobs.len(), 2);
    assert_eq!(blobs[1], [9u8].as_slice());
    assert_eq!(md.len(), 8);

    md.merge(MetadataMap::new());
    assert_eq!(md.len(), 8);
}

#[test]
fn value_drain_is_send_and_sync() {
    fn check<T: Send + Sync>() {}
    check::<ValueDrain<'static, Ascii>>();
    check::<ValueDrain<'static, Binary>>();
}
