use super::*;

#[derive(Debug)]
struct Wrapper(&'static str, Box<DynError>);

impl fmt::Display for Wrapper {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl Error for Wrapper {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.1)
    }
}

#[test]
fn numbers_and_codes_agree() {
    for (n, code) in CODES.iter().enumerate() {
        assert_eq!(*code as usize, n);
        assert_eq!(i32::from(*code), n as i32);
        assert_eq!(Code::from(n as i32), *code);
        assert_eq!(Code::from_bytes(CODE_DIGITS[n].as_bytes()), *code);
        assert_eq!(code.to_header_value(), CODE_DIGITS[n]);
    }
    for bad in [17, 100, -3, i32::MIN, i32::MAX] {
        assert_eq!(Code::from_i32(bad), Code::Unknown);
    }
    for bad in ["", "17", "07", "+1", " 1", "1 ", "x", "123"] {
        assert_eq!(Code::from_bytes(bad.as_bytes()), Code::Unknown, "{bad:?}");
    }
}

/// The values gRPC C++ 1.86.1 was seen to take or refuse as a
/// `grpc-status`.
#[test]
fn status_numbers_read_as_grpc_cpp_reads_them() {
    let taken = [
        ("0", 0),
        ("1", 1),
        ("16", 16),
        ("17", 17),
        ("01", 1),
        ("007", 7),
        ("0000000000000000000005", 5),
        ("+1", 1),
        ("-0", 0),
        ("-00", 0),
        (" 1", 1),
        ("1 ", 1),
        ("\t1\t", 1),
        ("2147483646", 2_147_483_646),
    ];
    for (raw, number) in taken {
        assert_eq!(status_number(raw.as_bytes()), Some(number), "{raw:?}");
    }
    let refused = [
        "",
        " ",
        "abc",
        "1a",
        "1 2",
        "+",
        "-",
        "+-1",
        "-1",
        "2147483647",
        "2147483648",
        "4294967297",
    ];
    for raw in refused {
        assert_eq!(status_number(raw.as_bytes()), None, "{raw:?}");
    }
}

#[test]
fn named_constructors_set_their_code() {
    let made = [
        Status::ok("m"),
        Status::cancelled("m"),
        Status::unknown("m"),
        Status::invalid_argument("m"),
        Status::deadline_exceeded("m"),
        Status::not_found("m"),
        Status::already_exists("m"),
        Status::permission_denied("m"),
        Status::resource_exhausted("m"),
        Status::failed_precondition("m"),
        Status::aborted("m"),
        Status::out_of_range("m"),
        Status::unimplemented("m"),
        Status::internal("m"),
        Status::unavailable("m"),
        Status::data_loss("m"),
        Status::unauthenticated("m"),
    ];
    for (status, code) in made.iter().zip(CODES) {
        assert_eq!(status.code(), code);
        assert_eq!(status.message(), "m");
        assert!(status.details().is_empty());
        assert!(status.metadata().is_empty());
    }
}

#[test]
fn errors_are_recognised_through_chains() {
    let direct = Status::from_error(Box::new(Status::aborted("conflict")));
    assert_eq!(
        (direct.code(), direct.message()),
        (Code::Aborted, "conflict")
    );

    let wrapped = Wrapper("outer", Box::new(Status::data_loss("disk")));
    let found = Status::from_error(Box::new(wrapped));
    assert_eq!((found.code(), found.message()), (Code::DataLoss, "disk"));
    assert_eq!(found.source().unwrap().to_string(), "outer");

    let timeout = Wrapper("rpc", Box::new(TimeoutExpired(())));
    assert_eq!(
        Status::from_error(Box::new(timeout)).code(),
        Code::Cancelled
    );

    let refused = ConnectError(Box::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
    assert_eq!(
        Status::from_error(Box::new(refused)).code(),
        Code::Unavailable
    );

    let other: Box<DynError> = "plain failure".into();
    let back = Status::try_from_error(other).unwrap_err();
    assert_eq!(back.to_string(), "plain failure");
    let unknown = Status::from_error(back);
    assert_eq!(
        (unknown.code(), unknown.message()),
        (Code::Unknown, "plain failure")
    );
    assert!(unknown.source().is_some());
}

#[test]
fn h2_reasons_map_to_codes_and_back() {
    let cases = [
        (h2::Reason::NO_ERROR, Code::Internal),
        (h2::Reason::PROTOCOL_ERROR, Code::Internal),
        (h2::Reason::FRAME_SIZE_ERROR, Code::Internal),
        (h2::Reason::STREAM_CLOSED, Code::Internal),
        (h2::Reason::REFUSED_STREAM, Code::Unavailable),
        (h2::Reason::CANCEL, Code::Cancelled),
        (h2::Reason::CONNECT_ERROR, Code::Internal),
        (h2::Reason::ENHANCE_YOUR_CALM, Code::ResourceExhausted),
        (h2::Reason::INADEQUATE_SECURITY, Code::PermissionDenied),
        (h2::Reason::HTTP_1_1_REQUIRED, Code::Internal),
    ];
    for (reason, code) in cases {
        let status = Status::from_error(Box::new(h2::Error::from(reason)));
        assert_eq!(status.code(), code, "{reason:?}");
        let source = status.source().unwrap().downcast_ref::<h2::Error>();
        assert_eq!(source.unwrap().reason(), Some(reason));
    }

    let reset: h2::Error = Status::cancelled("bye").into();
    assert_eq!(reset.reason(), Some(h2::Reason::CANCEL));
    let reset: h2::Error = Status::not_found("x").into();
    assert_eq!(reset.reason(), Some(h2::Reason::INTERNAL_ERROR));
}

#[test]
fn io_errors_get_sensible_codes() {
    use io::ErrorKind as K;
    for (kind, code) in [
        (K::ConnectionReset, Code::Unavailable),
        (K::BrokenPipe, Code::Internal),
        (K::TimedOut, Code::DeadlineExceeded),
        (K::UnexpectedEof, Code::OutOfRange),
        (K::InvalidData, Code::DataLoss),
        (K::Other, Code::Unknown),
    ] {
        assert_eq!(Status::from(io::Error::from(kind)).code(), code, "{kind:?}");
    }
}

#[test]
fn headers_round_trip_with_details_and_metadata() {
    let mut metadata = MetadataMap::new();
    metadata.insert("x-retry-after", "3".parse().unwrap());
    let details = Bytes::from_static(b"\x08\x05\xff");
    let status = Status::with_details_and_metadata(
        Code::ResourceExhausted,
        "slow down, 100% busy",
        details.clone(),
        metadata,
    );

    let headers = status.to_header_map().unwrap();
    assert_eq!(headers[Status::GRPC_STATUS], "8");
    assert_eq!(headers[Status::GRPC_MESSAGE], "slow down, 100%25 busy");
    assert_eq!(
        headers[Status::GRPC_STATUS_DETAILS],
        STANDARD_NO_PAD.encode(&details)
    );

    let back = Status::from_header_map(&headers).unwrap();
    assert_eq!(back.code(), Code::ResourceExhausted);
    assert_eq!(back.message(), "slow down, 100% busy");
    assert_eq!(back.details(), &details[..]);
    assert_eq!(back.metadata().get("x-retry-after").unwrap(), "3");
    assert!(back.metadata().get("grpc-status").is_none());
}

#[test]
fn empty_message_is_sent_empty_and_no_details() {
    let headers = Status::ok("").to_header_map().unwrap();
    assert_eq!(headers.len(), 2);
    assert_eq!(headers[Status::GRPC_STATUS], "0");
    assert_eq!(headers[Status::GRPC_MESSAGE], "");
    let back = Status::from_header_map(&headers).unwrap();
    assert_eq!(back.message(), "");
}

#[test]
fn message_escapes_only_outside_printable_ascii_and_percent() {
    // Every printable byte but `%` goes as it is, space and `~` (0x7E)
    // included; controls, DEL (0x7F) and UTF-8 bytes are escaped.
    let printable: String = (0x20u8..=0x7e).map(char::from).collect();
    let message = format!("{printable}\t\x7f\u{e9}");
    let headers = Status::internal(message.clone()).to_header_map().unwrap();
    let expected = format!("{}%09%7F%C3%A9", printable.replace('%', "%25"));
    assert_eq!(headers[Status::GRPC_MESSAGE], expected.as_str());
    let back = Status::from_header_map(&headers).unwrap();
    assert_eq!(back.message(), message);
}

#[test]
fn hostile_status_headers_do_not_panic() {
    let mut headers = HeaderMap::new();
    headers.insert(Status::GRPC_STATUS, HeaderValue::from_static("5"));
    headers.insert(Status::GRPC_STATUS_DETAILS, HeaderValue::from_static("@@@"));
    headers.insert(Status::GRPC_MESSAGE, HeaderValue::from_static("%ff%fe"));
    let status = Status::from_header_map(&headers).unwrap();
    assert_eq!(status.code(), Code::Unknown);
    assert!(status.details().is_empty());
    assert!(status.message().contains("UTF-8"));

    headers.insert(
        Status::GRPC_STATUS_DETAILS,
        HeaderValue::from_static("AQI="),
    );
    headers.remove(Status::GRPC_MESSAGE);
    let status = Status::from_header_map(&headers).unwrap();
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.details(), [1, 2]);
}

#[test]
fn into_http_is_trailers_only() {
    let response: http::Response<()> = Status::unimplemented("nope").into_http();
    let headers = response.headers();
    assert_eq!(headers[http::header::CONTENT_TYPE], "application/grpc");
    assert_eq!(headers[Status::GRPC_STATUS], "12");
    assert_eq!(headers[Status::GRPC_MESSAGE], "nope");
    let kept = response.extensions().get::<Status>().unwrap();
    assert_eq!(kept.code(), Code::Unimplemented);
}

#[test]
fn display_mentions_code_message_and_cause() {
    let mut status = Status::internal("boom");
    assert_eq!(status.to_string(), "status Internal (internal error): boom");
    status.set_source(Arc::new(io::Error::other("disk full")));
    assert!(status.to_string().ends_with("[caused by: disk full]"));
    let debug = format!("{:?}", Status::ok(""));
    assert!(!debug.contains("message"));
}
