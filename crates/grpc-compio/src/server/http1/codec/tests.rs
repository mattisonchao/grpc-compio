use super::*;

fn parse(bytes: &[u8]) -> Result<Option<RequestHead>, ParseError> {
    parse_head(&mut BytesMut::from(bytes), 8192)
}

/// The whole body of `bytes` with `decoder`, fed `step` bytes at a time.
fn decode_all(mut decoder: BodyDecoder, bytes: &[u8], step: usize) -> Result<Vec<u8>, ParseError> {
    let mut buf = BytesMut::new();
    let mut body = Vec::new();
    let mut fed = 0;
    loop {
        match decoder.decode(&mut buf)? {
            Decoded::Data(data) => body.extend_from_slice(&data),
            Decoded::End => return Ok(body),
            Decoded::NeedMore => {
                assert!(fed < bytes.len(), "ran out of input");
                let next = (fed + step).min(bytes.len());
                buf.extend_from_slice(&bytes[fed..next]);
                fed = next;
            }
        }
    }
}

#[test]
fn reads_a_request_head_and_leaves_the_rest() {
    let mut buf = BytesMut::from(
        &b"POST /pkg.Svc/Call?x=1 HTTP/1.1\r\nHost: example.com:8080\r\nContent-Type: application/grpc-web\r\nContent-Length: 3\r\nX-A: 1\r\nX-A: 2\r\n\r\nabc"[..],
    );
    let head = parse_head(&mut buf, 8192).unwrap().unwrap();
    assert_eq!(&buf[..], b"abc");
    assert_eq!(head.parts.method, Method::POST);
    assert_eq!(head.parts.version, Version::HTTP_11);
    assert_eq!(
        head.parts.uri.to_string(),
        "http://example.com:8080/pkg.Svc/Call?x=1"
    );
    assert_eq!(head.parts.headers.get_all("x-a").iter().count(), 2);
    assert_eq!(head.body, BodyDecoder::Length(3));
    assert!(head.keep_alive);
}

#[test]
fn waits_for_a_whole_head() {
    assert!(parse(b"POST / HTTP/1.1\r\nHost: a\r\n").unwrap().is_none());
    assert!(parse(b"").unwrap().is_none());
}

#[test]
fn targets_without_host_or_in_other_forms_stay_as_sent() {
    let head = parse(b"GET /x HTTP/1.1\r\n\r\n").unwrap().unwrap();
    assert_eq!(head.parts.uri.to_string(), "/x");
    let head = parse(b"GET http://h/y HTTP/1.1\r\nHost: other\r\n\r\n")
        .unwrap()
        .unwrap();
    assert_eq!(head.parts.uri.to_string(), "http://h/y");
    let head = parse(b"OPTIONS * HTTP/1.1\r\nHost: h\r\n\r\n")
        .unwrap()
        .unwrap();
    assert_eq!(head.parts.uri.to_string(), "*");
    // A host that isn't an authority.
    assert_eq!(
        parse(b"GET /x HTTP/1.1\r\nHost: a b\r\n\r\n").unwrap_err(),
        ParseError::Head
    );
    assert_eq!(
        parse(b"GET /\x7f HTTP/1.1\r\n\r\n").unwrap_err(),
        ParseError::Head
    );
}

#[test]
fn keep_alive_follows_the_version_and_connection_header() {
    let keeps = |head: &[u8]| parse(head).unwrap().unwrap().keep_alive;
    assert!(keeps(b"GET / HTTP/1.1\r\n\r\n"));
    assert!(!keeps(b"GET / HTTP/1.1\r\nConnection: Close\r\n\r\n"));
    assert!(!keeps(b"GET / HTTP/1.1\r\nConnection: te, close\r\n\r\n"));
    assert!(!keeps(b"GET / HTTP/1.0\r\n\r\n"));
    assert!(keeps(b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n"));
    let head = parse(b"GET / HTTP/1.0\r\n\r\n").unwrap().unwrap();
    assert_eq!(head.parts.version, Version::HTTP_10);
}

#[test]
fn refuses_malformed_heads_with_the_right_status() {
    let cases: [(&[u8], ParseError, u16); 6] = [
        (b"GET / HTTP/2.0\r\n\r\n", ParseError::Version, 505),
        (b"G\x01T / HTTP/1.1\r\n\r\n", ParseError::Head, 400),
        (
            b"GET / HTTP/1.1\r\nBad Name: x\r\n\r\n",
            ParseError::Head,
            400,
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: gzip, chunked\r\n\r\n",
            ParseError::TransferEncoding,
            501,
        ),
        (
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\n",
            ParseError::ContentLength,
            400,
        ),
        (
            b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
            ParseError::ContentLength,
            400,
        ),
    ];
    for (bytes, error, status) in cases {
        let got = parse(bytes).unwrap_err();
        assert_eq!(got, error, "{}", String::from_utf8_lossy(bytes));
        assert_eq!(got.http_status().as_u16(), status);
        assert!(!got.to_string().is_empty());
    }
    for length in [&b"-1"[..], b"", b"1x", b"99999999999999999999999"] {
        let mut bytes = b"POST / HTTP/1.1\r\nContent-Length: ".to_vec();
        bytes.extend_from_slice(length);
        bytes.extend_from_slice(b"\r\n\r\n");
        assert_eq!(parse(&bytes).unwrap_err(), ParseError::ContentLength);
    }
    // Two transfer-encoding headers, and agreeing lengths.
    assert_eq!(
        parse(
            b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n"
        )
        .unwrap_err(),
        ParseError::TransferEncoding
    );
    let head = parse(b"POST / HTTP/1.1\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\n")
        .unwrap()
        .unwrap();
    assert_eq!(head.body, BodyDecoder::Length(2));
    assert_eq!(ParseError::Chunk.http_status(), StatusCode::BAD_REQUEST);
}

#[test]
fn caps_the_head() {
    let mut big = b"GET / HTTP/1.1\r\nX: ".to_vec();
    big.extend(std::iter::repeat_n(b'a', 100));
    // Partial and over the limit.
    assert_eq!(
        parse_head(&mut BytesMut::from(&big[..]), 64).unwrap_err(),
        ParseError::HeadTooBig(64)
    );
    // Complete and over the limit.
    big.extend_from_slice(b"\r\n\r\n");
    let error = parse_head(&mut BytesMut::from(&big[..]), 64).unwrap_err();
    assert_eq!(
        error.http_status(),
        StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE
    );
    let mut many = b"GET / HTTP/1.1\r\n".to_vec();
    for i in 0..=MAX_HEADERS {
        many.extend_from_slice(format!("x-{i}: v\r\n").as_bytes());
    }
    many.extend_from_slice(b"\r\n");
    let error = parse_head(&mut BytesMut::from(&many[..]), 1 << 20).unwrap_err();
    assert_eq!(error, ParseError::TooManyHeaders);
    assert_eq!(
        error.http_status(),
        StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE
    );
}

#[test]
fn decodes_bodies_by_length() {
    let no_body = parse(b"POST / HTTP/1.1\r\n\r\n").unwrap().unwrap().body;
    assert!(no_body.is_done());
    assert_eq!(decode_all(no_body, b"", 1).unwrap(), b"");
    for step in [1, 2, 100] {
        let body = decode_all(BodyDecoder::Length(5), b"hello", step).unwrap();
        assert_eq!(body, b"hello");
    }
    // What follows the body is left.
    let mut decoder = BodyDecoder::Length(2);
    let mut buf = BytesMut::from(&b"abGET"[..]);
    assert_eq!(
        decoder.decode(&mut buf).unwrap(),
        Decoded::Data(Bytes::from_static(b"ab"))
    );
    assert!(decoder.is_done());
    assert_eq!(decoder.decode(&mut buf).unwrap(), Decoded::End);
    assert_eq!(&buf[..], b"GET");
}

#[test]
fn decodes_chunked_bodies_in_any_split() {
    let wire = b"5;ext=1\r\nhello\r\n1\r\n \r\nA\r\n0123456789\r\n0\r\nx-trailer: t\r\n\r\nNEXT";
    let head = parse(b"POST / HTTP/1.1\r\nTransfer-Encoding: Chunked\r\n\r\n")
        .unwrap()
        .unwrap();
    for step in [1, 2, 3, 7, wire.len()] {
        let body = decode_all(head.body.clone(), wire, step).unwrap();
        assert_eq!(body, b"hello 0123456789", "step {step}");
    }
    // The bytes after the body stay.
    let mut decoder = BodyDecoder::Chunked(Chunked::Size);
    let mut buf = BytesMut::from(&wire[..]);
    while decoder.decode(&mut buf).unwrap() != Decoded::End {}
    assert!(decoder.is_done());
    assert_eq!(&buf[..], b"NEXT");
}

#[test]
fn refuses_malformed_chunks() {
    let bad: [&[u8]; 5] = [
        b"zz\r\n",
        b"\r\n",
        b"11111111111111111\r\n",
        b"1\r\naXX",
        b"\xff\r\n",
    ];
    for wire in bad {
        let got = decode_all(BodyDecoder::Chunked(Chunked::Size), wire, 1);
        assert_eq!(got.unwrap_err(), ParseError::Chunk, "{wire:?}");
    }
    // Lines without an end, past the limit.
    let long = vec![b'1'; MAX_CHUNK_LINE + 1];
    let got = BodyDecoder::Chunked(Chunked::Size).decode(&mut BytesMut::from(&long[..]));
    assert_eq!(got.unwrap_err(), ParseError::Chunk);
    let got = BodyDecoder::Chunked(Chunked::Trailers).decode(&mut BytesMut::from(&long[..]));
    assert_eq!(got.unwrap_err(), ParseError::Chunk);
}

#[test]
fn encodes_response_heads_and_chunks() {
    let mut head = Response::new(());
    *head.status_mut() = StatusCode::NO_CONTENT;
    head.headers_mut()
        .insert("content-type", HeaderValue::from_static("text/plain"));
    head.headers_mut()
        .insert("content-length", HeaderValue::from_static("9"));
    head.headers_mut()
        .insert("connection", HeaderValue::from_static("keep-alive"));
    let mut out = BytesMut::new();
    encode_head(&head, Framing::Empty, true, &mut out);
    assert_eq!(
        &out[..],
        b"HTTP/1.1 204 No Content\r\ncontent-type: text/plain\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
    );
    let mut out = BytesMut::new();
    encode_head(&Response::new(()), Framing::Chunked, false, &mut out);
    assert_eq!(
        &out[..],
        b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n"
    );
    let mut out = BytesMut::new();
    let mut odd = Response::new(());
    *odd.status_mut() = StatusCode::from_u16(599).unwrap();
    encode_head(&odd, Framing::UntilClose, false, &mut out);
    assert_eq!(&out[..], b"HTTP/1.1 599 \r\n\r\n");

    assert_eq!(&chunk_size_line(255)[..], b"ff\r\n");
    assert_eq!(CRLF, b"\r\n");
    let mut trailers = HeaderMap::new();
    trailers.insert("grpc-status", HeaderValue::from_static("0"));
    assert_eq!(&last_chunk(&trailers)[..], b"0\r\ngrpc-status: 0\r\n\r\n");
    assert_eq!(&last_chunk(&HeaderMap::new())[..], b"0\r\n\r\n");
}
