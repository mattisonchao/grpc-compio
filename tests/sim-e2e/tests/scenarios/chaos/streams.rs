use super::*;

// ---------------------------------------------------------------------------
// Streams: bidi echoes and server streams, numbered messages, checked on
// both sides.

#[derive(Clone, PartialEq, prost::Message)]
struct Numbered {
    /// The stream the message belongs to.
    #[prost(uint64, tag = "1")]
    stream: u64,
    /// Its place in the stream, from 0.
    #[prost(uint64, tag = "2")]
    seq: u64,
    /// For a server stream's request: how many messages to send.
    #[prost(uint64, tag = "3")]
    count: u64,
}

type StreamCodec = ProstCodec<Numbered, Numbered>;

/// Invariant violations, from either side.
type Violations = Rc<RefCell<Vec<String>>>;

/// Checks one side's view of a stream: `got` holds the messages in order
/// of arrival. They must all belong to `stream`, and be 0, 1, 2, ...: a
/// gapless prefix without duplicates. With `complete`, all `want` of them.
fn check_stream(
    violations: &Violations,
    side: &str,
    stream: u64,
    got: &[Numbered],
    want: u64,
    complete: bool,
) {
    let mut bad = Vec::new();
    for (i, m) in got.iter().enumerate() {
        if m.stream != stream {
            bad.push(format!("message {i} belongs to stream {}", m.stream));
        }
        if m.seq != i as u64 {
            bad.push(format!("message {i} has seq {}", m.seq));
        }
    }
    if got.len() as u64 > want {
        bad.push(format!("{} messages, more than the {want} sent", got.len()));
    }
    if complete && got.len() as u64 != want {
        bad.push(format!("ended OK with {} of {want} messages", got.len()));
    }
    if !bad.is_empty() {
        violations
            .borrow_mut()
            .push(format!("{side} stream {stream}: {}", bad.join("; ")));
    }
}

struct StreamService {
    violations: Violations,
}

impl NamedService for StreamService {
    const NAME: &'static str = "chaos.Stream";
}

impl Service for StreamService {
    async fn call(&self, call: Call) -> Status {
        let violations = self.violations.clone();
        match call.path() {
            // Echoes each message, and checks what arrived once the
            // request stream ends, cleanly or not.
            "/chaos.Stream/Echo" => {
                Grpc::new(StreamCodec::default())
                    .streaming(call, |request: Request<Streaming<Numbered>>| async move {
                        let mut seen: Vec<Numbered> = Vec::new();
                        let echoes = request.into_inner().map(move |m| {
                            if let Ok(m) = &m {
                                seen.push(m.clone());
                                // `count` carries how many the client
                                // sends in all.
                                let n = m.count;
                                check_stream(&violations, "server", m.stream, &seen, n, false);
                            }
                            m.map(|mut m| {
                                m.count = 0;
                                m
                            })
                        });
                        Ok(Response::new(echoes))
                    })
                    .await
            }
            // Sends `count` numbered messages, with small pauses.
            "/chaos.Stream/Count" => {
                Grpc::new(StreamCodec::default())
                    .server_streaming(call, |request: Request<Numbered>| async move {
                        let ask = request.into_inner();
                        let messages = futures_util::stream::unfold(0u64, move |seq| async move {
                            if seq == ask.count {
                                return None;
                            }
                            if draw(0..4) == 0 {
                                rt::sleep(ms(draw(1..50))).await;
                            }
                            let m = Numbered {
                                stream: ask.stream,
                                seq,
                                count: 0,
                            };
                            Some((Ok::<_, Status>(m), seq + 1))
                        });
                        Ok(Response::new(messages))
                    })
                    .await
            }
            path => Status::unimplemented(path.to_owned()),
        }
    }
}

/// The deadline of each stream; a stream must end by then plus `SLACK`
/// (chaos may make the timer that ends it up to a second late).
const STREAM_DEADLINE: Duration = Duration::from_secs(10);
const SLACK: Duration = Duration::from_secs(5);

/// Reads `response` to its end: the messages, and how the stream ended.
async fn drain(
    response: Result<Response<Streaming<Numbered>>, Status>,
) -> (Vec<Numbered>, Result<(), Status>) {
    let mut got = Vec::new();
    let mut streaming = match response {
        Ok(response) => response.into_inner(),
        Err(status) => return (got, Err(status)),
    };
    loop {
        match streaming.message().await {
            Ok(Some(m)) => got.push(m),
            Ok(None) => return (got, Ok(())),
            Err(status) => return (got, Err(status)),
        }
    }
}

/// One bidi stream of `n` messages, sent with seeded pauses.
async fn echo(
    client: &Client<Channel>,
    stream: u64,
    n: u64,
) -> (Vec<Numbered>, Result<(), Status>) {
    let messages = futures_util::stream::unfold(0u64, move |seq| async move {
        if seq == n {
            return None;
        }
        if draw(0..3) == 0 {
            rt::sleep(ms(draw(1..100))).await;
        }
        Some((
            Numbered {
                stream,
                seq,
                count: n,
            },
            seq + 1,
        ))
    });
    let mut request = Request::new(messages);
    request.set_timeout(STREAM_DEADLINE);
    let response = client
        .streaming(request, "/chaos.Stream/Echo", StreamCodec::default())
        .await;
    drain(response).await
}

/// One server stream of `n` messages.
async fn count(
    client: &Client<Channel>,
    stream: u64,
    n: u64,
) -> (Vec<Numbered>, Result<(), Status>) {
    let mut request = Request::new(Numbered {
        stream,
        seq: 0,
        count: n,
    });
    request.set_timeout(STREAM_DEADLINE);
    let response = client
        .server_streaming(request, "/chaos.Stream/Count", StreamCodec::default())
        .await;
    drain(response).await
}

#[derive(Default)]
struct StreamTally {
    ok: u32,
    failed: u32,
}

const STREAM_CLIENTS: u64 = 3;
/// The streams each client must end OK once every fault healed.
const STREAMS_AFTER_HEAL: u32 = 2;

#[test]
fn streams_deliver_gapless_prefixes_under_chaos() {
    rt::test(|| async {
        let violations = Violations::default();
        let cluster = Cluster::builder()
            .nodes(NODES)
            .name("kv")
            .port(PORT)
            .start({
                let violations = violations.clone();
                move |_: NodeCx| {
                    let violations = violations.clone();
                    async move { Server::builder().add_service(StreamService { violations }) }
                }
            })
            .await
            .unwrap();
        arm_chaos(false);
        let tally = Rc::new(RefCell::new(StreamTally::default()));
        let healed = Healed::default();

        let clients: Vec<_> = (0..STREAM_CLIENTS)
            .map(|client| {
                let (violations, tally, healed) =
                    (violations.clone(), tally.clone(), healed.clone());
                cluster.spawn_client(format!("client-{client}"), async move {
                    let channels: Vec<_> = (0..NODES)
                        .map(|node| Transport::Plain.channel(node, RETRY))
                        .collect();
                    let (mut i, mut since_heal) = (0, 0);
                    while !done(&healed, since_heal, STREAMS_AFTER_HEAL) {
                        let stream = client * 100_000 + i;
                        i += 1;
                        let was_healed = healed.get().is_some();
                        let stub = Client::new(channels[draw(0..NODES as u64) as usize].clone());
                        let n = draw(1..60);
                        let bidi = draw(0..2) == 0;
                        let side = if bidi { "echo client" } else { "count client" };
                        let run = async {
                            if bidi {
                                echo(&stub, stream, n).await
                            } else {
                                count(&stub, stream, n).await
                            }
                        };
                        match rt::timeout(STREAM_DEADLINE + SLACK, run).await {
                            Err(_) => violations
                                .borrow_mut()
                                .push(format!("{side} stream {stream} hung past its deadline")),
                            Ok((got, end)) => {
                                check_stream(&violations, side, stream, &got, n, end.is_ok());
                                let mut tally = tally.borrow_mut();
                                match end {
                                    Ok(()) => {
                                        tally.ok += 1;
                                        if was_healed {
                                            since_heal += 1;
                                        }
                                    }
                                    Err(status) => {
                                        tally.failed += 1;
                                        // A stream fails with a status a
                                        // healthy client can see under
                                        // faults, never an internal one of
                                        // its own making.
                                        if !matches!(
                                            status.code(),
                                            Code::Unavailable
                                                | Code::DeadlineExceeded
                                                | Code::Cancelled
                                                | Code::Internal
                                                | Code::Unknown
                                        ) {
                                            violations.borrow_mut().push(format!(
                                                "{side} stream {stream} ended {status:?}"
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                        rt::sleep(ms(draw(0..200))).await;
                    }
                    since_heal
                })
            })
            .collect();
        let machines: Vec<_> = clients.iter().map(|c| c.machine()).collect();
        nemesis(&cluster, &machines, 8, Target::Any).await;
        healed.set(Some(rt::now()));
        let mut recovered = Vec::new();
        for client in clients {
            recovered.push(client.join().await);
        }

        let violations = violations.borrow();
        assert!(violations.is_empty(), "{violations:#?}");
        // Every client ended streams OK again once the faults healed.
        assert!(
            recovered.iter().all(|&n| n == STREAMS_AFTER_HEAL),
            "streams ended OK per client in the {RECOVERY:?} after every fault healed: \
             {recovered:?}"
        );
        let tally = tally.borrow();
        assert!(tally.ok + tally.failed > 0);
        assert_chaos_fired();
    });
}
