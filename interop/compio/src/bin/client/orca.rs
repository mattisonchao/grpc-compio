//! The ORCA cases: per-call and out-of-band load reports.

#[allow(clippy::wildcard_imports)]
use super::*;

/// The report the ORCA cases send: `orca_per_rpc` all of it, `orca_oob`
/// all but the request cost.
pub(super) fn orca_report(cpu: f64, memory: f64, cost: Option<f64>, util: f64) -> TestOrcaReport {
    TestOrcaReport {
        cpu_utilization: cpu,
        memory_utilization: memory,
        request_cost: cost.map(|c| ("cost".to_string(), c)).into_iter().collect(),
        utilization: [("util".to_string(), util)].into(),
    }
}

/// Whether `got` carries exactly the metrics of `want`.
pub(super) fn orca_matches(got: &OrcaLoadReport, want: &TestOrcaReport) -> bool {
    let expected = OrcaLoadReport {
        cpu_utilization: want.cpu_utilization,
        mem_utilization: want.memory_utilization,
        request_cost: want.request_cost.clone(),
        utilization: want.utilization.clone(),
        ..Default::default()
    };
    *got == expected
}

/// The per-call report reaches the client. The interop descriptions read it
/// in a custom load balancer; this client has none (the pluggable policy
/// API comes later), so it reads it through the same per-call hook a policy
/// would use.
pub(super) async fn orca_per_rpc(channel: Channel) -> CaseResult {
    let seen: Rc<RefCell<Vec<OrcaLoadReport>>> = Rc::default();
    let sink = seen.clone();
    let channel = channel.interceptor(LoadReportInterceptor::new(move |report| {
        sink.borrow_mut().push(report.clone());
    }));
    let want = orca_report(0.8210, 0.5847, Some(3456.32), 0.30499);
    let request = SimpleRequest {
        orca_per_query_report: Some(want.clone()),
        ..Default::default()
    };
    TestServiceClient::new(channel)
        .unary_call(request)
        .await
        .map_err(err)?;
    let seen = seen.borrow();
    ensure!(seen.len() == 1, "got {} load reports, want 1", seen.len());
    ensure!(
        orca_matches(&seen[0], &want),
        "load report {:?}, want {want:?}",
        seen[0]
    );
    Ok(())
}

/// Waits up to ten seconds for an out-of-band report matching `want`.
pub(super) async fn wait_for_oob(
    last: &RefCell<Option<OrcaLoadReport>>,
    want: &TestOrcaReport,
) -> CaseResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if last
            .borrow()
            .as_ref()
            .is_some_and(|r| orca_matches(r, want))
        {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "no out-of-band report matching {want:?} in 10s; last {:?}",
            last.borrow()
        );
        compio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Out-of-band reports reach the client, through a listener at a
/// one-second interval.
pub(super) async fn orca_oob(c: &Client, channel: Channel) -> CaseResult {
    let watcher = OobWatcher::new(channel);
    let last: Rc<RefCell<Option<OrcaLoadReport>>> = Rc::default();
    let sink = last.clone();
    let _listener = watcher.register(Duration::from_secs(1), move |report| {
        *sink.borrow_mut() = Some(report.clone());
    });

    let request = |report: TestOrcaReport| StreamingOutputCallRequest {
        response_parameters: vec![ResponseParameters {
            size: 1,
            ..Default::default()
        }],
        orca_oob_report: Some(report),
        ..Default::default()
    };
    let reports = [
        orca_report(0.8210, 0.5847, None, 0.30499),
        orca_report(0.29309, 0.2, None, 0.2039),
    ];
    // The first request goes with the call: a server may wait for it
    // before it answers.
    let (tx, rx) = mpsc::unbounded();
    tx.unbounded_send(request(reports[0].clone())).unwrap();
    let mut responses = c.full_duplex_call(rx).await.map_err(err)?.into_inner();
    for (i, want) in reports.iter().enumerate() {
        if i > 0 {
            tx.unbounded_send(request(want.clone())).unwrap();
        }
        responses
            .message()
            .await
            .map_err(err)?
            .ok_or("stream ended before the response")?;
        wait_for_oob(&last, want).await?;
    }
    tx.close_channel();
    ensure!(
        responses.message().await.map_err(err)?.is_none(),
        "more responses than requests"
    );
    Ok(())
}
