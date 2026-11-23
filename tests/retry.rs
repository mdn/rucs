mod common;

use common::*;

/// The time between consecutive attempts at the same object.
fn gaps(bucket: &Bucket) -> Vec<Duration> {
    bucket
        .arrivals
        .lock()
        .unwrap()
        .values()
        .flat_map(|arrivals| arrivals.windows(2).map(|pair| pair[1] - pair[0]))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn backs_off_and_completes_when_throttled() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 600);

    // No capacity at all, so the throttling does not depend on how fast the runner sends.
    let bucket = Arc::new(Bucket {
        capacity: Some(0),
        ..Default::default()
    });
    // A base well above the mock's 5 ms handling time, which every gap includes.
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.backoff_base = Duration::from_millis(40);
    let base = config.backoff_base;
    let summary = run(config).await.unwrap();

    assert_eq!(summary.upload.files, 600);
    assert_eq!(summary.upload.failed, 0);
    assert_eq!(bucket.objects.lock().unwrap().len(), 600);
    let throttled: usize = bucket.throttled.lock().unwrap().values().sum();
    assert_eq!(throttled, 600 * MAX_THROTTLES_PER_OBJECT);

    // Full jitter delays by half the ceilings `base * (1, 2, 4)` on average, 46.7 ms here. The
    // mean of 1800 samples deviates by under 1 ms, and gaps only add latency, so 3/4 cannot flake.
    let gaps = gaps(&bucket);
    assert_eq!(gaps.len(), 600 * MAX_THROTTLES_PER_OBJECT);
    let mean = gaps.iter().sum::<Duration>() / gaps.len() as u32;
    let expected = base.mul_f64((1.0 + 2.0 + 4.0) / 3.0 / 2.0);
    assert!(
        mean >= expected.mul_f64(0.75),
        "mean gap {mean:?}, expected about {expected:?}"
    );
    assert_eq!(
        summary.upload.retries,
        600 * MAX_THROTTLES_PER_OBJECT as u64
    );
    assert_eq!(
        summary.upload.retry_causes.get("429"),
        Some(&summary.upload.retries)
    );
    assert!(
        summary.upload.limit_decreases > 0,
        "expected the limit to drop"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn waits_for_retry_after() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 5);

    let bucket = Arc::new(Bucket {
        fail_once_with: Some(Answer::retry_after(StatusCode::TOO_MANY_REQUESTS, 1)),
        ..Default::default()
    });
    let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
        .await
        .unwrap();

    assert_eq!(summary.upload.files, 5);
    let gaps = gaps(&bucket);
    assert_eq!(gaps.len(), 5);
    // The retry is sent after the first response, so no tolerance is needed.
    for gap in gaps {
        assert!(gap >= Duration::from_secs(1), "{gap:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn aborts_when_one_request_gets_a_fatal_status() {
    struct Case {
        status: StatusCode,
        expected: &'static str,
    }
    let cases = [
        Case {
            status: StatusCode::UNAUTHORIZED,
            expected: "401 Unauthorized",
        },
        Case {
            status: StatusCode::NOT_FOUND,
            expected: "404 Not Found",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 20);

        let bucket = Arc::new(Bucket {
            first_answers: Mutex::new([case.status.into()].into()),
            ..Default::default()
        });
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.max_attempts = 3;
        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.status);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn gives_up_on_one_object_after_retryable_statuses() {
    // The object is the only one rejected, so the others show that the run goes on.
    const REJECTED: &str = "deployments/1/en-us/docs/page 7/index.html";
    struct Case {
        status: StatusCode,
        expected: &'static str,
    }
    let cases = [
        Case {
            status: StatusCode::SERVICE_UNAVAILABLE,
            expected: "gave up after 3 attempts: 503 Service Unavailable",
        },
        Case {
            status: StatusCode::PRECONDITION_FAILED,
            expected: "gave up after 3 attempts: 412 Precondition Failed",
        },
        Case {
            status: StatusCode::CONFLICT,
            expected: "gave up after 3 attempts: 409 Conflict",
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 20);

        let bucket = Arc::new(Bucket {
            reject_object_with: Some(Rejection {
                key: REJECTED.into(),
                answer: case.status.into(),
            }),
            ..Default::default()
        });
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.max_attempts = 3;
        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains("1 of 20 uploads failed"), "{error}");
        assert!(error.contains(case.expected), "{}: {error}", case.status);
        let objects = bucket.objects.lock().unwrap();
        assert_eq!(objects.len(), 19, "{}", case.status);
        assert!(!objects.contains_key(REJECTED), "{}", case.status);
        assert_eq!(bucket.arrivals.lock().unwrap()[REJECTED].len(), 3);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_each_retryable_status_once() {
    struct Case {
        status: StatusCode,
    }
    let cases = [
        Case {
            status: StatusCode::REQUEST_TIMEOUT,
        },
        Case {
            status: StatusCode::TOO_MANY_REQUESTS,
        },
        Case {
            status: StatusCode::PRECONDITION_FAILED,
        },
        Case {
            status: StatusCode::CONFLICT,
        },
        Case {
            status: StatusCode::SERVICE_UNAVAILABLE,
        },
    ];
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        write_files(source.path(), 20);

        let bucket = Arc::new(Bucket {
            fail_once_with: Some(case.status.into()),
            ..Default::default()
        });
        let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
            .await
            .unwrap();

        assert_eq!(summary.upload.files, 20, "{}", case.status);
        let arrivals = bucket.arrivals.lock().unwrap();
        assert_eq!(arrivals.len(), 20, "{}", case.status);
        for (key, attempts) in arrivals.iter() {
            assert_eq!(attempts.len(), 2, "{}: {key}", case.status);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_after_zero_retry_after() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 20);

    let bucket = Arc::new(Bucket {
        fail_once_with: Some(Answer::retry_after(StatusCode::TOO_MANY_REQUESTS, 0)),
        ..Default::default()
    });
    let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
        .await
        .unwrap();

    assert_eq!(summary.upload.files, 20);
    assert_eq!(summary.upload.retry_causes.get("429"), Some(&20));
}

#[tokio::test(flavor = "multi_thread")]
async fn stops_retrying_once_credentials_are_rejected() {
    // The first request waits out its `Retry-After` while the other is rejected.
    let bucket = Arc::new(Bucket {
        first_answers: Mutex::new(
            [
                Answer::retry_after(StatusCode::SERVICE_UNAVAILABLE, 1),
                StatusCode::UNAUTHORIZED.into(),
            ]
            .into(),
        ),
        ..Default::default()
    });
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 2);

    let config = config(source.path(), serve(Arc::clone(&bucket)).await);
    let error = format!("{:#}", run(config).await.unwrap_err());

    assert!(error.contains("2 of 2 uploads failed"), "{error}");
    assert!(error.contains("401 Unauthorized"), "{error}");
    assert!(error.contains("aborted"), "{error}");
    let requests: usize = bucket.arrivals.lock().unwrap().values().map(Vec::len).sum();
    assert_eq!(requests, 2);
}
