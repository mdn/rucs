mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn backs_off_and_completes_when_throttled() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 600);

    // No capacity at all, so the throttling does not depend on how fast the runner sends.
    let bucket = Arc::new(Bucket {
        capacity: Some(0),
        ..Default::default()
    });
    let summary = run(config(source.path(), serve(Arc::clone(&bucket)).await))
        .await
        .unwrap();

    assert_eq!(summary.upload.files, 600);
    assert_eq!(summary.upload.failed, 0);
    assert_eq!(bucket.objects.lock().unwrap().len(), 600);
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
async fn fails_on_rejected_credentials_and_exhausted_retries() {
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
            reject_all_with: Some(case.status),
            ..Default::default()
        });
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.max_attempts = 3;
        let error = format!("{:#}", run(config).await.unwrap_err());

        assert!(error.contains(case.expected), "{}: {error}", case.status);
        assert!(bucket.objects.lock().unwrap().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retries_after_zero_retry_after() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 20);

    let bucket = Arc::new(Bucket {
        retry_after_zero_once: true,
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
    let requests = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/{bucket}/{*key}",
            put(|State(requests): State<Arc<AtomicUsize>>| async move {
                if requests.fetch_add(1, Ordering::SeqCst) == 0 {
                    (StatusCode::SERVICE_UNAVAILABLE, [("retry-after", "1")]).into_response()
                } else {
                    StatusCode::UNAUTHORIZED.into_response()
                }
            }),
        )
        .with_state(Arc::clone(&requests));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 2);

    let config = config(source.path(), endpoint);
    let error = format!("{:#}", run(config).await.unwrap_err());

    assert!(error.contains("2 of 2 uploads failed"), "{error}");
    assert!(error.contains("401 Unauthorized"), "{error}");
    assert!(error.contains("aborted"), "{error}");
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}
