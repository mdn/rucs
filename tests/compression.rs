mod common;

use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn omits_crc32c_when_disabled() {
    let source = tempfile::tempdir().unwrap();
    write_files(source.path(), 3);

    let bucket = Arc::new(Bucket::default());
    let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
    config.crc32c = false;
    run(config).await.unwrap();

    let objects = bucket.objects.lock().unwrap();
    assert_eq!(objects.len(), 3);
    assert!(objects.values().all(|object| object.hash.is_none()));
}

#[tokio::test(flavor = "multi_thread")]
async fn stores_compressible_files_with_content_encoding() {
    struct Case {
        compression: Compression,
        encoding: Option<&'static str>,
    }
    let cases = [
        Case {
            compression: Compression::None,
            encoding: None,
        },
        Case {
            compression: Compression::Gzip(1),
            encoding: Some("gzip"),
        },
        Case {
            compression: Compression::Zstd(3),
            encoding: Some("zstd"),
        },
    ];
    let html = "<p>page</p>".repeat(50);
    for case in cases {
        let source = tempfile::tempdir().unwrap();
        std::fs::write(source.path().join("index.html"), &html).unwrap();

        let bucket = Arc::new(Bucket::default());
        let mut config = config(source.path(), serve(Arc::clone(&bucket)).await);
        config.compression = case.compression;
        run(config).await.unwrap();

        let objects = bucket.objects.lock().unwrap();
        let object = &objects["deployments/1/index.html"];
        let label = format!("{:?}", case.compression);
        assert_eq!(object.content_encoding.as_deref(), case.encoding, "{label}");
        let decoded = match case.encoding {
            None => object.body.to_vec(),
            Some("gzip") => {
                let mut decoded = Vec::new();
                GzDecoder::new(&object.body[..])
                    .read_to_end(&mut decoded)
                    .unwrap();
                decoded
            }
            Some(_) => zstd::decode_all(&object.body[..]).unwrap(),
        };
        assert_eq!(decoded, html.as_bytes(), "{label}");
    }
}
