use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use flate2::write::GzEncoder;

use crate::config::Compression;

/// Formats that are already compressed, where compression only costs CPU.
const INCOMPRESSIBLE: &[&str] = &[
    "avif", "br", "gif", "gz", "ico", "jpeg", "jpg", "mp3", "mp4", "ogg", "pdf", "png", "webm",
    "webp", "woff", "woff2", "zip", "zst",
];

pub(crate) struct Payload {
    pub(crate) body: Bytes,
    pub(crate) raw_len: u64,
    /// `Content-Encoding` of `body`, if compressed.
    pub(crate) encoding: Option<&'static str>,
    /// Base64 big-endian CRC32C of `body`, as expected by `x-goog-hash`.
    pub(crate) crc32c: Option<String>,
}

fn should_compress(path: &Path) -> bool {
    path.extension()
        .and_then(|extension| extension.to_str())
        .is_none_or(|extension| {
            !INCOMPRESSIBLE
                .iter()
                .any(|known| extension.eq_ignore_ascii_case(known))
        })
}

pub(crate) fn prepare(path: &Path, compression: Compression, crc32c: bool) -> Result<Payload> {
    let raw = std::fs::read(path).with_context(|| format!("cannot read {}", path.display()))?;
    let raw_len = raw.len() as u64;
    let compression = if should_compress(path) {
        compression
    } else {
        Compression::None
    };
    let (body, encoding) = match compression {
        Compression::None => (raw, None),
        Compression::Gzip(level) => {
            let mut encoder = GzEncoder::new(
                Vec::with_capacity(raw.len() / 3),
                flate2::Compression::new(level),
            );
            encoder.write_all(&raw)?;
            (encoder.finish()?, Some("gzip"))
        }
        Compression::Zstd(level) => (zstd::bulk::compress(&raw, level)?, Some("zstd")),
    };
    Ok(Payload {
        crc32c: crc32c.then(|| checksum(&body)),
        body: body.into(),
        raw_len,
        encoding,
    })
}

fn checksum(body: &[u8]) -> String {
    STANDARD.encode(crc32c::crc32c(body).to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_is_base64_big_endian_crc32c() {
        let cases: [(&[u8], &str); 2] = [(b"", "AAAAAA=="), (b"123456789", "4waSgw==")];
        for (body, expected) in cases {
            assert_eq!(checksum(body), expected, "{body:?}");
        }
    }

    #[test]
    fn compression_skips_compressed_formats() {
        let cases = [
            ("index.html", true),
            ("index.json", true),
            ("contributors.txt", true),
            ("no-extension", true),
            ("photo.PNG", false),
            ("font.woff2", false),
        ];
        for (path, expected) in cases {
            assert_eq!(should_compress(Path::new(path)), expected, "{path}");
        }
    }
}
