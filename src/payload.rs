use std::path::PathBuf;

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;

pub(crate) struct Payload {
    pub(crate) body: Vec<u8>,
    /// Base64 big-endian CRC32C of `body`, as expected by `x-goog-hash`.
    pub(crate) crc32c: Option<String>,
}

/// A file to read, owned so that it can move to a blocking thread.
pub(crate) struct Prepare {
    pub(crate) path: PathBuf,
    pub(crate) crc32c: bool,
}

impl Prepare {
    pub(crate) fn run(self) -> Result<Payload> {
        let Prepare { path, crc32c } = self;
        let body =
            std::fs::read(&path).with_context(|| format!("cannot read {}", path.display()))?;
        Ok(Payload {
            crc32c: crc32c.then(|| checksum(&body)),
            body,
        })
    }
}

fn checksum(body: &[u8]) -> String {
    STANDARD.encode(crc32c::crc32c(body).to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_is_base64_big_endian_crc32c() {
        struct Case {
            body: &'static [u8],
            expected: &'static str,
        }
        let cases = [
            Case {
                body: b"",
                expected: "AAAAAA==",
            },
            Case {
                body: b"123456789",
                expected: "4waSgw==",
            },
        ];
        for case in cases {
            assert_eq!(checksum(case.body), case.expected, "{:?}", case.body);
        }
    }
}
