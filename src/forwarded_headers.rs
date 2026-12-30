use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, ensure};
use http::{HeaderMap, HeaderName};

const MAX_VALUES_PER_HEADER: usize = 16;
const MAX_SERIALIZED_BYTES: usize = 8192;

const DEFAULT_ALLOW_HEADERS: [&str; 5] = [
    "content-type",
    "accept",
    "accept-language",
    "content-language",
    "content-encoding",
];

const PROHIBITED_HEADERS: [&str; 10] = [
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-length",
];

pub struct HeaderPolicy {
    allow_headers: BTreeSet<String>,
}

// Variants carry no submitted names or values: safe for correlated diagnostics.
#[derive(Debug)]
pub enum HeaderError {
    InvalidText,
    TooManyValues,
    TooLarge,
}

impl HeaderPolicy {
    pub fn new(custom: Vec<String>) -> anyhow::Result<Self> {
        let mut allow_headers: BTreeSet<_> = DEFAULT_ALLOW_HEADERS
            .into_iter()
            .map(str::to_owned)
            .collect();
        for name in custom {
            ensure!(
                !name.contains('*'),
                "custom_allow_headers supports exact names, not wildcards"
            );
            let name = HeaderName::from_bytes(name.as_bytes())
                .context("invalid custom_allow_headers name")?;
            ensure!(
                !PROHIBITED_HEADERS.contains(&name.as_str()),
                "custom_allow_headers cannot enable transport/framing headers"
            );
            allow_headers.insert(name.as_str().to_owned());
        }
        Ok(Self { allow_headers })
    }

    pub fn serialize(&self, headers: &HeaderMap) -> Result<Option<String>, HeaderError> {
        // Sort names for reproducible compact JSON accounting; retain received value order.
        let mut forwarded = BTreeMap::new();
        for name in &self.allow_headers {
            // Parse options as bytes: a non-text excluded value must not fail forwarding.
            let connection_specific = headers
                .get_all("connection")
                .iter()
                .flat_map(|value| value.as_bytes().split(|byte| *byte == b','))
                .any(|option| option.trim_ascii().eq_ignore_ascii_case(name.as_bytes()));
            if connection_specific {
                continue;
            }
            let mut values = Vec::new();
            for value in headers.get_all(name.as_str()) {
                if values.len() == MAX_VALUES_PER_HEADER {
                    return Err(HeaderError::TooManyValues);
                }
                values.push(
                    std::str::from_utf8(value.as_bytes()).map_err(|_| HeaderError::InvalidText)?,
                );
            }
            if !values.is_empty() {
                forwarded.insert(name, values);
            }
        }
        if forwarded.is_empty() {
            return Ok(None);
        }
        let serialized =
            serde_json::to_string(&forwarded).expect("string header map is JSON serializable");
        if serialized.len() > MAX_SERIALIZED_BYTES {
            return Err(HeaderError::TooLarge);
        }
        Ok(Some(serialized))
    }
}
