use aws_sdk_s3::config::{BehaviorVersion, Builder, Region, RequestChecksumCalculation};
use rusty_bot_objects::{adapter::validate_key, IoBudget, ObjectError, ObjectResult};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use crate::{S3Objects, MAX_STAGING_BYTES};
pub use aws_sdk_s3::config::{Credentials, ProvideCredentials};

/// An existing general-purpose bucket, optionally scoped to a slash-delimited
/// prefix. The caller controls credentials, resource lifecycle and IAM policy.
#[derive(Clone)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    /// None uses the AWS endpoint for this region. HTTP is allowed only for a
    /// literal loopback address (e.g. a development MinIO server).
    pub endpoint: Option<Url>,
    pub timeout: Duration,
}

impl S3Objects {
    pub fn new(
        config: S3Config,
        credentials: impl ProvideCredentials + 'static,
    ) -> ObjectResult<Self> {
        let client = config.client(credentials)?;
        let mut fingerprint = Sha256::new();
        for part in [
            config.endpoint.as_ref().map(Url::as_str).unwrap_or("aws"),
            &config.region,
            &config.bucket,
            &config.prefix,
        ] {
            fingerprint.update((part.len() as u64).to_be_bytes());
            fingerprint.update(part.as_bytes());
        }
        let prefix = if config.prefix.is_empty() {
            config.prefix
        } else {
            format!("{}/", config.prefix)
        };
        Ok(Self {
            client,
            bucket: config.bucket,
            prefix,
            scope: fingerprint.finalize().into(),
            timeout: config.timeout,
            staging: Arc::new(Semaphore::new(MAX_STAGING_BYTES)),
            disk_slots: Arc::new(Semaphore::new(2)),
        })
    }
}

impl S3Config {
    pub(crate) fn client(
        &self,
        credentials: impl ProvideCredentials + 'static,
    ) -> ObjectResult<aws_sdk_s3::Client> {
        use aws_sdk_s3::config::{retry::RetryConfig, timeout::TimeoutConfig};
        IoBudget::new(self.timeout, CancellationToken::new())?;
        valid_bucket(&self.bucket)?;
        validate_key(&self.prefix, true)?;
        if self.prefix.len() > 1022
            || self.prefix.starts_with('/')
            || self.prefix.ends_with('/')
            || self.prefix.contains("//")
            || !uri_key_is_safe(&self.prefix)
        {
            return Err(ObjectError::Invalid("S3 workspace prefix"));
        }
        if self.region.is_empty()
            || self.region.len() > 64
            || !self
                .region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(ObjectError::Invalid("S3 region"));
        }
        let mut builder = Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(self.region.clone()))
            .credentials_provider(credentials)
            .force_path_style(true)
            // A lost acknowledgement must not be turned into a second PUT.
            .retry_config(RetryConfig::standard().with_max_attempts(1))
            .timeout_config(
                TimeoutConfig::builder()
                    .operation_timeout(self.timeout)
                    .build(),
            );
        if let Some(endpoint) = &self.endpoint {
            validate_endpoint(endpoint)?;
            builder = builder
                .endpoint_url(endpoint.as_str())
                .request_checksum_calculation(RequestChecksumCalculation::WhenRequired);
        }
        Ok(aws_sdk_s3::Client::from_conf(builder.build()))
    }
}

pub(crate) fn uri_key_is_safe(key: &str) -> bool {
    // Prevent HTTP clients/proxies treating a data key as parent traversal or
    // another URL. Never normalize an unsupported key into a different object.
    !key.contains('\\') && !key.split('/').any(|part| matches!(part, "." | ".."))
}

fn valid_bucket(name: &str) -> ObjectResult<()> {
    let framed = name
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        && name
            .as_bytes()
            .last()
            .is_some_and(u8::is_ascii_alphanumeric);
    if !framed
        || !(3..=63).contains(&name.len())
        || name.contains("..")
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    {
        Err(ObjectError::Invalid("S3 bucket"))
    } else {
        Ok(())
    }
}

fn validate_endpoint(url: &Url) -> ObjectResult<()> {
    let loopback = match url.host() {
        Some(Host::Ipv4(addr)) => addr.is_loopback(),
        Some(Host::Ipv6(addr)) => addr.is_loopback(),
        _ => false,
    };
    if url.host().is_none()
        || !(url.scheme() == "https" || url.scheme() == "http" && loopback)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/"
    {
        return Err(ObjectError::Invalid("S3 endpoint"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_endpoints_are_origin_only_https_or_literal_loopback() {
        for url in [
            "https://s3.example.invalid",
            "http://127.0.0.1:9000",
            "http://[::1]:9000",
        ] {
            validate_endpoint(&Url::parse(url).unwrap()).unwrap();
        }
        for url in [
            "http://localhost",
            "http://192.0.2.10",
            "https://user@s3.example.invalid",
            "https://s3.example.invalid/a",
            "https://s3.example.invalid/?x=1",
        ] {
            assert!(validate_endpoint(&Url::parse(url).unwrap()).is_err());
        }
    }
}
