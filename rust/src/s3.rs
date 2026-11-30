//! S3-specific operations: SigV4 signing, XML listing, and Python-exposed functions.

/**
 * Copyright (C) 2026 Axis Communications AB, Lund, Sweden
 *
 * Use of this source code is governed by an MIT-style
 * license that can be found in the LICENSE file or at
 * https://opensource.org/licenses/MIT.
 */
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::SystemTime;

use aws_config::environment::region::EnvironmentVariableRegionProvider;
use aws_config::meta::region::RegionProviderChain;
use aws_config::profile::region::ProfileFileRegionProvider;
use aws_config::{BehaviorVersion, Region};
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_sigv4::http_request::{
    PercentEncodingMode, SignableBody, SignableRequest, SigningParams, SigningSettings,
    UriPathNormalizationMode, sign,
};
use aws_sigv4::sign::v4;
use bytes::Bytes;
use pyo3::exceptions::PyRuntimeError;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use quick_xml::Reader;
use quick_xml::{XmlVersion, events::Event};
use serde::{Deserialize, Serialize};

use crate::http::{do_request, extract_host, status_to_pyerr};
use crate::listing::{Keys, ListEntry, ListSink, Listing};
use crate::xml::{local_name, push_reference};
use futures::future::join_all;
use tokio::sync::Mutex as AsyncMutex;

// ---------------------------------------------------------------------------
// S3 credentials
// ---------------------------------------------------------------------------

pub(crate) struct S3Creds {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub session_token: Option<String>,
}

#[derive(Clone)]
struct S3AwsConfig {
    region: String,
    endpoint_url: Option<String>,
    credentials_provider: SharedCredentialsProvider,
}

static S3_AWS_CONFIGS: OnceLock<AsyncMutex<HashMap<String, S3AwsConfig>>> = OnceLock::new();

async fn s3_aws_config(
    profile: Option<String>,
    region_override: Option<String>,
) -> Result<S3AwsConfig, String> {
    let profile = profile.or_else(|| std::env::var("AWS_PROFILE").ok());
    let cache_key = format!(
        "{}|{}",
        profile.as_deref().unwrap_or_default(),
        region_override.as_deref().unwrap_or_default()
    );
    let configs = S3_AWS_CONFIGS.get_or_init(|| AsyncMutex::new(HashMap::new()));
    let mut configs = configs.lock().await;
    if let Some(config) = configs.get(&cache_key) {
        return Ok(config.clone());
    }

    // Resolve region WITHOUT IMDS: explicit override > AWS_REGION env > profile.
    // The loader must then receive a *concrete* region: an unset region makes the
    // credentials chain probe EC2 IMDS during load() (a ~3s timeout off-EC2), which
    // is pointless when a custom endpoint_url is configured (S3-compatible stores).
    let region_no_imds: Option<Region> = match &region_override {
        Some(region) => Some(Region::new(region.clone())),
        None => {
            RegionProviderChain::first_try(EnvironmentVariableRegionProvider::new())
                .or_else(ProfileFileRegionProvider::default())
                .region()
                .await
        }
    };

    // First load with a concrete placeholder region (no IMDS) to read endpoint_url.
    let probe_region = region_no_imds
        .clone()
        .unwrap_or_else(|| Region::new("us-east-1"));
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).region(probe_region);
    if let Some(profile) = &profile {
        loader = loader.profile_name(profile);
    }
    let sdk_config = loader.load().await;
    let endpoint_url = sdk_config.endpoint_url().map(str::to_string);

    // Preserve IMDS: only a genuine real-AWS target (no endpoint, no configured
    // region) consults the IMDS region provider; then reload so the credentials
    // chain is built against the IMDS-resolved region.
    let (region, sdk_config) = if let Some(region) = region_no_imds {
        (region.as_ref().to_string(), sdk_config)
    } else if endpoint_url.is_some() {
        ("us-east-1".to_string(), sdk_config)
    } else {
        match RegionProviderChain::default_provider().region().await {
            Some(imds_region) => {
                let mut loader =
                    aws_config::defaults(BehaviorVersion::latest()).region(imds_region.clone());
                if let Some(profile) = &profile {
                    loader = loader.profile_name(profile);
                }
                (imds_region.as_ref().to_string(), loader.load().await)
            }
            None => ("us-east-1".to_string(), sdk_config),
        }
    };
    let config = S3AwsConfig {
        region,
        endpoint_url,
        credentials_provider: sdk_config
            .credentials_provider()
            .ok_or_else(|| "AWS credential provider chain is unavailable".to_string())?,
    };
    configs.insert(cache_key, config.clone());
    Ok(config)
}

/// Resolve credentials using the AWS SDK's cached default provider chain.
#[pyfunction]
pub fn s3_get_credentials<'py>(
    py: Python<'py>,
    region_override: Option<String>,
    access_key: Option<String>,
    secret_key: Option<String>,
    session_token: Option<String>,
    profile: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let config = s3_aws_config(profile, region_override)
            .await
            .map_err(PyRuntimeError::new_err)?;
        let resolved = match (access_key, secret_key) {
            (Some(access_key), Some(secret_key)) => (access_key, secret_key, session_token),
            _ => {
                let credentials = config
                    .credentials_provider
                    .provide_credentials()
                    .await
                    .map_err(|error| {
                        PyRuntimeError::new_err(format!("AWS credentials: {error}"))
                    })?;
                (
                    credentials.access_key_id().to_string(),
                    credentials.secret_access_key().to_string(),
                    credentials.session_token().map(str::to_string),
                )
            }
        };
        Ok((
            resolved.0,
            resolved.1,
            resolved.2,
            config.region,
            config.endpoint_url,
        ))
    })
}

// ---------------------------------------------------------------------------
// SigV4 signing
// ---------------------------------------------------------------------------

fn encode_s3_path(path: &str) -> String {
    path.split('/')
        .map(|segment| urlencoding::encode(segment).into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn s3_signing_settings() -> SigningSettings {
    let mut settings = SigningSettings::default();
    settings.percent_encoding_mode = PercentEncodingMode::Single;
    settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
    settings
}

fn sign_request(
    creds: &S3Creds,
    method: &str,
    path: &str,
    query: &[(String, String)],
    headers: &mut Vec<(String, String)>,
    body: SignableBody<'_>,
) -> Result<String, String> {
    let path = encode_s3_path(path);
    let query_string: String = query
        .iter()
        .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
        .collect::<Vec<_>>()
        .join("&");

    let url = if query_string.is_empty() {
        format!("{}/{}{}", creds.endpoint, creds.bucket, path)
    } else {
        format!(
            "{}/{}{}?{}",
            creds.endpoint, creds.bucket, path, query_string
        )
    };

    let credentials = Credentials::new(
        &creds.access_key,
        &creds.secret_key,
        creds.session_token.clone(),
        None,
        "asanypath",
    );

    let identity = credentials.into();
    let settings = s3_signing_settings();
    let signing_params = v4::SigningParams::builder()
        .identity(&identity)
        .region(&creds.region)
        .name("s3")
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .map_err(|e| format!("S3 signing params: {e}"))?;

    let signing_params = SigningParams::V4(signing_params);

    let mut builder = http::Request::builder().method(method).uri(&url);
    for (k, v) in headers.iter() {
        builder = builder.header(k.as_str(), v.as_str());
    }
    let mut http_req = builder
        .body("")
        .map_err(|e| format!("S3 build request: {e}"))?;

    let signable = SignableRequest::new(
        http_req.method().as_str(),
        http_req.uri().to_string(),
        http_req
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_str().unwrap_or(""))),
        body,
    )
    .map_err(|e| format!("S3 signable request: {e}"))?;

    let (signing_instructions, _signature) = sign(signable, &signing_params)
        .map_err(|e| format!("S3 signing: {e}"))?
        .into_parts();
    signing_instructions.apply_to_request_http1x(&mut http_req);

    headers.clear();
    for (k, v) in http_req.headers().iter() {
        headers.push((k.to_string(), v.to_str().unwrap_or("").to_string()));
    }

    Ok(url)
}

// ---------------------------------------------------------------------------
// S3-specific signed request (wraps shared do_request + SigV4)
// ---------------------------------------------------------------------------

async fn do_s3_request(
    creds: &S3Creds,
    method: &str,
    path: &str,
    query: &[(String, String)],
    body_bytes: Option<Bytes>,
    use_h2: bool,
    extra_headers: &[(String, String)],
) -> Result<(reqwest::StatusCode, Bytes, HashMap<String, String>), String> {
    let signable_body = SignableBody::UnsignedPayload;

    let mut headers = vec![
        ("host".to_string(), extract_host(&creds.endpoint)),
        (
            "x-amz-content-sha256".to_string(),
            "UNSIGNED-PAYLOAD".to_string(),
        ),
    ];
    if let Some(ref b) = body_bytes {
        headers.push(("content-length".to_string(), b.len().to_string()));
    }
    if let Some(ref token) = creds.session_token {
        headers.push(("x-amz-security-token".to_string(), token.clone()));
    }
    for h in extra_headers {
        headers.push(h.clone());
    }
    let url = sign_request(creds, method, path, query, &mut headers, signable_body)?;

    do_request(method, &url, &headers, body_bytes, use_h2).await
}

// ---------------------------------------------------------------------------
// XML listing parser
// ---------------------------------------------------------------------------

pub(crate) fn parse_listing_page(body: &[u8], listing: &mut impl ListSink) -> Option<String> {
    // Untrimmed: keys may start or end with spaces. Text is only read inside
    // leaf elements, so whitespace between elements is never used.
    let mut reader = Reader::from_reader(body);

    let mut buf = Vec::with_capacity(256);
    let mut text = String::new();
    let mut in_contents = false;
    let mut in_prefixes = false;
    let mut key = String::new();
    let mut size = None;
    let mut modified = None;
    let mut continuation_token = None;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = e.name();
                match local_name(name.as_ref()) {
                    "Contents" => {
                        in_contents = true;
                        key.clear();
                        size = None;
                        modified = None;
                    }
                    "CommonPrefixes" => in_prefixes = true,
                    _ => {}
                }
                text.clear();
            }
            Ok(Event::Text(e)) => text.push_str(&e.xml10_content()),
            Ok(Event::GeneralRef(e)) => push_reference(&mut text, &e),
            Ok(Event::End(e)) => {
                let name = e.name();
                match local_name(name.as_ref()) {
                    "Key" if in_contents => key = std::mem::take(&mut text),
                    "Size" if in_contents => size = text.parse().ok(),
                    "LastModified" if in_contents => modified = Some(std::mem::take(&mut text)),
                    "Contents" => {
                        in_contents = false;
                        listing.add_object(&key, size, modified.take());
                    }
                    "Prefix" if in_prefixes => listing.add_prefix(&text),
                    "CommonPrefixes" => in_prefixes = false,
                    "NextContinuationToken" if !text.is_empty() => {
                        continuation_token = Some(std::mem::take(&mut text));
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
        buf.clear();
    }

    continuation_token
}

// ---------------------------------------------------------------------------
// Helpers to build S3Creds from Python keyword args
// ---------------------------------------------------------------------------

macro_rules! s3_creds {
    ($endpoint:expr, $bucket:expr, $region:expr,
     $access_key:expr, $secret_key:expr, $session_token:expr) => {
        S3Creds {
            endpoint: $endpoint,
            bucket: $bucket,
            region: $region,
            access_key: $access_key,
            secret_key: $secret_key,
            session_token: $session_token,
        }
    };
}

// ---------------------------------------------------------------------------
// CloudBackend trait implementation
// ---------------------------------------------------------------------------

use crate::backend::CloudBackend;

impl CloudBackend for S3Creds {
    fn do_request(
        &self,
        method: &str,
        path: &str,
        body: Option<Bytes>,
        use_h2: bool,
        extra_headers: &[(String, String)],
    ) -> impl std::future::Future<Output = Result<(reqwest::StatusCode, Bytes), String>> {
        let extras = extra_headers.to_vec();
        async move {
            let s3_path = format!("/{}", path);
            let (status, body, _headers) =
                do_s3_request(self, method, &s3_path, &[], body, use_h2, &extras).await?;
            Ok((status, body))
        }
    }

    fn do_request_with_headers(
        &self,
        method: &str,
        path: &str,
        body: Option<Bytes>,
        use_h2: bool,
    ) -> impl std::future::Future<
        Output = Result<(reqwest::StatusCode, Bytes, HashMap<String, String>), String>,
    > {
        async move {
            let s3_path = format!("/{}", path);
            do_s3_request(self, method, &s3_path, &[], body, use_h2, &[]).await
        }
    }

    fn error_path(&self, path: &str) -> String {
        format!("s3://{}/{}", self.bucket, path)
    }

    fn put(
        &self,
        path: &str,
        data: Bytes,
        options: &crate::backend::UploadOptions,
        use_h2: bool,
    ) -> impl std::future::Future<Output = Result<(), PyErr>> {
        let options = options.clone();
        async move {
            crate::backend::require_empty_provider(&options)?;
            let headers = crate::backend::user_headers(&options)?;
            let query = options.query.into_iter().collect::<Vec<_>>();
            let s3_path = format!("/{path}");
            let (status, body, _) =
                do_s3_request(self, "PUT", &s3_path, &query, Some(data), use_h2, &headers)
                    .await
                    .map_err(PyRuntimeError::new_err)?;
            if !status.is_success() {
                return Err(status_to_pyerr(status, &self.error_path(path), &body));
            }
            Ok(())
        }
    }

    // Override: S3 server-side copy via PUT + signed x-amz-copy-source header.
    fn copy(
        &self,
        src: &str,
        dst: &str,
        options: &crate::backend::UploadOptions,
        use_h2: bool,
    ) -> impl std::future::Future<Output = Result<(), PyErr>> {
        let options = options.clone();
        async move {
            crate::backend::require_empty_provider(&options)?;
            let encoded_src = encode_s3_path(src);
            let copy_source = format!("/{}/{}", self.bucket, encoded_src);
            let dst_path = format!("/{}", dst);
            let mut headers = vec![
                ("host".to_string(), extract_host(&self.endpoint)),
                (
                    "x-amz-content-sha256".to_string(),
                    "UNSIGNED-PAYLOAD".to_string(),
                ),
                ("x-amz-copy-source".to_string(), copy_source),
            ];
            if let Some(ref token) = self.session_token {
                headers.push(("x-amz-security-token".to_string(), token.clone()));
            }
            if crate::backend::user_headers(&options)?
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("x-amz-copy-source"))
            {
                return Err(PyValueError::new_err(
                    "destination_backend_options cannot override x-amz-copy-source",
                ));
            }
            crate::backend::merge_user_headers(&mut headers, &options)?;
            let url = sign_request(
                self,
                "PUT",
                &dst_path,
                &options.query.into_iter().collect::<Vec<_>>(),
                &mut headers,
                SignableBody::UnsignedPayload,
            )
            .map_err(PyRuntimeError::new_err)?;
            let (status, body, _headers) = do_request("PUT", &url, &headers, None, use_h2)
                .await
                .map_err(|e| PyRuntimeError::new_err(e))?;
            if !status.is_success() {
                return Err(status_to_pyerr(status, &self.error_path(dst), &body));
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Internal async helpers (used by both single + batch pyfunctions)
// ---------------------------------------------------------------------------

/// Fetch one ListObjectsV2 page into `sink`; returns the next continuation token.
/// Without `delimiter` the page holds every key at any depth.
async fn s3_list_page(
    creds: &S3Creds,
    search_prefix: &str,
    delimiter: bool,
    token: Option<String>,
    use_h2: bool,
    sink: &mut impl ListSink,
) -> Result<Option<String>, PyErr> {
    let mut query = vec![
        ("list-type".to_string(), "2".to_string()),
        ("prefix".to_string(), search_prefix.to_string()),
    ];
    if delimiter {
        query.push(("delimiter".to_string(), "/".to_string()));
    }
    if let Some(token) = token {
        query.push(("continuation-token".to_string(), token));
    }
    let (status, body, _headers) = do_s3_request(creds, "GET", "", &query, None, use_h2, &[])
        .await
        .map_err(PyRuntimeError::new_err)?;
    if !status.is_success() {
        return Err(status_to_pyerr(
            status,
            &format!("s3://{}/{}", creds.bucket, search_prefix),
            &body,
        ));
    }
    Ok(parse_listing_page(&body, sink))
}

async fn do_s3_list(creds: &S3Creds, prefix: &str, use_h2: bool) -> Result<Vec<ListEntry>, PyErr> {
    let mut listing = Listing::new(format!("s3://{}", creds.bucket), prefix);
    let search_prefix = listing.search_prefix().to_string();
    let mut token = None;
    loop {
        token = s3_list_page(creds, &search_prefix, true, token, use_h2, &mut listing).await?;
        if token.is_none() {
            return Ok(listing.finish());
        }
    }
}

impl crate::backend::TreeDelete for S3Creds {
    async fn list_keys_page(
        &self,
        search_prefix: &str,
        token: Option<String>,
        use_h2: bool,
    ) -> Result<(Vec<String>, Option<String>), PyErr> {
        let mut keys = Keys::default();
        let next = s3_list_page(self, search_prefix, false, token, use_h2, &mut keys).await?;
        Ok((keys.0, next))
    }

    /// One DeleteObjects request per 1000 keys; keys an XML body cannot carry
    /// are deleted one by one.
    async fn delete_keys(&self, keys: Vec<String>, use_h2: bool) -> Result<(), PyErr> {
        let (bulk, single): (Vec<_>, Vec<_>) = keys.into_iter().partition(|key| xml_text(key));
        crate::backend::delete_each(self, single, use_h2).await?;
        let batches: Vec<_> = bulk
            .chunks(DELETE_OBJECTS_MAX)
            .map(|chunk| delete_objects(self, chunk, use_h2))
            .collect();
        crate::backend::run_batches(batches).await
    }
}

/// Keys per DeleteObjects request (the S3 maximum).
const DELETE_OBJECTS_MAX: usize = 1000;

/// Whether `value` can be XML 1.0 character data (escaped as needed).
fn xml_text(value: &str) -> bool {
    !value.chars().any(|c| {
        (c < ' ' && !matches!(c, '\t' | '\n' | '\r')) || c == '\u{FFFE}' || c == '\u{FFFF}'
    })
}

/// Delete up to 1000 keys with one DeleteObjects request. Keys that do not
/// exist count as deleted; the first per-key error is raised.
async fn delete_objects(creds: &S3Creds, keys: &[String], use_h2: bool) -> Result<(), PyErr> {
    let mut body = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Quiet>true</Quiet>"#,
    );
    for key in keys {
        body.push_str("<Object><Key>");
        body.push_str(&xml_escape(key));
        body.push_str("</Key></Object>");
    }
    body.push_str("</Delete>");
    use base64::Engine;
    use md5::Digest;
    let checksum = base64::engine::general_purpose::STANDARD.encode(md5::Md5::digest(&body));
    let headers = [
        ("content-md5".to_string(), checksum),
        ("content-type".to_string(), "application/xml".to_string()),
    ];
    let query = [("delete".to_string(), String::new())];
    let (status, response, _) = do_s3_request(
        creds,
        "POST",
        "",
        &query,
        Some(Bytes::from(body)),
        use_h2,
        &headers,
    )
    .await
    .map_err(PyRuntimeError::new_err)?;
    let bucket = format!("s3://{}", creds.bucket);
    if !status.is_success() {
        return Err(status_to_pyerr(status, &bucket, &response));
    }
    match parse_delete_errors(&response).into_iter().next() {
        None => Ok(()),
        Some((key, code)) => {
            let path = format!("{bucket}/{key}");
            Err(match code.as_str() {
                "AccessDenied" => status_to_pyerr(reqwest::StatusCode::FORBIDDEN, &path, &[]),
                _ => PyRuntimeError::new_err(format!("{code}: '{path}'")),
            })
        }
    }
}

/// `(key, code)` of each `<Error>` in a DeleteObjects response, except keys
/// that were already gone.
fn parse_delete_errors(body: &[u8]) -> Vec<(String, String)> {
    let mut reader = Reader::from_reader(body);
    let mut buf = Vec::new();
    let mut errors = Vec::new();
    let (mut in_error, mut tag, mut key, mut code) =
        (false, String::new(), String::new(), String::new());
    loop {
        let target = match tag.as_str() {
            "Key" if in_error => Some(&mut key),
            "Code" if in_error => Some(&mut code),
            _ => None,
        };
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                tag = local_name(e.name().as_ref()).to_string();
                if tag == "Error" {
                    in_error = true;
                    key.clear();
                    code.clear();
                }
            }
            Ok(Event::Text(e)) => {
                if let Some(target) = target {
                    target.push_str(&e.xml10_content());
                }
            }
            Ok(Event::GeneralRef(e)) => {
                if let Some(target) = target {
                    push_reference(target, &e);
                }
            }
            Ok(Event::End(e)) => {
                if local_name(e.name().as_ref()) == "Error" {
                    in_error = false;
                    if code != "NoSuchKey" {
                        errors.push((std::mem::take(&mut key), std::mem::take(&mut code)));
                    }
                }
                tag.clear();
            }
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
        buf.clear();
    }
    errors
}

/// List all buckets (service-level ListBuckets). Returns bare bucket names.
async fn do_s3_list_buckets(creds: &S3Creds, use_h2: bool) -> Result<Vec<String>, PyErr> {
    let (status, body, _headers) = do_s3_request(creds, "GET", "", &[], None, use_h2, &[])
        .await
        .map_err(|e| PyRuntimeError::new_err(e))?;

    if !status.is_success() {
        return Err(status_to_pyerr(status, "s3://", &body));
    }

    let mut reader = Reader::from_reader(body.as_ref());
    reader.config_mut().trim_text(true);
    let mut buf = Vec::with_capacity(256);
    let mut in_bucket = false;
    let mut in_name = false;
    let mut text_buf = String::new();
    let mut out = Vec::new();

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => match local_name(e.name().as_ref()) {
                "Bucket" => in_bucket = true,
                "Name" if in_bucket => {
                    in_name = true;
                    text_buf.clear();
                }
                _ => {}
            },
            Ok(Event::Text(e)) => {
                if in_name {
                    text_buf.push_str(&e.xml10_content());
                }
            }
            Ok(Event::End(e)) => match local_name(e.name().as_ref()) {
                "Name" if in_name => {
                    in_name = false;
                    if !text_buf.is_empty() {
                        out.push(text_buf.clone());
                    }
                }
                "Bucket" => in_bucket = false,
                _ => {}
            },
            Ok(Event::Eof) => break,
            Err(_) => break,
            _ => {}
        }
        buf.clear();
    }

    Ok(out)
}

async fn do_s3_is_dir(creds: &S3Creds, prefix: &str, use_h2: bool) -> Result<bool, PyErr> {
    let exact_key = prefix.trim_matches('/').to_string();
    let search_prefix = if exact_key.is_empty() {
        String::new()
    } else {
        format!("{}/", exact_key)
    };

    let query = vec![
        ("list-type".to_string(), "2".to_string()),
        ("prefix".to_string(), search_prefix.clone()),
        ("delimiter".to_string(), "/".to_string()),
        ("max-keys".to_string(), "1".to_string()),
    ];

    let (status, body, _headers) = do_s3_request(creds, "GET", "", &query, None, use_h2, &[])
        .await
        .map_err(|e| PyRuntimeError::new_err(e))?;

    if !status.is_success() {
        return Err(status_to_pyerr(
            status,
            &format!("s3://{}/{}", creds.bucket, search_prefix),
            &body,
        ));
    }

    let mut reader = Reader::from_reader(body.as_ref());
    reader.config_mut().trim_text(true);
    let mut buf = Vec::with_capacity(256);
    let mut in_tag: Option<String> = None;
    let mut text_buf = String::new();

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = e.name();
                let local = local_name(name.as_ref());
                if local == "Key" || local == "Prefix" {
                    in_tag = Some(local.to_string());
                    text_buf.clear();
                }
            }
            Ok(Event::Text(e)) => {
                if in_tag.is_some() {
                    text_buf.push_str(&e.xml10_content());
                }
            }
            Ok(Event::End(_)) => {
                if let Some(tag) = in_tag.take() {
                    let found = &text_buf;
                    if found.is_empty() {
                        continue;
                    }
                    match tag.as_str() {
                        "Prefix" => {
                            if found != &search_prefix && found.starts_with(&search_prefix) {
                                return Ok(true);
                            }
                        }
                        "Key" => {
                            if found.starts_with(&search_prefix)
                                && found.trim_end_matches('/') != exact_key
                            {
                                return Ok(true);
                            }
                        }
                        _ => {}
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => break,
            _ => {}
        }
        buf.clear();
    }

    Ok(false)
}

#[derive(Serialize)]
struct S3AclGrant {
    principal: String,
    permission: String,
}

#[derive(Serialize)]
struct S3Acl {
    owner: Option<String>,
    grants: Vec<S3AclGrant>,
}

#[derive(Deserialize)]
struct S3AclInput {
    owner: String,
    grants: Vec<S3AclGrantInput>,
}

#[derive(Deserialize)]
struct S3AclGrantInput {
    principal: String,
    permission: String,
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn parse_s3_acl(body: &[u8]) -> S3Acl {
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    let mut buffer = Vec::with_capacity(256);
    let mut owner = None;
    let mut grants = Vec::new();
    let mut current_grant: Option<(Option<String>, Option<String>)> = None;
    let mut grantee_kind = "canonical-user".to_string();
    let mut in_owner = false;
    let mut in_grantee = false;
    let mut field: Option<String> = None;

    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(element)) => {
                let element_name = element.name();
                let name = local_name(element_name.as_ref());
                match name {
                    "Owner" => in_owner = true,
                    "Grant" => current_grant = Some((None, None)),
                    "Grantee" => {
                        in_grantee = true;
                        grantee_kind = "canonical-user".to_string();
                        for attribute in element.attributes().flatten() {
                            if attribute.key.as_ref().ends_with("type") {
                                if let Ok(value) =
                                    attribute.normalized_value(XmlVersion::Implicit1_0)
                                {
                                    grantee_kind = value.into_owned().to_ascii_lowercase();
                                }
                            }
                        }
                    }
                    "ID" if in_owner || in_grantee => field = Some("ID".to_string()),
                    "URI" if in_grantee => field = Some("URI".to_string()),
                    "EmailAddress" if in_grantee => field = Some("EmailAddress".to_string()),
                    "Permission" if current_grant.is_some() => {
                        field = Some("Permission".to_string())
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(text)) => {
                let Some(field_name) = field.as_deref() else {
                    buffer.clear();
                    continue;
                };
                let value = text.xml10_content();
                if in_owner && field_name == "ID" {
                    owner = Some(value.into_owned());
                } else if let Some((principal, permission)) = current_grant.as_mut() {
                    match field_name {
                        "Permission" => *permission = Some(value.into_owned()),
                        "ID" | "URI" | "EmailAddress" if in_grantee => {
                            *principal = Some(format!("{}:{}", grantee_kind, value));
                        }
                        _ => {}
                    }
                }
            }
            Ok(Event::End(element)) => match local_name(element.name().as_ref()) {
                "Owner" => in_owner = false,
                "Grantee" => in_grantee = false,
                "Grant" => {
                    if let Some((Some(principal), Some(permission))) = current_grant.take() {
                        grants.push(S3AclGrant {
                            principal,
                            permission,
                        });
                    }
                }
                "ID" | "URI" | "EmailAddress" | "Permission" => field = None,
                _ => {}
            },
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
        buffer.clear();
    }
    S3Acl { owner, grants }
}

async fn do_s3_get_acl(creds: &S3Creds, key: &str) -> Result<String, PyErr> {
    let path = format!("/{key}");
    let query = [("acl".to_string(), String::new())];
    let (status, body, _) = do_s3_request(creds, "GET", &path, &query, None, false, &[])
        .await
        .map_err(PyRuntimeError::new_err)?;
    if !status.is_success() {
        return Err(status_to_pyerr(status, &creds.error_path(key), &body));
    }
    sonic_rs::to_string(&parse_s3_acl(&body))
        .map_err(|error| PyRuntimeError::new_err(format!("could not serialize S3 ACL: {error}")))
}

async fn do_s3_put_acl(creds: &S3Creds, key: &str, acl_json: &str) -> Result<(), PyErr> {
    let acl: S3AclInput = sonic_rs::from_str(acl_json)
        .map_err(|error| PyValueError::new_err(format!("invalid S3 ACL: {error}")))?;
    let mut xml = format!(
        "<AccessControlPolicy xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner><ID>{}</ID></Owner><AccessControlList>",
        xml_escape(&acl.owner)
    );
    for grant in acl.grants {
        let (kind, identifier) = grant.principal.split_once(':').ok_or_else(|| {
            PyValueError::new_err("S3 ACL grant principal must have a kind prefix")
        })?;
        let (type_name, element_name) = match kind {
            "canonical-user" | "canonicaluser" => ("CanonicalUser", "ID"),
            "email" | "emailaddress" => ("AmazonCustomerByEmail", "EmailAddress"),
            "uri" | "group" => ("Group", "URI"),
            _ => {
                return Err(PyValueError::new_err(format!(
                    "unsupported S3 ACL principal: {kind}"
                )));
            }
        };
        xml.push_str(&format!(
            "<Grant><Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"{type_name}\"><{element_name}>{}</{element_name}></Grantee><Permission>{}</Permission></Grant>",
            xml_escape(identifier),
            xml_escape(&grant.permission),
        ));
    }
    xml.push_str("</AccessControlList></AccessControlPolicy>");
    let path = format!("/{key}");
    let query = [("acl".to_string(), String::new())];
    let headers = [("content-type".to_string(), "application/xml".to_string())];
    let (status, body, _) = do_s3_request(
        creds,
        "PUT",
        &path,
        &query,
        Some(Bytes::from(xml)),
        false,
        &headers,
    )
    .await
    .map_err(PyRuntimeError::new_err)?;
    if !status.is_success() {
        return Err(status_to_pyerr(status, &creds.error_path(key), &body));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Python-exposed single-op async functions
// ---------------------------------------------------------------------------

/// Check if a prefix has any children (is a "directory").
#[pyfunction]
pub fn s3_is_dir<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    prefix: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        do_s3_is_dir(&creds, &prefix, false).await
    })
}

/// Fetch an object's S3 ACL as JSON with its owner and grant list.
#[pyfunction]
pub fn s3_get_acl<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    key: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        do_s3_get_acl(&creds, &key).await
    })
}

/// Replace an object's complete S3 ACL from a JSON policy document.
#[pyfunction]
pub fn s3_put_acl<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    key: String,
    acl_json: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
) -> PyResult<Bound<'py, PyAny>> {
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        do_s3_put_acl(&creds, &key, &acl_json).await
    })
}

// ---------------------------------------------------------------------------
// Python-exposed batch async functions
// ---------------------------------------------------------------------------

/// Get multiple objects concurrently. Returns list of byte vectors.
#[pyfunction]
pub fn s3_get_batch<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    keys: Vec<String>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        batch_collect!(creds, keys, h2, get)
    })
}

/// HEAD multiple objects concurrently. Returns list of header dicts.
#[pyfunction]
pub fn s3_head_batch<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    keys: Vec<String>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        batch_collect!(creds, keys, h2, head)
    })
}

/// PUT multiple objects concurrently.
#[pyfunction]
pub fn s3_put_batch<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    items: Vec<(String, Vec<u8>, String)>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        batch_put!(creds, items, h2)
    })
}

// ---------------------------------------------------------------------------
// Multipart upload primitives (sequencing/concurrency orchestrated from Python)
// ---------------------------------------------------------------------------

/// Extract the `<UploadId>` text from an InitiateMultipartUpload response.
fn parse_upload_id(body: &[u8]) -> Result<String, PyErr> {
    let mut reader = Reader::from_reader(body);
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut in_id = false;
    let mut text = String::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = e.name();
                if local_name(name.as_ref()) == "UploadId" {
                    in_id = true;
                    text.clear();
                }
            }
            Ok(Event::Text(e)) if in_id => text.push_str(&e.xml10_content()),
            Ok(Event::End(_)) if in_id => return Ok(text.clone()),
            Ok(Event::Eof) | Err(_) => break,
            _ => {}
        }
        buf.clear();
    }
    Err(PyRuntimeError::new_err(
        "S3 CreateMultipartUpload: no UploadId in response",
    ))
}

/// Initiate a multipart upload; returns the UploadId.
#[pyfunction]
#[pyo3(signature = (endpoint, bucket, key, region, access_key, secret_key, session_token=None, options_json=None, use_h2=None))]
pub fn s3_create_multipart<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    key: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    options_json: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        let options: crate::backend::UploadOptions =
            sonic_rs::from_str(&options_json.unwrap_or_else(|| "{}".to_string()))
                .map_err(|e| PyValueError::new_err(format!("invalid backend_options: {e}")))?;
        crate::backend::require_empty_provider(&options)?;
        let mut extra = crate::backend::user_headers(&options)?;
        extra.push(("content-length".to_string(), "0".to_string()));
        let s3_path = format!("/{key}");
        let query = vec![("uploads".to_string(), String::new())];
        let (status, body, _h) = do_s3_request(&creds, "POST", &s3_path, &query, None, h2, &extra)
            .await
            .map_err(PyRuntimeError::new_err)?;
        if !status.is_success() {
            return Err(status_to_pyerr(status, &creds.error_path(&key), &body));
        }
        parse_upload_id(&body)
    })
}

/// Upload one part; returns its ETag (used to complete the upload).
#[pyfunction]
#[pyo3(signature = (endpoint, bucket, key, upload_id, part_number, data, region, access_key, secret_key, session_token=None, use_h2=None))]
pub fn s3_upload_part<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    key: String,
    upload_id: String,
    part_number: u32,
    data: PyBackedBytes,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        let s3_path = format!("/{key}");
        let query = vec![
            ("partNumber".to_string(), part_number.to_string()),
            ("uploadId".to_string(), upload_id),
        ];
        let (status, body, headers) = do_s3_request(
            &creds,
            "PUT",
            &s3_path,
            &query,
            Some(Bytes::from_owner(data)),
            h2,
            &[],
        )
        .await
        .map_err(PyRuntimeError::new_err)?;
        if !status.is_success() {
            return Err(status_to_pyerr(status, &creds.error_path(&key), &body));
        }
        Ok(headers.get("etag").cloned().unwrap_or_default())
    })
}

/// Complete a multipart upload from the collected `(part_number, etag)` pairs.
#[pyfunction]
#[pyo3(signature = (endpoint, bucket, key, upload_id, parts, region, access_key, secret_key, session_token=None, use_h2=None))]
pub fn s3_complete_multipart<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    key: String,
    upload_id: String,
    parts: Vec<(u32, String)>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        let mut xml = String::from("<CompleteMultipartUpload>");
        for (n, etag) in &parts {
            xml.push_str(&format!(
                "<Part><PartNumber>{n}</PartNumber><ETag>{etag}</ETag></Part>"
            ));
        }
        xml.push_str("</CompleteMultipartUpload>");
        let s3_path = format!("/{key}");
        let query = vec![("uploadId".to_string(), upload_id)];
        let extra = vec![("content-type".to_string(), "application/xml".to_string())];
        let (status, body, _h) = do_s3_request(
            &creds,
            "POST",
            &s3_path,
            &query,
            Some(Bytes::from(xml.into_bytes())),
            h2,
            &extra,
        )
        .await
        .map_err(PyRuntimeError::new_err)?;
        if !status.is_success() {
            return Err(status_to_pyerr(status, &creds.error_path(&key), &body));
        }
        // S3 may return 200 OK with an <Error> body when completion fails.
        if body.windows(7).any(|w| w == b"<Error>") {
            return Err(PyRuntimeError::new_err(format!(
                "S3 CompleteMultipartUpload failed: {}",
                String::from_utf8_lossy(&body)
            )));
        }
        Ok(())
    })
}

/// Abort a multipart upload, discarding any uploaded parts.
#[pyfunction]
#[pyo3(signature = (endpoint, bucket, key, upload_id, region, access_key, secret_key, session_token=None, use_h2=None))]
pub fn s3_abort_multipart<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    key: String,
    upload_id: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        let s3_path = format!("/{key}");
        let query = vec![("uploadId".to_string(), upload_id)];
        let (status, body, _h) = do_s3_request(&creds, "DELETE", &s3_path, &query, None, h2, &[])
            .await
            .map_err(PyRuntimeError::new_err)?;
        if !status.is_success() {
            return Err(status_to_pyerr(status, &creds.error_path(&key), &body));
        }
        Ok(())
    })
}

/// Copy multiple objects concurrently (server-side). Pairs are `(src_key, dst_key)`.
#[pyfunction]
pub fn s3_copy_batch<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    pairs: Vec<(String, String)>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    options_json: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        batch_copy!(
            creds,
            pairs,
            options_json.unwrap_or_else(|| "{}".to_string()),
            h2
        )
    })
}

/// DELETE multiple objects concurrently.
#[pyfunction]
pub fn s3_delete_batch<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    keys: Vec<String>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        batch_fire!(creds, keys, h2, delete)
    })
}

/// Delete every object under `prefix`.
#[pyfunction]
pub fn s3_delete_tree<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    prefix: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        crate::backend::TreeDelete::delete_tree(&creds, &prefix, h2).await
    })
}

/// Check existence of multiple objects concurrently. Returns list of bools.
#[pyfunction]
pub fn s3_exists_batch<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    keys: Vec<String>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        batch_collect!(creds, keys, h2, exists)
    })
}

/// List multiple prefixes concurrently. Returns `(uri, is_dir, size, modified)` lists.
#[pyfunction]
pub fn s3_list_batch<'py>(
    py: Python<'py>,
    endpoint: String,
    bucket: String,
    prefixes: Vec<String>,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
            session_token
        );
        let futs: Vec<_> = prefixes.iter().map(|p| do_s3_list(&creds, p, h2)).collect();
        let results = join_all(futs).await;
        let mut out = Vec::with_capacity(results.len());
        for r in results {
            out.push(r?);
        }
        Ok(out)
    })
}

/// List all buckets (service-level). Returns bare bucket names.
#[pyfunction]
pub fn s3_list_buckets<'py>(
    py: Python<'py>,
    endpoint: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    use_h2: Option<bool>,
) -> PyResult<Bound<'py, PyAny>> {
    let h2 = use_h2.unwrap_or(false);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let creds = s3_creds!(
            endpoint,
            String::new(),
            region,
            access_key,
            secret_key,
            session_token
        );
        do_s3_list_buckets(&creds, h2).await
    })
}

#[cfg(test)]
mod tests {
    use super::{Listing, parse_delete_errors, parse_listing_page, parse_s3_acl, xml_text};

    #[test]
    fn delete_errors_skip_keys_already_gone() {
        let body = br#"<?xml version="1.0" encoding="UTF-8"?>
<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Error><Key>gone.txt</Key><Code>NoSuchKey</Code><Message>x</Message></Error>
  <Error><Key>a &amp; b.txt</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>
  <Error><Key>c.txt</Key><Code>InternalError</Code><Message>try again</Message></Error>
</DeleteResult>"#;
        assert_eq!(
            parse_delete_errors(body),
            vec![
                ("a & b.txt".to_string(), "AccessDenied".to_string()),
                ("c.txt".to_string(), "InternalError".to_string()),
            ]
        );
        assert!(parse_delete_errors(b"<DeleteResult/>").is_empty());
    }

    #[test]
    fn xml_text_rejects_characters_xml_cannot_carry() {
        assert!(xml_text("dir/a <&> \"b\" \u{e9}.txt"));
        assert!(!xml_text("dir/a\u{1}b"));
        assert!(!xml_text("dir/a\u{ffff}"));
    }

    #[test]
    fn parses_listing_page_metadata() {
        let body = br#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>b</Name><Prefix>dir/</Prefix><Delimiter>/</Delimiter>
  <Contents><Key>dir/</Key><Size>0</Size></Contents>
  <Contents>
    <Key>dir/a.txt</Key><LastModified>2024-01-02T03:04:05.000Z</LastModified>
    <ETag>"x"</ETag><Size>42</Size>
  </Contents>
  <CommonPrefixes><Prefix>dir/sub/</Prefix></CommonPrefixes>
  <NextContinuationToken>next</NextContinuationToken>
</ListBucketResult>"#;
        let mut listing = Listing::new("s3://b".into(), "dir");
        assert_eq!(
            parse_listing_page(body, &mut listing).as_deref(),
            Some("next")
        );
        assert_eq!(
            listing.finish(),
            vec![
                (
                    "s3://b/dir/a.txt".into(),
                    false,
                    Some(42),
                    Some("2024-01-02T03:04:05.000Z".into())
                ),
                ("s3://b/dir/sub".into(), true, None, None),
            ]
        );
    }

    #[test]
    fn listing_keeps_escaped_characters_and_edge_spaces() {
        let body = br#"<ListBucketResult>
  <Contents><Key>dir/a &amp; b&#46;txt</Key><Size>1</Size></Contents>
  <Contents>
    <Key>dir/ lead &lt;x&gt; </Key><Size>2</Size>
  </Contents>
</ListBucketResult>"#;
        let mut keys = super::Keys::default();
        assert_eq!(parse_listing_page(body, &mut keys), None);
        assert_eq!(keys.0, vec!["dir/a & b.txt", "dir/ lead <x> "]);
    }

    #[test]
    fn parses_owner_and_grants() {
        let acl = parse_s3_acl(
            br#"<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                <Owner><ID>owner-id</ID></Owner>
                <AccessControlList>
                    <Grant><Grantee xsi:type="CanonicalUser" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><ID>reader-id</ID></Grantee><Permission>READ</Permission></Grant>
                    <Grant><Grantee xsi:type="Group" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"><URI>http://acs.amazonaws.com/groups/global/AllUsers</URI></Grantee><Permission>READ_ACP</Permission></Grant>
                </AccessControlList>
            </AccessControlPolicy>"#,
        );

        assert_eq!(acl.owner.as_deref(), Some("owner-id"));
        assert_eq!(acl.grants.len(), 2);
        assert_eq!(acl.grants[0].principal, "canonicaluser:reader-id");
        assert_eq!(acl.grants[0].permission, "READ");
        assert_eq!(
            acl.grants[1].principal,
            "group:http://acs.amazonaws.com/groups/global/AllUsers"
        );
        assert_eq!(acl.grants[1].permission, "READ_ACP");
    }
}

// ---------------------------------------------------------------------------
// Presigned URL generation
// ---------------------------------------------------------------------------

/// Generate a presigned URL for an S3 object using SigV4 query-string signing.
#[pyfunction]
pub fn s3_presign(
    endpoint: String,
    bucket: String,
    key: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    method: Option<String>,
    expires: Option<u64>,
) -> PyResult<String> {
    use aws_sigv4::http_request::SignatureLocation;
    use std::time::Duration;

    let method_str = method.as_deref().unwrap_or("GET");
    let expires_secs = expires.unwrap_or(3600);

    let path = if key.is_empty() {
        format!("/{}", bucket)
    } else {
        format!("/{}/{}", bucket, key)
    };
    let url = format!("{}{}", endpoint, encode_s3_path(&path));

    let credentials = Credentials::new(
        &access_key,
        &secret_key,
        session_token.clone(),
        None,
        "asanypath",
    );
    let identity = credentials.into();

    let mut settings = s3_signing_settings();
    settings.signature_location = SignatureLocation::QueryParams;
    settings.expires_in = Some(Duration::from_secs(expires_secs));

    let signing_params = v4::SigningParams::builder()
        .identity(&identity)
        .region(&region)
        .name("s3")
        .time(SystemTime::now())
        .settings(settings)
        .build()
        .map_err(|e| PyRuntimeError::new_err(format!("signing params: {e}")))?;

    let signing_params = SigningParams::V4(signing_params);

    let host = extract_host(&endpoint);
    let mut http_req = http::Request::builder()
        .method(method_str)
        .uri(&url)
        .header("host", &host)
        .body("")
        .map_err(|e| PyRuntimeError::new_err(format!("build request: {e}")))?;

    let signable = SignableRequest::new(
        http_req.method().as_str(),
        http_req.uri().to_string(),
        http_req
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_str().unwrap_or(""))),
        SignableBody::UnsignedPayload,
    )
    .map_err(|e| PyRuntimeError::new_err(format!("signable request: {e}")))?;

    let (signing_instructions, _signature) = sign(signable, &signing_params)
        .map_err(|e| PyRuntimeError::new_err(format!("signing: {e}")))?
        .into_parts();

    // Apply signing to get the final URL with query params
    signing_instructions.apply_to_request_http1x(&mut http_req);

    Ok(http_req.uri().to_string())
}
