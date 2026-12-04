//! The HTTP client. Every request is authenticated, bounded, and never follows a redirect.

use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lu_proto::{
    valid_group, AgentEvent, ArtifactName, Completion, JobEdit, JobId, JobSpec, JobState, LogChunk,
    NodeName, ScopeRequest, ScopeResponse, StatsGroup, StatsReport, MAX_GROUP_RUNNING,
};
use reqwest::{Method, StatusCode};
use serde_json::Value;

use crate::error::{body_excerpt, ApiError};
use crate::types::{
    AgentSelfView, CompletionBody, DependencyView, JobView, ListDrafts, ListJobs, ListNodes,
    ListRepos, LogPage, NodeStats, NodeView, PollRequest, RepoView, RetryReply, StatusView,
    WorkspaceCleanResult, WorkspaceRelease, MAX_JSON_BYTES,
};

type Result<T> = std::result::Result<T, ApiError>;

const TOKEN_LIMIT: u64 = 8 * 1024;
const CA_LIMIT: u64 = 1024 * 1024;

fn valid_commit_id(value: &str) -> bool {
    value.len() == 40 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn stats_query(
    by: StatsGroup,
    since: Option<&str>,
    node: Option<&NodeName>,
) -> Vec<(String, String)> {
    let mut query = vec![("by".to_owned(), by.as_str().to_owned())];
    if let Some(since) = since {
        query.push(("since".to_owned(), since.to_owned()));
    }
    if let Some(node) = node {
        query.push(("node".to_owned(), node.as_str().to_owned()));
    }
    query
}

/// Matches the controller's base-pack cap; kept local so the client needs no git dependency.
const MAX_BASE_PACK_BYTES: u64 = 256 * 1024 * 1024;

/// Timeouts and caps. The defaults are deliberately finite; a controller URL is not trusted to
/// answer promptly or with a small body.
#[derive(Debug, Clone)]
pub struct ClientOptions {
    /// Extra PEM certificates to trust, in addition to the system roots.
    pub ca_file: Option<PathBuf>,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub max_json_bytes: u64,
    pub max_attempts: u32,
    pub backoff: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            ca_file: None,
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(60),
            max_json_bytes: MAX_JSON_BYTES,
            max_attempts: 3,
            backoff: Duration::from_millis(100),
        }
    }
}

/// A bearer token that cannot leak through `Debug` or an error message.
#[derive(Clone)]
struct SecretToken(String);

impl SecretToken {
    fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// The parts of a request that every retry reuses. Grouped so the transport signature stays
/// readable as the number of headers grows.
struct SendParts<'a> {
    body: Option<Vec<u8>>,
    query: &'a [(String, String)],
    headers: &'a [(String, String)],
}

/// A controller base URL that `lu_config::validate_controller_url` accepted (scheme, host and port rules,
/// plain http only on loopback), with no query, fragment or dot segments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HttpUrl(String);

impl HttpUrl {
    pub(crate) fn parse(url: &str) -> std::result::Result<Self, String> {
        lu_config::validate_controller_url(url).map_err(|e| e.to_string())?;
        if url.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err("url must not contain whitespace or control characters".to_owned());
        }
        if url.contains('?') || url.contains('#') {
            return Err("url must not have a query or fragment".to_owned());
        }
        let after_scheme = url.split_once("://").map_or("", |(_, rest)| rest);
        let path = after_scheme.find('/').map_or("", |i| &after_scheme[i..]);
        if path.split('/').any(|seg| seg == ".." || seg == ".") {
            return Err("url path must not contain . or .. segments".to_owned());
        }
        Ok(Self(url.to_owned()))
    }

    pub(crate) fn as_string(&self) -> String {
        self.0.clone()
    }
}

/// An authenticated controller client. Cheap to clone; the underlying connection pool is shared.
#[derive(Clone)]
pub struct Client {
    base: HttpUrl,
    http: reqwest::Client,
    token: SecretToken,
    max_json_bytes: u64,
    max_attempts: u32,
    backoff: Duration,
    controller_version: Arc<Mutex<Option<String>>>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("base", &self.base.as_string())
            .field("token", &"<redacted>")
            .field("max_json_bytes", &self.max_json_bytes)
            .field("max_attempts", &self.max_attempts)
            .finish()
    }
}

impl Client {
    /// Builds a client. `ca_file` is an optional extra PEM trust anchor. Plain http is accepted
    /// only for a loopback host, which is what [`lu_config::parse_http_url`] enforces.
    pub fn new(base_url: &str, token: &str, ca_file: Option<PathBuf>) -> Result<Self> {
        Self::new_with_options(
            base_url,
            token,
            ClientOptions {
                ca_file,
                ..ClientOptions::default()
            },
        )
    }

    pub fn new_with_options(base_url: &str, token: &str, options: ClientOptions) -> Result<Self> {
        let base = HttpUrl::parse(base_url).map_err(|message| ApiError::Config { message })?;
        if token.len() as u64 > TOKEN_LIMIT {
            return Err(ApiError::Config {
                message: format!("token is larger than {TOKEN_LIMIT} bytes"),
            });
        }
        if token.chars().any(|c| c.is_control()) {
            return Err(ApiError::Config {
                message: "token contains a control character".to_owned(),
            });
        }
        let mut builder = reqwest::Client::builder()
            .connect_timeout(options.connect_timeout)
            .timeout(options.request_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("lu-client/", env!("CARGO_PKG_VERSION")));
        if let Some(path) = &options.ca_file {
            let cert = read_ca(path)?;
            builder = builder.add_root_certificate(cert);
        }
        let http = builder.build().map_err(|error| ApiError::Config {
            message: format!("could not build the HTTP client: {}", safe_reqwest(error)),
        })?;
        Ok(Self {
            base,
            http,
            token: SecretToken(token.to_owned()),
            max_json_bytes: options.max_json_bytes,
            max_attempts: options.max_attempts.max(1),
            backoff: options.backoff,
            controller_version: Arc::new(Mutex::new(None)),
        })
    }

    // ---- operator ---------------------------------------------------------

    pub async fn submit(&self, spec: &JobSpec) -> Result<JobView> {
        let reply = self.submit_reply(spec).await?;
        self.scrub(parse_job(&reply.body))
    }

    /// Both the parsed view and the exact response body, from one request.
    pub async fn submit_with_raw(&self, spec: &JobSpec) -> Result<(JobView, String)> {
        let reply = self.submit_reply(spec).await?;
        let view = self.scrub(parse_job(&reply.body))?;
        Ok((view, raw_body(&reply)))
    }

    async fn submit_reply(&self, spec: &JobSpec) -> Result<HttpReply> {
        let body = serde_json::to_vec(spec).map_err(|error| ApiError::Decode {
            message: format!("could not encode the job spec: {error}"),
        })?;
        let mut headers = Vec::new();
        if let Some(key) = &spec.idempotency_key {
            headers.push(("Idempotency-Key".to_owned(), key.clone()));
        }
        let reply = self
            .send(Method::POST, "v1/jobs", Some(body), &[], &headers, false)
            .await?;
        self.success(reply)
    }

    /// Forwards one job-scoped action. Deliberately not retried: a timeout may still have created
    /// a child, and the harness is expected to check the result instead of blindly repeating it.
    pub async fn scope(&self, request: &ScopeRequest) -> Result<ScopeResponse> {
        let body = serde_json::to_vec(request).map_err(|error| ApiError::Decode {
            message: format!("could not encode the scope request: {error}"),
        })?;
        let route = format!("v1/scope/{}", request.action.as_str());
        let reply = self
            .send(Method::POST, &route, Some(body), &[], &[], false)
            .await?;
        let reply = self.success(reply)?;
        serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
            message: format!("invalid scope response: {error}"),
        })
    }

    pub async fn list_jobs(&self, state: Option<JobState>, limit: Option<u32>) -> Result<ListJobs> {
        let mut query = Vec::new();
        if let Some(state) = state {
            query.push(("state".to_owned(), state.as_str().to_owned()));
        }
        if let Some(limit) = limit {
            query.push(("limit".to_owned(), limit.to_string()));
        }
        let reply = self
            .send(Method::GET, "v1/jobs", None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(parse_job_list(&reply.body))
    }

    /// Draft jobs, oldest first. Operator-only, like every other cross-job listing.
    pub async fn drafts(&self, limit: Option<u32>) -> Result<ListJobs> {
        let query = limit
            .map(|limit| vec![("limit".to_owned(), limit.to_string())])
            .unwrap_or_default();
        let reply = self
            .send(Method::GET, "v1/drafts", None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        let page: ListDrafts =
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("invalid draft list: {error}"),
            })?;
        self.scrub(Ok(ListJobs {
            jobs: page.drafts,
            next: page.next,
        }))
    }

    /// The job submitted with an idempotency key, if the controller knows one.
    pub async fn job_by_key(&self, key: &str) -> Result<Option<JobView>> {
        let query = vec![("key".to_owned(), key.to_owned())];
        let reply = self
            .send(Method::GET, "v1/jobs", None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(parse_job_list(&reply.body).map(|list| list.jobs.into_iter().next()))
    }

    /// The raw list response, so the operator CLI can print what the controller sent.
    pub async fn list_jobs_raw(
        &self,
        state: Option<JobState>,
        limit: Option<u32>,
    ) -> Result<String> {
        let mut query = Vec::new();
        if let Some(state) = state {
            query.push(("state".to_owned(), state.as_str().to_owned()));
        }
        if let Some(limit) = limit {
            query.push(("limit".to_owned(), limit.to_string()));
        }
        let reply = self
            .send(Method::GET, "v1/jobs", None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    pub async fn get_job(&self, id: &JobId) -> Result<JobView> {
        let route = format!("v1/jobs/{id}");
        let reply = self.send(Method::GET, &route, None, &[], &[], true).await?;
        let reply = self.success(reply)?;
        self.scrub(parse_job(&reply.body))
    }

    /// Asks the controller to publish this job's diff. The response is the updated job view.
    pub async fn publish(&self, id: &JobId) -> Result<JobView> {
        let route = format!("v1/jobs/{id}/publish");
        let reply = self
            .send(Method::POST, &route, None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(parse_job(&reply.body))
    }

    /// Requeues a finished job in place. `chain` also restores its blocked dependents.
    pub async fn retry(&self, id: &JobId, spec: &JobSpec) -> Result<RetryReply> {
        self.retry_with_dependents(id, spec, false).await
    }

    /// Requeues a finished job in place and, when `chain` is set, its blocked dependents.
    pub async fn retry_with_dependents(
        &self,
        id: &JobId,
        spec: &JobSpec,
        chain: bool,
    ) -> Result<RetryReply> {
        let route = format!("v1/jobs/{id}/retry");
        let body = serde_json::to_vec(spec).map_err(|error| ApiError::Decode {
            message: format!("could not encode the job spec: {error}"),
        })?;
        let query = if chain {
            &[("chain".to_owned(), "1".to_owned())][..]
        } else {
            &[][..]
        };
        let reply = self
            .send(Method::POST, &route, Some(body), query, &[], false)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("invalid retry response: {error}"),
            }),
        )
    }

    /// The raw job response, so the operator CLI can print what the controller sent.
    pub async fn get_job_raw(&self, id: &JobId) -> Result<String> {
        let route = format!("v1/jobs/{id}");
        let reply = self.send(Method::GET, &route, None, &[], &[], true).await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    pub async fn logs(&self, id: &JobId, offset: u64, wait: Option<u64>) -> Result<LogPage> {
        let reply = self.logs_reply(id, offset, wait).await?;
        Ok(parse_log(&reply, offset))
    }

    /// Both the parsed page and the exact response body, from one request.
    pub async fn logs_with_raw(
        &self,
        id: &JobId,
        offset: u64,
        wait: Option<u64>,
    ) -> Result<(LogPage, String)> {
        let reply = self.logs_reply(id, offset, wait).await?;
        let page = parse_log(&reply, offset);
        let raw = raw_body(&reply);
        Ok((page, raw))
    }

    async fn logs_reply(&self, id: &JobId, offset: u64, wait: Option<u64>) -> Result<HttpReply> {
        let mut query = vec![("offset".to_owned(), offset.to_string())];
        if let Some(wait) = wait {
            query.push(("wait".to_owned(), wait.to_string()));
        }
        let route = format!("v1/jobs/{id}/logs");
        let reply = self
            .send(Method::GET, &route, None, &query, &[], true)
            .await?;
        self.success(reply)
    }

    /// The raw log response. Follow mode prints one raw page per line.
    pub async fn logs_raw(&self, id: &JobId, offset: u64, wait: Option<u64>) -> Result<String> {
        let reply = self.logs_reply(id, offset, wait).await?;
        Ok(raw_body(&reply))
    }

    pub async fn fetch_artifact(&self, id: &JobId, name: ArtifactName) -> Result<Vec<u8>> {
        let file = name.file_name();
        let route = format!("v1/jobs/{id}/artifacts/{file}");
        let reply = self
            .send_capped(
                Method::GET,
                &route,
                SendParts {
                    body: None,
                    query: &[],
                    headers: &[],
                },
                true,
                name.max_bytes(),
            )
            .await?;
        let reply = self.success(reply)?;
        let cap = name.max_bytes();
        if reply.body.len() as u64 > cap {
            return Err(ApiError::TooLarge { limit: cap });
        }
        Ok(reply.body)
    }

    pub async fn cancel(&self, id: &JobId) -> Result<JobView> {
        self.cancel_with_options(id, false, false).await
    }

    /// `keep_children = false` leaves descendants running; the default cascade cancels them.
    /// `keep_dependents = true` leaves blocked dependents waiting instead of cancelling them.
    pub async fn cancel_with_children(&self, id: &JobId, keep_children: bool) -> Result<JobView> {
        self.cancel_with_options(id, keep_children, false).await
    }

    /// Both cancellation escape hatches in one call.
    pub async fn cancel_with_options(
        &self,
        id: &JobId,
        keep_children: bool,
        keep_dependents: bool,
    ) -> Result<JobView> {
        let reply = self
            .cancel_reply_with_options(id, keep_children, keep_dependents)
            .await?;
        self.cancel_reply(reply, id)
    }

    async fn cancel_reply_with_options(
        &self,
        id: &JobId,
        keep_children: bool,
        keep_dependents: bool,
    ) -> Result<HttpReply> {
        let route = format!("v1/jobs/{id}/cancel");
        let mut query = Vec::new();
        if keep_children {
            query.push(("keep_children".to_owned(), "1".to_owned()));
        }
        if keep_dependents {
            query.push(("keep_dependents".to_owned(), "1".to_owned()));
        }
        self.send(Method::POST, &route, None, &query, &[], false)
            .await
    }

    fn cancel_reply(&self, reply: HttpReply, id: &JobId) -> Result<JobView> {
        let reply = self.success(reply)?;
        if reply.body.is_empty() {
            return Ok(JobView::placeholder(id.clone(), JobState::Cancelled));
        }
        self.scrub(parse_job(&reply.body))
    }

    /// The raw cancel response. An empty body means the controller cancelled without a view.
    pub async fn cancel_raw(&self, id: &JobId) -> Result<String> {
        self.cancel_raw_with_options(id, false, false).await
    }

    /// Raw cancellation response with both escape hatches.
    pub async fn cancel_raw_with_options(
        &self,
        id: &JobId,
        keep_children: bool,
        keep_dependents: bool,
    ) -> Result<String> {
        let reply = self
            .cancel_reply_with_options(id, keep_children, keep_dependents)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    /// Changes a queued or blocked job in place, keeping its id.
    pub async fn edit(&self, id: &JobId, edit: &JobEdit) -> Result<JobView> {
        let reply = self.edit_reply(id, edit).await?;
        self.scrub(parse_job(&reply.body))
    }

    /// Both the parsed view and the exact response body, from one edit request.
    pub async fn edit_with_raw(&self, id: &JobId, edit: &JobEdit) -> Result<(JobView, String)> {
        let reply = self.edit_reply(id, edit).await?;
        let view = self.scrub(parse_job(&reply.body))?;
        Ok((view, raw_body(&reply)))
    }

    async fn edit_reply(&self, id: &JobId, edit: &JobEdit) -> Result<HttpReply> {
        let route = format!("v1/jobs/{id}/edit");
        let body = serde_json::to_vec(edit).map_err(|error| ApiError::Decode {
            message: format!("could not encode the job edit: {error}"),
        })?;
        let reply = self
            .send(Method::POST, &route, Some(body), &[], &[], false)
            .await?;
        self.success(reply)
    }

    /// Moves a draft to `queued` (or `blocked` when it has unresolved dependencies).
    /// An optional edit is applied atomically with the approval.
    pub async fn approve_draft(&self, id: &JobId, edit: Option<&JobEdit>) -> Result<JobView> {
        let mut body = serde_json::Map::new();
        if let Some(edit) = edit {
            body.insert(
                "edit".to_owned(),
                serde_json::to_value(edit).map_err(|error| ApiError::Decode {
                    message: format!("could not encode the job edit: {error}"),
                })?,
            );
        }
        let route = format!("v1/drafts/{id}/approve");
        let reply = self
            .send(
                Method::POST,
                &route,
                Some(serde_json::to_vec(&body).map_err(|error| ApiError::Decode {
                    message: format!("could not encode the approval: {error}"),
                })?),
                &[],
                &[],
                true,
            )
            .await?;
        let reply = self.success(reply)?;
        self.scrub(parse_job(&reply.body))
    }

    /// Rejects a draft. `reason` is only used for a coarse audit category; free-form text is
    /// never recorded or logged.
    pub async fn reject_draft(&self, id: &JobId, reason: Option<&str>) -> Result<JobView> {
        let mut body = serde_json::Map::new();
        if let Some(reason) = reason {
            body.insert(
                "reason".to_owned(),
                serde_json::Value::String(reason.to_owned()),
            );
        }
        let route = format!("v1/drafts/{id}/reject");
        let reply = self
            .send(
                Method::POST,
                &route,
                Some(serde_json::to_vec(&body).map_err(|error| ApiError::Decode {
                    message: format!("could not encode the rejection: {error}"),
                })?),
                &[],
                &[],
                true,
            )
            .await?;
        let reply = self.success(reply)?;
        self.scrub(parse_job(&reply.body))
    }

    pub async fn nodes(&self) -> Result<ListNodes> {
        let reply = self
            .send(Method::GET, "v1/nodes", None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(parse_nodes(&reply.body))
    }

    /// The raw node-list response.
    pub async fn nodes_raw(&self) -> Result<String> {
        let reply = self
            .send(Method::GET, "v1/nodes", None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    /// The controller's version, as last reported in an `x-lu-version` response header.
    pub fn controller_version(&self) -> Option<String> {
        self.controller_version
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The controller's version, uptime, database size and queue summary.
    pub async fn status(&self) -> Result<StatusView> {
        let reply = self
            .send(Method::GET, "v1/status", None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the controller status: {error}"),
            }),
        )
    }

    /// The raw status response, so `lu status --json` can print exactly what was sent.
    pub async fn status_raw(&self) -> Result<String> {
        let reply = self
            .send(Method::GET, "v1/status", None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    /// Shared node contribution report behind `lu stats`.
    pub async fn stats(
        &self,
        by: StatsGroup,
        since: Option<&str>,
        node: Option<&NodeName>,
    ) -> Result<StatsReport> {
        let query = stats_query(by, since, node);
        let reply = self
            .send(Method::GET, "v1/stats", None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the stats report: {error}"),
            }),
        )
    }

    /// The raw stats response, so `lu stats --json` prints exactly what the controller sent.
    pub async fn stats_raw(
        &self,
        by: StatsGroup,
        since: Option<&str>,
        node: Option<&NodeName>,
    ) -> Result<String> {
        let query = stats_query(by, since, node);
        let reply = self
            .send(Method::GET, "v1/stats", None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    /// The configured repository mirrors, with their last sync and branch heads.
    pub async fn repos(&self) -> Result<ListRepos> {
        let reply = self
            .send(Method::GET, "v1/repos", None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the repository list: {error}"),
            }),
        )
    }

    /// The raw repository list response.
    pub async fn repos_raw(&self) -> Result<String> {
        let reply = self
            .send(Method::GET, "v1/repos", None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    /// Syncs one configured repository mirror.
    pub async fn sync_repo(&self, name: &str) -> Result<RepoView> {
        let reply = self.sync_repo_reply(name).await?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the sync result: {error}"),
            }),
        )
    }

    /// The raw sync response.
    pub async fn sync_repo_raw(&self, name: &str) -> Result<String> {
        let reply = self.sync_repo_reply(name).await?;
        Ok(raw_body(&reply))
    }

    async fn sync_repo_reply(&self, name: &str) -> Result<HttpReply> {
        check_repo_name(name)?;
        let route = format!("v1/repos/{name}/sync");
        let reply = self
            .send(Method::POST, &route, None, &[], &[], false)
            .await?;
        self.success(reply)
    }

    /// Changes one group's runtime concurrency cap. The cap affects dispatch immediately and is
    /// process-local to the controller; the configured value returns after a restart.
    pub async fn set_group_limit(&self, group: &str, max_running: usize) -> Result<usize> {
        if !valid_group(group) {
            return Err(ApiError::Config {
                message: "group must be 1 to 64 chars from A-Z a-z 0-9 . _ -".to_owned(),
            });
        }
        if !(1..=MAX_GROUP_RUNNING).contains(&max_running) {
            return Err(ApiError::Config {
                message: format!("max_running must be 1 to {MAX_GROUP_RUNNING}"),
            });
        }
        let body = serde_json::to_vec(&serde_json::json!({ "max_running": max_running })).map_err(
            |error| ApiError::Decode {
                message: format!("could not encode the group limit: {error}"),
            },
        )?;
        let route = format!("v1/groups/{group}/limit");
        let reply = self
            .send(Method::PUT, &route, Some(body), &[], &[], false)
            .await?;
        let reply = self.success(reply)?;
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct GroupLimitReply {
            group: String,
            max_running: usize,
        }
        let view: GroupLimitReply =
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the group limit reply: {error}"),
            })?;
        if view.group != group || view.max_running != max_running {
            return Err(ApiError::Decode {
                message: "group limit reply did not match the request".to_owned(),
            });
        }
        Ok(view.max_running)
    }

    /// Revokes an agent or operator token by name. Takes effect on the next request.
    pub async fn revoke_token(&self, name: &str) -> Result<(String, u64)> {
        let route = format!("v1/tokens/{name}/revoke");
        let reply = self
            .send(Method::POST, &route, None, &[], &[], false)
            .await?;
        let reply = self.success(reply)?;
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct RevokeTokenReply {
            name: String,
            revoked: u64,
        }
        let view: RevokeTokenReply =
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the revoke reply: {error}"),
            })?;
        if view.name != name {
            return Err(ApiError::Decode {
                message: "revoke reply did not match the request".to_owned(),
            });
        }
        Ok((view.name, view.revoked))
    }

    /// The raw revoke response.
    pub async fn revoke_token_raw(&self, name: &str) -> Result<String> {
        let route = format!("v1/tokens/{name}/revoke");
        let reply = self
            .send(Method::POST, &route, None, &[], &[], false)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    /// The latest host and job stats the controller holds for a node. Unknown nodes are
    /// [`ApiError::NotFound`]; a known node that has not reported stats yields an empty value.
    pub async fn node_stats(&self, node: &NodeName) -> Result<NodeStats> {
        let reply = self.node_stats_reply(node).await?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode node stats: {error}"),
            }),
        )
    }

    /// The raw stats response, so `lu node --json` can print exactly what was sent.
    pub async fn node_stats_raw(&self, node: &NodeName) -> Result<String> {
        let reply = self.node_stats_reply(node).await?;
        Ok(raw_body(&reply))
    }

    async fn node_stats_reply(&self, node: &NodeName) -> Result<HttpReply> {
        let route = format!("v1/nodes/{node}/stats");
        let reply = self.send(Method::GET, &route, None, &[], &[], true).await?;
        self.success(reply)
    }

    /// Asks a node's agent to delete its kept workspaces. The request is queued for the next
    /// poll; the reply says how many workspaces were queued, refused or missing.
    pub async fn clean_workspaces(
        &self,
        node: &NodeName,
        all: bool,
        job: Option<&JobId>,
    ) -> Result<WorkspaceCleanResult> {
        let route = format!("v1/nodes/{node}/workspaces/clean");
        let mut query = Vec::new();
        if all {
            query.push(("all".to_owned(), "true".to_owned()));
        }
        if let Some(job) = job {
            query.push(("job".to_owned(), job.to_string()));
        }
        let reply = self
            .send(Method::POST, &route, None, &query, &[], false)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the workspace clean result: {error}"),
            }),
        )
    }

    /// This agent's own node view. The controller binds the reply to the client's agent token.
    pub async fn agent_self(&self) -> Result<AgentSelfView> {
        let reply = self
            .send(Method::GET, "v1/agent/self", None, &[], &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the agent self view: {error}"),
            }),
        )
    }

    /// Drains this agent's node. Idempotent; an operator drain is not replaced.
    pub async fn agent_drain(&self) -> Result<()> {
        let reply = self
            .send(
                Method::POST,
                "v1/agent/drain",
                Some(b"{}".to_vec()),
                &[],
                &[],
                false,
            )
            .await?;
        self.success(reply).map(|_| ())
    }

    /// Undrains this agent's node. An operator drain is refused with a conflict error.
    pub async fn agent_undrain(&self) -> Result<()> {
        let reply = self
            .send(
                Method::POST,
                "v1/agent/undrain",
                Some(b"{}".to_vec()),
                &[],
                &[],
                false,
            )
            .await?;
        self.success(reply).map(|_| ())
    }

    pub async fn set_drain(&self, node: &NodeName, drain: bool) -> Result<NodeView> {
        let action = if drain { "drain" } else { "undrain" };
        let route = format!("v1/nodes/{node}/{action}");
        let reply = self
            .send(Method::POST, &route, None, &[], &[], false)
            .await?;
        let reply = self.success(reply)?;
        // The controller answers with an empty object; a full node record is accepted too.
        match parse_node(&reply.body) {
            Ok(view) if !reply.body.iter().all(u8::is_ascii_whitespace) => self.scrub(Ok(view)),
            _ => Ok(NodeView::placeholder(node.clone(), drain)),
        }
    }

    pub async fn drain(&self, node: &NodeName) -> Result<NodeView> {
        self.set_drain(node, true).await
    }

    /// The raw drain/undrain response.
    pub async fn set_drain_raw(&self, node: &NodeName, drain: bool) -> Result<String> {
        let action = if drain { "drain" } else { "undrain" };
        let route = format!("v1/nodes/{node}/{action}");
        let reply = self
            .send(Method::POST, &route, None, &[], &[], false)
            .await?;
        let reply = self.success(reply)?;
        Ok(raw_body(&reply))
    }

    pub async fn undrain(&self, node: &NodeName) -> Result<NodeView> {
        self.set_drain(node, false).await
    }

    /// Clears one provider's cordon, or every cordon on the node when `provider` is `None`.
    /// Returns the providers that were actually removed.
    pub async fn uncordon(&self, node: &NodeName, provider: Option<&str>) -> Result<Vec<String>> {
        let route = format!("v1/nodes/{node}/uncordon");
        let body = match provider {
            Some(p) => Some(
                serde_json::to_vec(&serde_json::json!({ "provider": p })).map_err(|error| {
                    ApiError::Decode {
                        message: format!("could not encode the uncordon request: {error}"),
                    }
                })?,
            ),
            None => None,
        };
        let reply = self
            .send(Method::POST, &route, body, &[], &[], false)
            .await?;
        let reply = self.success(reply)?;
        let value: Value =
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the uncordon reply: {error}"),
            })?;
        Ok(value
            .get("removed")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default())
    }

    // ---- agent ------------------------------------------------------------

    /// Registers a heartbeat and asks for work. Returns every event the controller has for
    /// this node (an assignment, cancels), empty when there is nothing.
    pub async fn poll(&self, request: &PollRequest) -> Result<Vec<AgentEvent>> {
        let (Some(node), Some(harness)) = (request.node.as_ref(), request.harness) else {
            return Err(ApiError::BadRequest {
                status: 0,
                message: "a poll needs a node and a harness state".to_owned(),
            });
        };
        let mut heartbeat = serde_json::json!({ "node": node, "harness": harness });
        if let Some(version) = &request.version {
            heartbeat["version"] = serde_json::json!(version);
        }
        if !request.providers.is_empty() {
            heartbeat["providers"] = serde_json::json!(request.providers);
        }
        if !request.provider_models.is_empty() {
            heartbeat["provider_models"] = serde_json::json!(request.provider_models);
        }
        if let Some(provider_health) = &request.provider_health {
            heartbeat["provider_health"] = provider_health.clone();
        }
        if let Some(host) = &request.host {
            heartbeat["host"] = serde_json::json!(host);
        }
        if !request.jobs.is_empty() {
            heartbeat["jobs"] = serde_json::json!(request.jobs);
        }
        if !request.labels.is_empty() {
            heartbeat["labels"] = serde_json::json!(request.labels);
        }
        if !request.label_sources.is_empty() {
            heartbeat["label_sources"] = serde_json::json!(request.label_sources);
        }
        if !request.taints.is_empty() {
            heartbeat["taints"] = serde_json::json!(request.taints);
        }
        if request.workspace_bytes != 0 {
            heartbeat["workspace_bytes"] = serde_json::json!(request.workspace_bytes);
        }
        if request.workspace_count != 0 {
            heartbeat["workspace_count"] = serde_json::json!(request.workspace_count);
        }
        if request.workspace_reclaimed_bytes_total != 0 {
            heartbeat["workspace_reclaimed_bytes_total"] =
                serde_json::json!(request.workspace_reclaimed_bytes_total);
        }
        if request.workspace_evictions_total != 0 {
            heartbeat["workspace_evictions_total"] =
                serde_json::json!(request.workspace_evictions_total);
        }
        if request.workspace_delete_errors_total != 0 {
            heartbeat["workspace_delete_errors_total"] =
                serde_json::json!(request.workspace_delete_errors_total);
        }
        if request.gc_removed_total != 0 {
            heartbeat["gc_removed_total"] = serde_json::json!(request.gc_removed_total);
        }
        if request.gc_bytes_freed_total != 0 {
            heartbeat["gc_bytes_freed_total"] = serde_json::json!(request.gc_bytes_freed_total);
        }
        if !request.workspaces.is_empty() {
            heartbeat["workspaces"] = serde_json::json!(request.workspaces);
        }
        let body = serde_json::to_vec(&serde_json::json!({
            "heartbeat": heartbeat,
            "wait_secs": request.wait_secs.unwrap_or(0),
        }))
        .map_err(|error| ApiError::Decode {
            message: format!("could not encode the poll request: {error}"),
        })?;
        let reply = self
            .send(Method::POST, "v1/agent/poll", Some(body), &[], &[], false)
            .await?;
        if reply.status == StatusCode::NO_CONTENT {
            return Ok(Vec::new());
        }
        let reply = self.success(reply)?;
        if reply.body.iter().all(u8::is_ascii_whitespace) {
            return Ok(Vec::new());
        }
        let events: Vec<AgentEvent> =
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the poll reply: {error}"),
            })?;
        events
            .into_iter()
            .map(|event| self.scrub(Ok(event)))
            .collect()
    }

    pub async fn start(&self, id: &JobId, epoch: u64) -> Result<()> {
        self.lease_ack("start", id, epoch).await.map(|_| ())
    }

    /// Extends the lease. Returns whether the controller wants the job cancelled.
    pub async fn renew(&self, id: &JobId, epoch: u64) -> Result<bool> {
        let reply = self.lease_ack("renew", id, epoch).await?;
        #[derive(serde::Deserialize)]
        struct Renewed {
            #[serde(default)]
            cancel: bool,
        }
        let renewed: Renewed =
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the renew reply: {error}"),
            })?;
        Ok(renewed.cancel)
    }

    async fn lease_ack(&self, action: &str, id: &JobId, epoch: u64) -> Result<HttpReply> {
        let body = serde_json::to_vec(&serde_json::json!({ "epoch": epoch })).map_err(|error| {
            ApiError::Decode {
                message: format!("could not encode the {action} request: {error}"),
            }
        })?;
        let route = format!("v1/agent/jobs/{id}/{action}");
        let reply = self
            .send(Method::POST, &route, Some(body), &[], &[], false)
            .await?;
        self.success(reply)
    }

    /// Appends `chunk.data` at byte offset `chunk.seq` of the job's log. A wrong offset is a
    /// [`ApiError::Conflict`] carrying the length the controller holds.
    pub async fn append_log(&self, chunk: &LogChunk) -> Result<()> {
        self.append_log_with_length(chunk).await.map(|_| ())
    }

    /// Like [`Client::append_log`], but returns the controller's stored log length. The controller
    /// may scrub bytes before storing them, so this can differ from `chunk.seq + chunk.data.len()`.
    /// Controllers without the response header fall back to that unscrubbed length.
    pub async fn append_log_with_length(&self, chunk: &LogChunk) -> Result<u64> {
        chunk.validate().map_err(|_| ApiError::TooLarge {
            limit: lu_proto::MAX_LOG_CHUNK_BYTES as u64,
        })?;
        let id = &chunk.job_id;
        let route = format!("v1/agent/jobs/{id}/log");
        let query = [
            ("epoch".to_owned(), chunk.epoch.to_string()),
            ("offset".to_owned(), chunk.seq.to_string()),
        ];
        let headers = [(
            "Content-Type".to_owned(),
            "application/octet-stream".to_owned(),
        )];
        let reply = self
            .send(
                Method::POST,
                &route,
                Some(chunk.data.clone().into_bytes()),
                &query,
                &headers,
                false,
            )
            .await?;
        let reply = self.success(reply)?;
        let fallback = chunk.seq.saturating_add(chunk.data.len() as u64);
        let stored = reply
            .headers
            .get("x-lu-log-length")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(fallback);
        Ok(stored)
    }

    pub async fn put_artifact(
        &self,
        id: &JobId,
        epoch: u64,
        name: ArtifactName,
        bytes: &[u8],
    ) -> Result<()> {
        if bytes.len() as u64 > name.max_bytes() {
            return Err(ApiError::TooLarge {
                limit: name.max_bytes(),
            });
        }
        let file = name.file_name();
        let route = format!("v1/agent/jobs/{id}/artifacts/{file}");
        let query = [("epoch".to_owned(), epoch.to_string())];
        let headers = [(
            "Content-Type".to_owned(),
            "application/octet-stream".to_owned(),
        )];
        let reply = self
            .send(
                Method::PUT,
                &route,
                Some(bytes.to_vec()),
                &query,
                &headers,
                false,
            )
            .await?;
        self.success(reply).map(|_| ())
    }

    /// Fetches a job's base as a git pack and the commit it represents.
    /// `Ok(None)` means the controller has no base provider configured for the job.
    pub async fn job_base(&self, id: &JobId, epoch: u64) -> Result<Option<(String, Vec<u8>)>> {
        let route = format!("v1/agent/jobs/{id}/base");
        let query = [("epoch".to_owned(), epoch.to_string())];
        let reply = self
            .send_capped(
                Method::GET,
                &route,
                SendParts {
                    body: None,
                    query: &query,
                    headers: &[],
                },
                false,
                MAX_BASE_PACK_BYTES,
            )
            .await?;
        if reply.status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let reply = self.success(reply)?;
        let commit = reply
            .headers
            .get("x-lu-base-commit")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
            .ok_or_else(|| ApiError::Decode {
                message: "base reply is missing x-lu-base-commit".to_owned(),
            })?;
        if commit.len() != 40 || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ApiError::Decode {
                message: "base reply has an invalid x-lu-base-commit".to_owned(),
            });
        }
        if reply.body.is_empty() {
            return Err(ApiError::Decode {
                message: "base reply has an empty pack".to_owned(),
            });
        }
        self.scrub(Ok(Some((commit, reply.body))))
    }

    /// The job's `after` dependencies in order, with the size of each dependency diff.
    pub async fn deps(&self, id: &JobId, epoch: u64) -> Result<Vec<DependencyView>> {
        let route = format!("v1/agent/jobs/{id}/deps");
        let query = [("epoch".to_owned(), epoch.to_string())];
        let reply = self
            .send(Method::GET, &route, None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the dependency list: {error}"),
            }),
        )
    }

    /// Records the 40-hex commit an agent staged before dependency patches were applied.
    pub async fn set_staged_commit(&self, id: &JobId, epoch: u64, commit: &str) -> Result<()> {
        let route = format!("v1/agent/jobs/{id}/staged-commit");
        let body =
            serde_json::to_vec(&serde_json::json!({ "commit": commit })).map_err(|error| {
                ApiError::Decode {
                    message: format!("could not encode the staged commit: {error}"),
                }
            })?;
        let query = [("epoch".to_owned(), epoch.to_string())];
        let reply = self
            .send(Method::POST, &route, Some(body), &query, &[], false)
            .await?;
        self.success(reply).map(|_| ())
    }

    /// Asks the controller for the common ancestor of two or more dependency staged commits.
    pub async fn merge_base(&self, id: &JobId, epoch: u64, commits: &[String]) -> Result<String> {
        let route = format!("v1/agent/jobs/{id}/merge-base");
        let body =
            serde_json::to_vec(&serde_json::json!({ "commits": commits })).map_err(|error| {
                ApiError::Decode {
                    message: format!("could not encode the merge-base request: {error}"),
                }
            })?;
        let query = [("epoch".to_owned(), epoch.to_string())];
        let reply = self
            .send(Method::POST, &route, Some(body), &query, &[], false)
            .await?;
        let reply = self.success(reply)?;
        #[derive(serde::Deserialize)]
        struct MergeBaseReply {
            commit: String,
        }
        let decoded: MergeBaseReply =
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("invalid merge-base response: {error}"),
            })?;
        if !valid_commit_id(&decoded.commit) {
            return Err(ApiError::Decode {
                message: "merge-base reply has an invalid commit".to_owned(),
            });
        }
        Ok(decoded.commit)
    }

    /// Whether the controller has stored this job's final artifacts and all dependants are done,
    /// so the agent may delete the workspace.
    pub async fn workspace_release(&self, id: &JobId, epoch: u64) -> Result<WorkspaceRelease> {
        let route = format!("v1/agent/jobs/{id}/workspace/release");
        let query = [("epoch".to_owned(), epoch.to_string())];
        let reply = self
            .send(Method::GET, &route, None, &query, &[], true)
            .await?;
        let reply = self.success(reply)?;
        self.scrub(
            serde_json::from_slice(&reply.body).map_err(|error| ApiError::Decode {
                message: format!("could not decode the workspace release: {error}"),
            }),
        )
    }

    /// A dependency's `diff.patch`. [`ApiError::NotFound`] means the dependency changed nothing.
    pub async fn dep_diff(&self, id: &JobId, dep: &JobId, epoch: u64) -> Result<Vec<u8>> {
        let route = format!("v1/agent/jobs/{id}/deps/{dep}/diff");
        let query = [("epoch".to_owned(), epoch.to_string())];
        let cap = ArtifactName::DiffPatch.max_bytes();
        let reply = self
            .send_capped(
                Method::GET,
                &route,
                SendParts {
                    body: None,
                    query: &query,
                    headers: &[],
                },
                true,
                cap,
            )
            .await?;
        let reply = self.success(reply)?;
        if reply.body.len() as u64 > cap {
            return Err(ApiError::TooLarge { limit: cap });
        }
        Ok(reply.body)
    }

    /// A fixed artifact of a dependency, optionally limited to its last `tail` bytes. The route
    /// name comes from [`ArtifactName`], never from the dependency, so no text can become a path.
    pub async fn dep_artifact(
        &self,
        id: &JobId,
        dep: &JobId,
        name: ArtifactName,
        epoch: u64,
        tail: Option<u64>,
    ) -> Result<Vec<u8>> {
        let route = format!(
            "v1/agent/jobs/{id}/deps/{dep}/artifacts/{}",
            name.file_name()
        );
        let mut query = vec![("epoch".to_owned(), epoch.to_string())];
        if let Some(tail) = tail {
            query.push(("tail".to_owned(), tail.to_string()));
        }
        let cap = tail.unwrap_or_else(|| name.max_bytes());
        let reply = self
            .send_capped(
                Method::GET,
                &route,
                SendParts {
                    body: None,
                    query: &query,
                    headers: &[],
                },
                true,
                cap,
            )
            .await?;
        let reply = self.success(reply)?;
        if reply.body.len() as u64 > cap {
            return Err(ApiError::TooLarge { limit: cap });
        }
        Ok(reply.body)
    }

    pub async fn complete(&self, completion: &Completion) -> Result<()> {
        completion
            .validate()
            .map_err(|error| ApiError::BadRequest {
                status: 0,
                message: error.to_string(),
            })?;
        let body = serde_json::to_vec(&CompletionBody {
            job_id: completion.job_id.clone(),
            epoch: completion.epoch,
            outcome: completion.outcome,
            exit_code: completion.exit_code,
            summary: completion.summary.clone(),
        })
        .map_err(|error| ApiError::Decode {
            message: format!("could not encode the completion: {error}"),
        })?;
        let id = &completion.job_id;
        let route = format!("v1/agent/jobs/{id}/complete");
        let reply = self
            .send(Method::POST, &route, Some(body), &[], &[], false)
            .await?;
        self.success(reply).map(|_| ())
    }

    // ---- transport --------------------------------------------------------

    async fn send(
        &self,
        method: Method,
        route: &str,
        body: Option<Vec<u8>>,
        query: &[(String, String)],
        headers: &[(String, String)],
        retry: bool,
    ) -> Result<HttpReply> {
        self.send_capped(
            method,
            route,
            SendParts {
                body,
                query,
                headers,
            },
            retry,
            self.max_json_bytes,
        )
        .await
    }

    async fn send_capped(
        &self,
        method: Method,
        route: &str,
        parts: SendParts<'_>,
        retry: bool,
        max_body: u64,
    ) -> Result<HttpReply> {
        let url = self.build_url(route, parts.query);
        let mut attempt = 0u32;
        loop {
            match self
                .send_once(&method, &url, parts.body.clone(), parts.headers, max_body)
                .await
            {
                Ok(reply) => {
                    let transient = retry
                        && (reply.status == StatusCode::TOO_MANY_REQUESTS
                            || reply.status.is_server_error());
                    if transient && attempt + 1 < self.max_attempts {
                        attempt += 1;
                        tokio::time::sleep(self.backoff_for(attempt)).await;
                        continue;
                    }
                    return Ok(reply);
                }
                Err(error) if retry && error.is_transient() && attempt + 1 < self.max_attempts => {
                    attempt += 1;
                    tokio::time::sleep(self.backoff_for(attempt)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn send_once(
        &self,
        method: &Method,
        url: &str,
        body: Option<Vec<u8>>,
        headers: &[(String, String)],
        max_body: u64,
    ) -> Result<HttpReply> {
        let mut request = self
            .http
            .request(method.clone(), url)
            .bearer_auth(self.token.expose());
        for (name, value) in headers {
            request = request.header(name.as_str(), value.as_str());
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        let response = request.send().await.map_err(network_error)?;
        let status = response.status();
        let headers = response.headers().clone();
        if let Some(length) = response.content_length() {
            if length > max_body && !status.is_success() {
                return Ok(HttpReply {
                    status,
                    headers,
                    body: Vec::new(),
                });
            }
            if length > max_body {
                return Err(ApiError::TooLarge { limit: max_body });
            }
        }
        let mut body = Vec::new();
        let mut response = response;
        while let Some(chunk) = response.chunk().await.map_err(network_error)? {
            let new_len = body.len().saturating_add(chunk.len());
            if new_len as u64 > max_body && status.is_success() {
                return Err(ApiError::TooLarge { limit: max_body });
            }
            // Error bodies are only read for diagnostics; keep those bounded too.
            if new_len as u64 > max_body {
                break;
            }
            body.extend_from_slice(&chunk);
        }
        if let Some(value) = headers
            .get("x-lu-version")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
        {
            *self
                .controller_version
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(value.to_owned());
        }
        Ok(HttpReply {
            status,
            headers,
            body,
        })
    }

    fn build_url(&self, route: &str, query: &[(String, String)]) -> String {
        let base = self.base.as_string();
        let base = base.trim_end_matches('/');
        let route = route.trim_start_matches('/');
        let mut url = format!("{base}/{route}");
        if !query.is_empty() {
            url.push('?');
            for (index, (key, value)) in query.iter().enumerate() {
                if index > 0 {
                    url.push('&');
                }
                url.push_str(&percent_encode(key));
                url.push('=');
                url.push_str(&percent_encode(value));
            }
        }
        url
    }

    fn backoff_for(&self, attempt: u32) -> Duration {
        let factor = 1u32 << attempt.min(5);
        self.backoff.saturating_mul(factor)
    }

    /// Removes the bearer token from errors built while parsing a success body, too: a hostile
    /// controller can echo it from a 200 response just as easily as from a 4xx one.
    fn scrub<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|mut error| {
            error.redact(self.token.expose());
            error
        })
    }

    fn success(&self, reply: HttpReply) -> Result<HttpReply> {
        if reply.status.is_success() {
            return Ok(reply);
        }
        let mut error = error_from_reply(&reply);
        error.redact(self.token.expose());
        Err(error)
    }
}

/// The six calls an agent needs. Implemented by [`Client`] and by test fakes.
/// Boxed future for a base-pack fetch: `(commit id, pack bytes)` when served.
pub type BasePackFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<(String, Vec<u8>)>>> + Send + 'a>>;

pub trait Controller: Send + Sync {
    fn poll<'a>(
        &'a self,
        request: &'a PollRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AgentEvent>>> + Send + 'a>>;
    fn start<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
    fn renew<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>>;
    fn append_log<'a>(
        &'a self,
        chunk: &'a LogChunk,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
    /// Returns the controller's stored log length after a successful append. The default matches
    /// controllers that do not scrub; fakes need not override it.
    fn append_log_len<'a>(
        &'a self,
        chunk: &'a LogChunk,
    ) -> Pin<Box<dyn Future<Output = Result<u64>> + Send + 'a>> {
        Box::pin(async move {
            self.append_log(chunk).await?;
            Ok(chunk.seq.saturating_add(chunk.data.len() as u64))
        })
    }
    fn put_artifact<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
        name: ArtifactName,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
    /// Fetches a job's base pack. The default keeps test fakes that do not model base sources
    /// valid; agents in controller mode still fail if the real client returns `None` unexpectedly.
    fn job_base<'a>(&'a self, _id: &'a JobId, _epoch: u64) -> BasePackFuture<'a> {
        Box::pin(async { Ok(None) })
    }

    fn deps<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<DependencyView>>> + Send + 'a>>;
    /// Records a staged base commit. The default keeps fakes that do not model stacks valid.
    fn set_staged_commit<'a>(
        &'a self,
        _id: &'a JobId,
        _epoch: u64,
        _commit: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
    /// Resolves the common ancestor of disagreeing dependency commits. The default reports the
    /// absence of a base so a fake without git state behaves like a controller with no ancestor.
    fn merge_base<'a>(
        &'a self,
        _id: &'a JobId,
        _epoch: u64,
        _commits: &'a [String],
    ) -> Pin<Box<dyn Future<Output = Result<String>> + Send + 'a>> {
        Box::pin(async {
            Err(ApiError::BadRequest {
                status: 409,
                message: "no common merge base".to_owned(),
            })
        })
    }
    /// Confirms that the controller has stored the job's final artifacts and that any dependants
    /// have finished. The default keeps fakes valid: they have no stored artifacts to wait for.
    fn workspace_release<'a>(
        &'a self,
        _id: &'a JobId,
        _epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<WorkspaceRelease>> + Send + 'a>> {
        Box::pin(async {
            Ok(WorkspaceRelease {
                can_delete: true,
                reason: "no dependants".to_owned(),
            })
        })
    }
    fn dep_diff<'a>(
        &'a self,
        id: &'a JobId,
        dep: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>>;
    /// Fetches a dependency artifact. The default keeps test fakes that do not model artifact
    /// reads valid; controller-backed agents use the real implementation.
    fn dep_artifact<'a>(
        &'a self,
        _id: &'a JobId,
        _dep: &'a JobId,
        _name: ArtifactName,
        _epoch: u64,
        _tail: Option<u64>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn complete<'a>(
        &'a self,
        completion: &'a Completion,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
    /// Job-scoped forwarding. The default keeps test fakes valid; the real client implements it.
    fn scope<'a>(
        &'a self,
        _request: &'a ScopeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ScopeResponse>> + Send + 'a>> {
        Box::pin(async { Err(ApiError::Forbidden) })
    }
}

impl Controller for Client {
    fn scope<'a>(
        &'a self,
        request: &'a ScopeRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ScopeResponse>> + Send + 'a>> {
        Box::pin(async move { Client::scope(self, request).await })
    }

    fn poll<'a>(
        &'a self,
        request: &'a PollRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AgentEvent>>> + Send + 'a>> {
        Box::pin(async move { Client::poll(self, request).await })
    }

    fn start<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move { Client::start(self, id, epoch).await })
    }

    fn renew<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<bool>> + Send + 'a>> {
        Box::pin(async move { Client::renew(self, id, epoch).await })
    }

    fn append_log<'a>(
        &'a self,
        chunk: &'a LogChunk,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move { Client::append_log(self, chunk).await })
    }

    fn append_log_len<'a>(
        &'a self,
        chunk: &'a LogChunk,
    ) -> Pin<Box<dyn Future<Output = Result<u64>> + Send + 'a>> {
        Box::pin(async move { Client::append_log_with_length(self, chunk).await })
    }

    fn put_artifact<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
        name: ArtifactName,
        bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move { Client::put_artifact(self, id, epoch, name, bytes).await })
    }

    fn job_base<'a>(&'a self, id: &'a JobId, epoch: u64) -> BasePackFuture<'a> {
        Box::pin(async move { Client::job_base(self, id, epoch).await })
    }

    fn deps<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<DependencyView>>> + Send + 'a>> {
        Box::pin(async move { Client::deps(self, id, epoch).await })
    }

    fn set_staged_commit<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
        commit: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move { Client::set_staged_commit(self, id, epoch, commit).await })
    }

    fn merge_base<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
        commits: &'a [String],
    ) -> Pin<Box<dyn Future<Output = Result<String>> + Send + 'a>> {
        Box::pin(async move { Client::merge_base(self, id, epoch, commits).await })
    }

    fn workspace_release<'a>(
        &'a self,
        id: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<WorkspaceRelease>> + Send + 'a>> {
        Box::pin(async move { Client::workspace_release(self, id, epoch).await })
    }

    fn dep_diff<'a>(
        &'a self,
        id: &'a JobId,
        dep: &'a JobId,
        epoch: u64,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async move { Client::dep_diff(self, id, dep, epoch).await })
    }

    fn dep_artifact<'a>(
        &'a self,
        id: &'a JobId,
        dep: &'a JobId,
        name: ArtifactName,
        epoch: u64,
        tail: Option<u64>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>> {
        Box::pin(async move { Client::dep_artifact(self, id, dep, name, epoch, tail).await })
    }

    fn complete<'a>(
        &'a self,
        completion: &'a Completion,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move { Client::complete(self, completion).await })
    }
}

struct HttpReply {
    status: StatusCode,
    headers: reqwest::header::HeaderMap,
    body: Vec<u8>,
}

fn read_ca(path: &Path) -> Result<reqwest::Certificate> {
    let bytes = std::fs::read(path).map_err(|error| ApiError::Config {
        message: format!("cannot read CA file {}: {error}", path.display()),
    })?;
    if bytes.len() as u64 > CA_LIMIT {
        return Err(ApiError::Config {
            message: format!("CA file {} is larger than {CA_LIMIT} bytes", path.display()),
        });
    }
    reqwest::Certificate::from_pem(&bytes).map_err(|error| ApiError::Config {
        message: format!(
            "CA file {} is not a PEM certificate: {error}",
            path.display()
        ),
    })
}

fn network_error(error: reqwest::Error) -> ApiError {
    let message = if error.is_timeout() {
        "the request timed out".to_owned()
    } else if error.is_connect() {
        "could not connect to the controller".to_owned()
    } else {
        format!("the request failed: {}", safe_reqwest(error))
    };
    ApiError::Network { message }
}

fn safe_reqwest(error: reqwest::Error) -> String {
    body_excerpt(error.without_url().to_string().as_bytes(), 512)
}

fn error_from_reply(reply: &HttpReply) -> ApiError {
    let text = body_excerpt(&reply.body, 512);
    let value = serde_json::from_slice::<Value>(&reply.body).ok();
    let code = value.as_ref().and_then(error_code);
    match (reply.status, code.as_deref()) {
        (_, Some("stale_epoch")) | (StatusCode::GONE, _) => ApiError::StaleEpoch,
        (_, Some("conflict")) | (StatusCode::CONFLICT, _) => ApiError::Conflict {
            length: value.as_ref().and_then(conflict_length).unwrap_or(0),
        },
        (_, Some("unauthorized")) | (StatusCode::UNAUTHORIZED, _) => ApiError::Unauthorized,
        (_, Some("forbidden")) | (StatusCode::FORBIDDEN, _) => ApiError::Forbidden,
        (_, Some("not_found")) | (StatusCode::NOT_FOUND, _) => ApiError::NotFound,
        (_, Some("too_large")) | (StatusCode::PAYLOAD_TOO_LARGE, _) => ApiError::TooLarge {
            limit: value.as_ref().and_then(conflict_length).unwrap_or(0),
        },
        (_, Some("limit_exceeded")) => ApiError::LimitExceeded {
            limit: value
                .as_ref()
                .and_then(|v| v.get("limit").and_then(Value::as_str))
                .unwrap_or("scope")
                .to_owned(),
        },
        (_, Some("repo_sync_failed")) => {
            let kind = value
                .as_ref()
                .and_then(|v| v.get("kind").and_then(Value::as_str))
                .unwrap_or("unknown");
            let message = value
                .as_ref()
                .and_then(|v| v.get("message").and_then(Value::as_str))
                .unwrap_or("repository sync failed");
            ApiError::Server {
                status: reply.status.as_u16(),
                message: format!("repository sync failed ({kind}): {message}"),
            }
        }
        (StatusCode::MOVED_PERMANENTLY, _)
        | (StatusCode::FOUND, _)
        | (StatusCode::SEE_OTHER, _)
        | (StatusCode::TEMPORARY_REDIRECT, _)
        | (StatusCode::PERMANENT_REDIRECT, _) => ApiError::Redirect {
            status: reply.status.as_u16(),
        },
        (StatusCode::TOO_MANY_REQUESTS, _) => ApiError::TooManyRequests {
            retry_after: retry_after(reply),
        },
        (status, _) if status.is_server_error() => ApiError::Server {
            status: status.as_u16(),
            message: text,
        },
        (status, _) => ApiError::BadRequest {
            status: status.as_u16(),
            message: text,
        },
    }
}

fn error_code(value: &Value) -> Option<String> {
    let direct = value
        .get("error")
        .or_else(|| value.get("code"))
        .or_else(|| value.get("reason"));
    if let Some(Value::String(code)) = direct {
        return Some(code.to_ascii_lowercase());
    }
    if let Some(object) = value.get("error").and_then(Value::as_object) {
        return object
            .get("code")
            .or_else(|| object.get("kind"))
            .and_then(Value::as_str)
            .map(str::to_ascii_lowercase);
    }
    None
}

fn conflict_length(value: &Value) -> Option<u64> {
    for key in ["length", "payload_length", "bytes"] {
        if let Some(number) = value.get(key).and_then(Value::as_u64) {
            return Some(number);
        }
        if let Some(nested) = value.get("error").and_then(|error| error.get(key)) {
            if let Some(number) = nested.as_u64() {
                return Some(number);
            }
        }
    }
    None
}

fn retry_after(reply: &HttpReply) -> Option<u64> {
    reply
        .headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
}

fn check_repo_name(name: &str) -> Result<()> {
    let ok = (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if ok {
        Ok(())
    } else {
        Err(ApiError::Config {
            message: "repository name must be 1 to 64 characters from A-Z a-z 0-9 . _ -".to_owned(),
        })
    }
}

fn parse_job(body: &[u8]) -> Result<JobView> {
    serde_json::from_slice(body).map_err(|error| ApiError::Decode {
        message: format!("could not decode a job: {error}"),
    })
}

fn parse_job_list(body: &[u8]) -> Result<ListJobs> {
    serde_json::from_slice(body).map_err(|error| ApiError::Decode {
        message: format!("could not decode the job list: {error}"),
    })
}

fn parse_nodes(body: &[u8]) -> Result<ListNodes> {
    let nodes: Vec<NodeView> = serde_json::from_slice(body).map_err(|error| ApiError::Decode {
        message: format!("could not decode the node list: {error}"),
    })?;
    Ok(ListNodes { nodes })
}

fn parse_node(body: &[u8]) -> Result<NodeView> {
    if let Ok(node) = serde_json::from_slice::<NodeView>(body) {
        return Ok(node);
    }
    if let Ok(value) = serde_json::from_slice::<Value>(body) {
        if let Some(node) = value.get("node") {
            return serde_json::from_value::<NodeView>(node.clone()).map_err(|error| {
                ApiError::Decode {
                    message: format!("could not decode a node: {error}"),
                }
            });
        }
    }
    Err(ApiError::Decode {
        message: format!("could not decode a node: {}", body_excerpt(body, 200)),
    })
}

fn parse_log(reply: &HttpReply, requested_offset: u64) -> LogPage {
    let json = serde_json::from_slice::<LogPage>(&reply.body).ok();
    if let Some(mut page) = json {
        if page.offset == 0 && !page.data.is_empty() {
            page.offset = requested_offset.saturating_add(page.data.len() as u64);
        }
        return page;
    }
    let data = String::from_utf8_lossy(&reply.body).into_owned();
    // The controller answers with the log bytes from `offset`, and says where the job stands in
    // `X-Lu-State`; a follower stops when that state is terminal.
    let offset = requested_offset.saturating_add(reply.body.len() as u64);
    let state = reply
        .headers
        .get("x-lu-state")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<JobState>().ok());
    LogPage {
        data,
        offset,
        state,
        terminal: state.is_some_and(JobState::is_terminal),
    }
}

fn raw_body(reply: &HttpReply) -> String {
    String::from_utf8_lossy(&reply.body).into_owned()
}

fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b':') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}
