//! Per-agent attributed Linear GraphQL client and service.
//!
//! Enforces strict separation between human `assigneeId` and agent `delegateId`, and ensures
//! comments and `AgentSession` activities execute with the specific addressable agent's own
//! `actor=app` OAuth bearer token.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::writing::{
    AttributionContext, AudienceScope, HumanChannel, WritingPipeline, WritingRequest,
};

use super::LinearIdentityError;
use super::config::{
    LinearIdentitiesConfig, MAX_HTTP_ERROR_BODY_BYTES, read_bounded_strict,
    read_bounded_truncating, redact_secrets, truncate_snippet,
};
use super::oauth::{LinearAgentTokenStore, LinearOAuthClient, OAuthSecret};
use super::registry::LinearIdentityRegistry;

const VIEWER_IDENTITY_QUERY: &str = r#"
query DispatchAgentViewerIdentity {
  viewer {
    id
    name
    displayName
    isMe
    app
  }
}
"#;

const ISSUE_ASSIGNMENT_QUERY: &str = r#"
query DispatchIssueAssignmentSnapshot($id: String!) {
  issue(id: $id) {
    id
    assignee {
      id
    }
    delegate {
      id
    }
  }
}
"#;

const ASSIGN_AGENT_DELEGATE_MUTATION: &str = r#"
mutation DispatchAssignAgentDelegate($id: String!, $input: IssueUpdateInput!) {
  issueUpdate(id: $id, input: $input) {
    success
    issue {
      id
      updatedAt
      assignee {
        id
      }
      delegate {
        id
      }
    }
  }
}
"#;

const COMMENT_CREATE_MUTATION: &str = r#"
mutation DispatchAttributedCommentCreate($input: CommentCreateInput!) {
  commentCreate(input: $input) {
    success
    comment {
      id
      createdAt
      issue {
        id
      }
      user {
        id
      }
    }
  }
}
"#;

const AGENT_ACTIVITY_CREATE_MUTATION: &str = r#"
mutation DispatchAgentSessionActivityAck($input: AgentActivityCreateInput!) {
  agentActivityCreate(input: $input) {
    success
    agentActivity {
      id
      createdAt
      ephemeral
    }
  }
}
"#;

/// Identity metadata returned by Linear's `viewer` query for an `actor=app` OAuth token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearViewerIdentity {
    pub id: String,
    pub name: Option<String>,
    pub display_name: Option<String>,
    pub is_me: Option<bool>,
    pub is_app: Option<bool>,
}

/// Snapshot of a Linear issue's distinct human assignee and agent delegate IDs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueAssignmentSnapshot {
    pub issue_id: String,
    pub assignee_id: Option<String>,
    pub delegate_id: Option<String>,
}

/// Result returned by [`AgentIdentityGraphqlService::assign_agent_delegate`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDelegateUpdateResult {
    pub success: bool,
    pub issue_id: String,
    pub delegate_id: Option<String>,
    /// Human `assigneeId` observed on the issue after updating ONLY `delegateId`.
    pub assignee_id: Option<String>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// Low-level result returned by Linear's `commentCreate` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawCommentCreateResult {
    pub success: bool,
    pub comment_id: String,
    pub issue_id: String,
    pub created_at: Option<DateTime<Utc>>,
    pub author_id: Option<String>,
}

/// Attributed comment result emitted by [`AgentIdentityGraphqlService::post_attributed_comment`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributedCommentResult {
    pub success: bool,
    pub comment_id: String,
    pub issue_id: String,
    pub agent_id: AgentId,
    pub linear_actor_id: String,
    pub created_at: Option<DateTime<Utc>>,
    pub author_id: Option<String>,
}

/// Linear `AgentActivity` content kind emitted for `AgentSession` acknowledgements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentActivityKind {
    Thought,
    Response,
    Elicitation,
    Error,
}

impl AgentActivityKind {
    pub const fn as_linear_type(self) -> &'static str {
        match self {
            Self::Thought => "thought",
            Self::Response => "response",
            Self::Elicitation => "elicitation",
            Self::Error => "error",
        }
    }
}

/// Input payload for Linear's `agentActivityCreate` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateAgentActivityInput {
    pub agent_session_id: String,
    pub kind: AgentActivityKind,
    pub body: String,
    pub ephemeral: bool,
}

/// Result returned by Linear's `agentActivityCreate` mutation with local RPC timing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatedAgentActivity {
    pub success: bool,
    pub activity_id: String,
    pub created_at: Option<DateTime<Utc>>,
    pub ephemeral: bool,
    pub rpc_latency_ms: u64,
    pub completed_at: DateTime<Utc>,
}

/// Low-level GraphQL transport abstraction accepting an explicit per-agent `actor=app` OAuth token.
#[async_trait]
pub trait LinearAgentGraphqlClient: Send + Sync {
    async fn query_viewer(
        &self,
        token: &OAuthSecret,
    ) -> Result<LinearViewerIdentity, LinearIdentityError>;

    async fn get_issue_assignment(
        &self,
        token: &OAuthSecret,
        linear_issue_id: &str,
    ) -> Result<IssueAssignmentSnapshot, LinearIdentityError>;

    /// Executes `issueUpdate` setting ONLY `delegateId` (never touching human `assigneeId`).
    async fn assign_agent_delegate_raw(
        &self,
        token: &OAuthSecret,
        linear_issue_id: &str,
        delegate_actor_id: Option<&str>,
    ) -> Result<AgentDelegateUpdateResult, LinearIdentityError>;

    async fn post_attributed_comment_raw(
        &self,
        token: &OAuthSecret,
        linear_issue_id: &str,
        body: &str,
    ) -> Result<RawCommentCreateResult, LinearIdentityError>;

    async fn create_agent_activity_raw(
        &self,
        token: &OAuthSecret,
        input: &CreateAgentActivityInput,
        timeout_override: Option<Duration>,
    ) -> Result<CreatedAgentActivity, LinearIdentityError>;
}

/// Pure-Rust (`rustls`) HTTP GraphQL client for per-agent `actor=app` Linear mutations and queries.
#[derive(Clone)]
pub struct ReqwestLinearAgentGraphqlClient {
    config: LinearIdentitiesConfig,
    client: reqwest::Client,
}

impl fmt::Debug for ReqwestLinearAgentGraphqlClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReqwestLinearAgentGraphqlClient")
            .field("graphql_url", &self.config.graphql_url)
            .field("http_timeout", &self.config.http_timeout)
            .field("ack_http_timeout", &self.config.ack_http_timeout)
            .field("max_response_bytes", &self.config.max_response_bytes)
            .finish()
    }
}

impl ReqwestLinearAgentGraphqlClient {
    pub fn new(config: LinearIdentitiesConfig) -> Result<Self, LinearIdentityError> {
        config.validate()?;
        let client = reqwest::Client::builder()
            .timeout(config.http_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(&config.user_agent)
            .build()
            .map_err(|err| LinearIdentityError::Http(err.to_string()))?;

        Ok(Self { config, client })
    }

    async fn post_graphql(
        &self,
        token: &OAuthSecret,
        query: &str,
        variables: Value,
        timeout_override: Option<Duration>,
    ) -> Result<Value, LinearIdentityError> {
        let auth_header_str = token.bearer_header_value()?;
        let secrets = [token.expose()];

        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let mut auth_value = HeaderValue::from_str(&auth_header_str).map_err(|_| {
            LinearIdentityError::InvalidField {
                field: "access_token",
                reason: "authorization header contains invalid characters".to_string(),
            }
        })?;
        auth_value.set_sensitive(true);
        headers.insert(AUTHORIZATION, auth_value);

        let mut req = self
            .client
            .post(&self.config.graphql_url)
            .headers(headers)
            .json(&json!({
                "query": query,
                "variables": variables,
            }));
        if let Some(timeout) = timeout_override {
            req = req.timeout(timeout);
        }

        let mut response = req
            .send()
            .await
            .map_err(|err| LinearIdentityError::Http(redact_secrets(&err.to_string(), &secrets)))?;

        let status = response.status().as_u16();
        if (300..400).contains(&status) {
            return Err(LinearIdentityError::HttpStatus {
                status,
                body_snippet: "HTTP redirects are forbidden on Linear GraphQL requests".to_string(),
            });
        }
        if !(200..300).contains(&status) {
            let err_bytes =
                read_bounded_truncating(&mut response, MAX_HTTP_ERROR_BODY_BYTES, &secrets).await?;
            let text = String::from_utf8_lossy(&err_bytes);
            let snippet = truncate_snippet(&redact_secrets(&text, &secrets), 300);
            if status == 401 || status == 403 {
                return Err(LinearIdentityError::AuthRejected {
                    status,
                    reason: snippet,
                });
            }
            return Err(LinearIdentityError::HttpStatus {
                status,
                body_snippet: snippet,
            });
        }

        let bytes =
            read_bounded_strict(&mut response, self.config.max_response_bytes, &secrets).await?;
        let parsed: Value = serde_json::from_slice(&bytes).map_err(|err| {
            LinearIdentityError::Decode(redact_secrets(&err.to_string(), &secrets))
        })?;

        let gql_errors = extract_redacted_graphql_errors(&parsed, &secrets);
        if !gql_errors.is_empty() {
            return Err(LinearIdentityError::GraphQl(gql_errors.join("; ")));
        }
        Ok(parsed)
    }
}

#[async_trait]
impl LinearAgentGraphqlClient for ReqwestLinearAgentGraphqlClient {
    async fn query_viewer(
        &self,
        token: &OAuthSecret,
    ) -> Result<LinearViewerIdentity, LinearIdentityError> {
        let body = self
            .post_graphql(token, VIEWER_IDENTITY_QUERY, json!({}), None)
            .await?;
        let viewer = body.pointer("/data/viewer").ok_or_else(|| {
            LinearIdentityError::Decode("viewer query response missing `data.viewer`".to_string())
        })?;
        let id = non_empty_str(viewer.get("id")).ok_or_else(|| {
            LinearIdentityError::Decode("viewer response missing non-empty `id`".to_string())
        })?;
        Ok(LinearViewerIdentity {
            id,
            name: non_empty_str(viewer.get("name")),
            display_name: non_empty_str(viewer.get("displayName")),
            is_me: viewer.get("isMe").and_then(Value::as_bool),
            is_app: viewer.get("app").and_then(Value::as_bool),
        })
    }

    async fn get_issue_assignment(
        &self,
        token: &OAuthSecret,
        linear_issue_id: &str,
    ) -> Result<IssueAssignmentSnapshot, LinearIdentityError> {
        let trimmed_id = validate_non_empty_arg("linear_issue_id", linear_issue_id)?;
        let body = self
            .post_graphql(
                token,
                ISSUE_ASSIGNMENT_QUERY,
                json!({ "id": trimmed_id }),
                None,
            )
            .await?;
        let issue = body.pointer("/data/issue").ok_or_else(|| {
            LinearIdentityError::Decode("issue query response missing `data.issue`".to_string())
        })?;
        if issue.is_null() {
            return Err(LinearIdentityError::Decode(format!(
                "Linear issue `{trimmed_id}` was not found"
            )));
        }
        let issue_id = non_empty_str(issue.get("id")).unwrap_or_else(|| trimmed_id.to_string());
        Ok(IssueAssignmentSnapshot {
            issue_id,
            assignee_id: non_empty_str(issue.pointer("/assignee/id")),
            delegate_id: non_empty_str(issue.pointer("/delegate/id")),
        })
    }

    async fn assign_agent_delegate_raw(
        &self,
        token: &OAuthSecret,
        linear_issue_id: &str,
        delegate_actor_id: Option<&str>,
    ) -> Result<AgentDelegateUpdateResult, LinearIdentityError> {
        let trimmed_issue = validate_non_empty_arg("linear_issue_id", linear_issue_id)?;
        let delegate_value = match delegate_actor_id {
            Some(raw) => {
                Value::String(validate_non_empty_arg("delegate_actor_id", raw)?.to_string())
            }
            None => Value::Null,
        };

        // Strictly populate ONLY `delegateId` so human `assigneeId` is never modified.
        let variables = json!({
            "id": trimmed_issue,
            "input": {
                "delegateId": delegate_value,
            },
        });
        let body = self
            .post_graphql(token, ASSIGN_AGENT_DELEGATE_MUTATION, variables, None)
            .await?;
        let payload = body.pointer("/data/issueUpdate").ok_or_else(|| {
            LinearIdentityError::Decode(
                "issueUpdate response missing `data.issueUpdate`".to_string(),
            )
        })?;
        let success = payload
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !success {
            return Err(LinearIdentityError::GraphQl(
                "issueUpdate returned success=false".to_string(),
            ));
        }
        let issue = payload.get("issue");
        Ok(AgentDelegateUpdateResult {
            success,
            issue_id: issue
                .and_then(|v| non_empty_str(v.get("id")))
                .unwrap_or_else(|| trimmed_issue.to_string()),
            delegate_id: issue.and_then(|v| non_empty_str(v.pointer("/delegate/id"))),
            assignee_id: issue.and_then(|v| non_empty_str(v.pointer("/assignee/id"))),
            updated_at: issue
                .and_then(|v| v.get("updatedAt"))
                .and_then(Value::as_str)
                .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
                .map(|dt| dt.with_timezone(&Utc)),
        })
    }

    async fn post_attributed_comment_raw(
        &self,
        token: &OAuthSecret,
        linear_issue_id: &str,
        body_text: &str,
    ) -> Result<RawCommentCreateResult, LinearIdentityError> {
        let trimmed_issue = validate_non_empty_arg("linear_issue_id", linear_issue_id)?;
        let trimmed_body = validate_non_empty_arg("body", body_text)?;

        let variables = json!({
            "input": {
                "issueId": trimmed_issue,
                "body": trimmed_body,
            },
        });
        let body = self
            .post_graphql(token, COMMENT_CREATE_MUTATION, variables, None)
            .await?;
        let payload = body.pointer("/data/commentCreate").ok_or_else(|| {
            LinearIdentityError::Decode(
                "commentCreate response missing `data.commentCreate`".to_string(),
            )
        })?;
        let success = payload
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !success {
            return Err(LinearIdentityError::GraphQl(
                "commentCreate returned success=false".to_string(),
            ));
        }
        let comment = payload.get("comment").ok_or_else(|| {
            LinearIdentityError::Decode("commentCreate response missing `comment`".to_string())
        })?;
        let comment_id = non_empty_str(comment.get("id")).ok_or_else(|| {
            LinearIdentityError::Decode("commentCreate response missing `comment.id`".to_string())
        })?;
        Ok(RawCommentCreateResult {
            success,
            comment_id,
            issue_id: non_empty_str(comment.pointer("/issue/id"))
                .unwrap_or_else(|| trimmed_issue.to_string()),
            created_at: comment
                .get("createdAt")
                .and_then(Value::as_str)
                .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
                .map(|dt| dt.with_timezone(&Utc)),
            author_id: non_empty_str(comment.pointer("/user/id")),
        })
    }

    async fn create_agent_activity_raw(
        &self,
        token: &OAuthSecret,
        input: &CreateAgentActivityInput,
        timeout_override: Option<Duration>,
    ) -> Result<CreatedAgentActivity, LinearIdentityError> {
        let trimmed_session = validate_non_empty_arg("agent_session_id", &input.agent_session_id)?;
        let trimmed_body = validate_non_empty_arg("body", &input.body)?;

        let started = Instant::now();
        let variables = json!({
            "input": {
                "agentSessionId": trimmed_session,
                "ephemeral": input.ephemeral,
                "content": {
                    "type": input.kind.as_linear_type(),
                    "body": trimmed_body,
                },
            },
        });
        let body = self
            .post_graphql(
                token,
                AGENT_ACTIVITY_CREATE_MUTATION,
                variables,
                timeout_override,
            )
            .await?;
        let completed_at = Utc::now();
        let rpc_latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

        let payload = body.pointer("/data/agentActivityCreate").ok_or_else(|| {
            LinearIdentityError::Decode(
                "agentActivityCreate response missing `data.agentActivityCreate`".to_string(),
            )
        })?;
        let success = payload
            .get("success")
            .and_then(Value::as_bool)
            .ok_or_else(|| {
                LinearIdentityError::Decode(
                    "agentActivityCreate response missing boolean `success`".to_string(),
                )
            })?;
        if !success {
            return Err(LinearIdentityError::GraphQl(
                "agentActivityCreate returned success=false".to_string(),
            ));
        }
        let activity = payload.get("agentActivity");
        let activity_id = activity
            .and_then(|v| non_empty_str(v.get("id")))
            .ok_or_else(|| {
                LinearIdentityError::Decode(
                    "agentActivityCreate response missing `agentActivity.id`".to_string(),
                )
            })?;
        let created_at = activity
            .and_then(|v| v.get("createdAt"))
            .and_then(Value::as_str)
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&Utc));
        let ephemeral = activity
            .and_then(|v| v.get("ephemeral"))
            .and_then(Value::as_bool)
            .unwrap_or(input.ephemeral);

        Ok(CreatedAgentActivity {
            success,
            activity_id,
            created_at,
            ephemeral,
            rpc_latency_ms,
            completed_at,
        })
    }
}

/// High-level service executing Linear mutations authenticated as a specific registered
/// addressable organizational agent (`actor=app` OAuth token, auto-refreshed when near expiry).
#[derive(Clone)]
pub struct AgentIdentityGraphqlService {
    registry: LinearIdentityRegistry,
    token_store: Arc<dyn LinearAgentTokenStore>,
    oauth_client: Arc<LinearOAuthClient>,
    graphql_client: Arc<dyn LinearAgentGraphqlClient>,
    writing_pipeline: Option<Arc<WritingPipeline>>,
}

impl AgentIdentityGraphqlService {
    pub fn new(
        registry: LinearIdentityRegistry,
        token_store: Arc<dyn LinearAgentTokenStore>,
        oauth_client: Arc<LinearOAuthClient>,
        graphql_client: Arc<dyn LinearAgentGraphqlClient>,
    ) -> Self {
        Self {
            registry,
            token_store,
            oauth_client,
            graphql_client,
            writing_pipeline: None,
        }
    }

    /// Attaches an optional human-facing [`WritingPipeline`] applied to human-involved Linear
    /// comments while strictly preserving the agent's native `actor=app` OAuth attribution and
    /// bypassing `AudienceScope::AgentOnly` comments verbatim.
    pub fn with_writing_pipeline(mut self, pipeline: Arc<WritingPipeline>) -> Self {
        self.writing_pipeline = Some(pipeline);
        self
    }

    pub fn writing_pipeline(&self) -> Option<&Arc<WritingPipeline>> {
        self.writing_pipeline.as_ref()
    }

    /// Assigns (or clears) `delegateId` on `linear_issue_id` using `acting_agent_id`'s own
    /// `actor=app` OAuth token — NEVER modifying or clearing a human `assigneeId`.
    pub async fn assign_agent_delegate(
        &self,
        org_id: &OrgId,
        acting_agent_id: &AgentId,
        target_delegate_agent_id: Option<&AgentId>,
        linear_issue_id: &str,
    ) -> Result<AgentDelegateUpdateResult, LinearIdentityError> {
        let _acting_identity = self
            .registry
            .require_enabled_by_agent(org_id, acting_agent_id)
            .await?;
        let delegate_actor_id = match target_delegate_agent_id {
            Some(target_id) => {
                let target_identity = self
                    .registry
                    .require_enabled_by_agent(org_id, target_id)
                    .await?;
                Some(target_identity.linear_actor_id)
            }
            None => None,
        };
        let token = self
            .oauth_client
            .get_valid_access_token_detached(
                Arc::clone(&self.token_store),
                org_id.clone(),
                acting_agent_id.clone(),
                Utc::now(),
            )
            .await?;

        match self
            .graphql_client
            .assign_agent_delegate_raw(
                &token.access_token,
                linear_issue_id,
                delegate_actor_id.as_deref(),
            )
            .await
        {
            Err(LinearIdentityError::AuthRejected { status: 401, .. }) => {
                let refreshed = self
                    .oauth_client
                    .force_refresh_access_token_detached(
                        Arc::clone(&self.token_store),
                        org_id.clone(),
                        acting_agent_id.clone(),
                        token.access_token,
                    )
                    .await?;
                self.graphql_client
                    .assign_agent_delegate_raw(
                        &refreshed.access_token,
                        linear_issue_id,
                        delegate_actor_id.as_deref(),
                    )
                    .await
            }
            other => other,
        }
    }

    /// Posts a human-facing Linear comment using `agent_id`'s own `actor=app` OAuth bearer token
    /// so Linear natively attributes the comment to that addressable agent identity.
    ///
    /// When a [`WritingPipeline`] is configured on this service, prose is routed through
    /// [`AudienceScope::HumanFacing`] ([`HumanChannel::LinearHumanComment`]) before posting. Callers
    /// posting internal/agent-only comments should use
    /// [`Self::post_attributed_comment_with_audience`] with [`AudienceScope::AgentOnly`].
    pub async fn post_attributed_comment(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        linear_issue_id: &str,
        body: &str,
    ) -> Result<AttributedCommentResult, LinearIdentityError> {
        self.post_attributed_comment_with_audience(
            org_id,
            agent_id,
            linear_issue_id,
            body,
            AudienceScope::HumanFacing(HumanChannel::LinearHumanComment),
        )
        .await
    }

    /// Posts a Linear comment using `agent_id`'s own `actor=app` OAuth bearer token with explicit
    /// [`AudienceScope`] routing for the optional central [`WritingPipeline`].
    pub async fn post_attributed_comment_with_audience(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        linear_issue_id: &str,
        body: &str,
        audience: AudienceScope,
    ) -> Result<AttributedCommentResult, LinearIdentityError> {
        let trimmed_issue = validate_non_empty_arg("linear_issue_id", linear_issue_id)?;
        let trimmed_body = validate_non_empty_arg("body", body)?;

        let identity = self
            .registry
            .require_enabled_by_agent(org_id, agent_id)
            .await?;

        let final_body = if let Some(ref pipeline) = self.writing_pipeline {
            let writing_req = WritingRequest::new(trimmed_body, audience).with_attribution(
                AttributionContext::for_agent(identity.agent_id.clone())
                    .with_linear_actor(identity.linear_actor_id.clone()),
            );
            pipeline.process(writing_req).await.into_text()
        } else {
            trimmed_body.to_string()
        };

        let token = self
            .oauth_client
            .get_valid_access_token_detached(
                Arc::clone(&self.token_store),
                org_id.clone(),
                agent_id.clone(),
                Utc::now(),
            )
            .await?;

        let raw = match self
            .graphql_client
            .post_attributed_comment_raw(&token.access_token, trimmed_issue, &final_body)
            .await
        {
            Err(LinearIdentityError::AuthRejected { status: 401, .. }) => {
                let refreshed = self
                    .oauth_client
                    .force_refresh_access_token_detached(
                        Arc::clone(&self.token_store),
                        org_id.clone(),
                        agent_id.clone(),
                        token.access_token,
                    )
                    .await?;
                self.graphql_client
                    .post_attributed_comment_raw(
                        &refreshed.access_token,
                        trimmed_issue,
                        &final_body,
                    )
                    .await?
            }
            other => other?,
        };

        Ok(AttributedCommentResult {
            success: raw.success,
            comment_id: raw.comment_id,
            issue_id: raw.issue_id,
            agent_id: identity.agent_id,
            linear_actor_id: identity.linear_actor_id,
            created_at: raw.created_at,
            author_id: raw.author_id,
        })
    }
}

fn validate_non_empty_arg<'a>(
    field: &'static str,
    raw: &'a str,
) -> Result<&'a str, LinearIdentityError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LinearIdentityError::InvalidField {
            field,
            reason: "must not be empty".to_string(),
        });
    }
    Ok(trimmed)
}

fn non_empty_str(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn extract_redacted_graphql_errors(body: &Value, secrets: &[&str]) -> Vec<String> {
    body.get("errors")
        .and_then(Value::as_array)
        .map(|errs| {
            errs.iter()
                .map(|err| {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| err.to_string());
                    redact_secrets(&msg, secrets)
                })
                .collect()
        })
        .unwrap_or_default()
}
