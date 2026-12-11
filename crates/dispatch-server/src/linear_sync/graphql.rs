//! Linear GraphQL client trait and pure-Rust `reqwest` production implementation.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::linear_subscriptions::{
    DEFAULT_MAX_HTTP_RESPONSE_BYTES, LinearAuth, LinearHttpClient, LinearIssueEventSnapshot,
    LinearSyncError, NormalizedLinearEvent, ResourceWatermarks, redact_secret_occurrences,
    validate_endpoint_url, validate_positive_duration,
};

use super::LinearBidirectionalError;

const MAX_HTTP_ERROR_BODY_BYTES: usize = 64 * 1024;

const TEAM_WORKFLOW_STATES_QUERY: &str = r#"
query DispatchTeamWorkflowStates($teamId: String!) {
  team(id: $teamId) {
    id
    states {
      nodes {
        id
        name
        type
        position
      }
    }
  }
}
"#;

const WORKFLOW_STATE_CREATE_MUTATION: &str = r#"
mutation DispatchWorkflowStateCreate($input: WorkflowStateCreateInput!) {
  workflowStateCreate(input: $input) {
    success
    workflowState {
      id
      name
      type
      position
    }
  }
}
"#;

const ISSUE_UPDATE_MUTATION: &str = r#"
mutation DispatchIssueUpdate($id: String!, $input: IssueUpdateInput!) {
  issueUpdate(id: $id, input: $input) {
    success
    issue {
      id
      updatedAt
      state {
        id
        name
        type
      }
    }
  }
}
"#;

const ISSUE_GET_QUERY: &str = r#"
query DispatchGetIssue($id: String!) {
  issue(id: $id) {
    id
    title
    description
    updatedAt
    state {
      id
      name
      type
    }
    assignee {
      id
    }
    delegate {
      id
    }
    project {
      id
    }
    team {
      id
    }
  }
}
"#;

/// A Linear team workflow state returned by GraphQL.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LinearWorkflowState {
    pub id: String,
    pub name: String,
    pub state_type: String,
    pub position: f64,
}

/// Input payload for Linear's `workflowStateCreate` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateWorkflowStateInput {
    pub team_id: String,
    pub name: String,
    pub state_type: String,
    pub color: String,
    pub description: Option<String>,
}

/// Input payload for Linear's `issueUpdate` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateLinearIssueInput {
    pub issue_id: String,
    pub state_id: Option<String>,
    /// `Some(Some(id))` sets delegate; `Some(None)` clears delegate; `None` leaves unchanged.
    pub delegate_id: Option<Option<String>>,
    /// `Some(Some(id))` sets assignee; `Some(None)` clears assignee; `None` leaves unchanged.
    pub assignee_id: Option<Option<String>>,
    pub title: Option<String>,
    pub description: Option<String>,
}

impl UpdateLinearIssueInput {
    pub fn state_transition(issue_id: impl Into<String>, state_id: impl Into<String>) -> Self {
        Self {
            issue_id: issue_id.into(),
            state_id: Some(state_id.into()),
            delegate_id: None,
            assignee_id: None,
            title: None,
            description: None,
        }
    }
}

/// Result returned by Linear's `issueUpdate` mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearIssueUpdateResult {
    pub success: bool,
    pub issue_id: String,
    pub state_id: Option<String>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// Snapshot of a Linear issue returned by `issue(id: ...)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearIssueSnapshot {
    pub id: String,
    pub team_id: Option<String>,
    pub project_id: Option<String>,
    pub state_id: Option<String>,
    pub state_name: Option<String>,
    pub state_type: Option<String>,
    pub assignee_id: Option<String>,
    pub delegate_id: Option<String>,
    pub title: Option<String>,
    pub description: Option<String>,
    pub updated_at: DateTime<Utc>,
}

impl LinearIssueSnapshot {
    /// Converts this full GraphQL snapshot into a [`LinearIssueEventSnapshot`] for unified inbound processing.
    pub fn to_event_snapshot(&self) -> LinearIssueEventSnapshot {
        LinearIssueEventSnapshot {
            team_id: self.team_id.clone(),
            project_id: self.project_id.clone(),
            state_id: self.state_id.clone(),
            state_name: self.state_name.clone(),
            state_type: self.state_type.clone(),
            assignee_id: self.assignee_id.clone(),
            has_assignee_field: true,
            delegate_id: self.delegate_id.clone(),
            has_delegate_field: true,
            title: self.title.clone(),
            description: self.description.clone(),
            has_description_field: true,
            ..LinearIssueEventSnapshot::default()
        }
    }
}

/// Abstraction over Linear's HTTP GraphQL API for workflow mapping, outbound writes, and catch-up.
#[async_trait]
pub trait LinearGraphqlClient: Send + Sync {
    async fn list_team_workflow_states(
        &self,
        linear_team_id: &str,
    ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError>;

    async fn create_workflow_state(
        &self,
        input: CreateWorkflowStateInput,
    ) -> Result<LinearWorkflowState, LinearBidirectionalError>;

    async fn update_issue(
        &self,
        input: UpdateLinearIssueInput,
    ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError>;

    async fn get_issue(
        &self,
        linear_issue_id: &str,
    ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError>;

    async fn fetch_catchup_issues(
        &self,
        since: DateTime<Utc>,
        limit: usize,
        max_pages: usize,
    ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError>;
}

/// Production pure-Rust (`rustls`) HTTP GraphQL client for Linear bidirectional sync.
#[derive(Clone)]
pub struct ReqwestLinearGraphqlClient {
    http_url: String,
    auth: LinearAuth,
    client: reqwest::Client,
    catchup: LinearHttpClient,
    max_response_bytes: usize,
}

impl fmt::Debug for ReqwestLinearGraphqlClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReqwestLinearGraphqlClient")
            .field("http_url", &self.http_url)
            .field("auth", &self.auth)
            .field("max_response_bytes", &self.max_response_bytes)
            .finish()
    }
}

impl ReqwestLinearGraphqlClient {
    pub fn new(
        http_url: impl Into<String>,
        auth: LinearAuth,
        timeout: Duration,
    ) -> Result<Self, LinearBidirectionalError> {
        let http_url = http_url.into();
        if auth.is_empty() {
            return Err(LinearSyncError::MissingCredential(auth.credential_env_key()).into());
        }
        validate_endpoint_url(&http_url, "https", "http", "LINEAR_GRAPHQL_URL")?;
        validate_positive_duration(timeout, "http_timeout")?;

        let catchup = LinearHttpClient::new(http_url.clone(), auth.clone(), timeout)?;
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("dispatch-linear-sync/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| LinearSyncError::Http(err.to_string()))?;

        Ok(Self {
            http_url,
            auth,
            client,
            catchup,
            max_response_bytes: DEFAULT_MAX_HTTP_RESPONSE_BYTES,
        })
    }

    pub fn with_max_response_bytes(
        mut self,
        max_bytes: usize,
    ) -> Result<Self, LinearBidirectionalError> {
        if max_bytes < 1024 {
            return Err(LinearSyncError::InvalidConfig {
                field: "max_http_response_bytes",
                reason: "must be at least 1024 bytes".to_string(),
            }
            .into());
        }
        self.catchup = self.catchup.with_max_response_bytes(max_bytes)?;
        self.max_response_bytes = max_bytes;
        Ok(self)
    }

    async fn post_graphql_raw(
        &self,
        query: &str,
        variables: Value,
    ) -> Result<Value, LinearBidirectionalError> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let auth_header =
            HeaderValue::from_str(&self.auth.authorization_header_value()).map_err(|_| {
                LinearSyncError::InvalidEndpoint {
                    field: self.auth.credential_env_key(),
                    reason: "authorization header contains invalid characters".to_string(),
                }
            })?;
        headers.insert(AUTHORIZATION, auth_header);

        let mut response = self
            .client
            .post(&self.http_url)
            .headers(headers)
            .json(&json!({
                "query": query,
                "variables": variables,
            }))
            .send()
            .await
            .map_err(|err| {
                LinearSyncError::Http(redact_secret_occurrences(
                    &err.to_string(),
                    self.auth.raw_secret(),
                ))
            })?;

        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            let error_bytes = read_bounded_truncating(
                &mut response,
                MAX_HTTP_ERROR_BODY_BYTES,
                self.auth.raw_secret(),
            )
            .await?;
            let text = String::from_utf8_lossy(&error_bytes);
            let snippet = truncate_snippet(
                &redact_secret_occurrences(&text, self.auth.raw_secret()),
                300,
            );
            if status == 401 || status == 403 {
                return Err(LinearSyncError::AuthRejected {
                    code: status,
                    reason: snippet,
                }
                .into());
            }
            return Err(LinearSyncError::HttpStatus {
                status,
                body_snippet: snippet,
            }
            .into());
        }

        let bytes = read_bounded_strict(
            &mut response,
            self.max_response_bytes,
            self.auth.raw_secret(),
        )
        .await?;
        let parsed: Value = serde_json::from_slice(&bytes).map_err(|err| {
            LinearSyncError::Decode(redact_secret_occurrences(
                &err.to_string(),
                self.auth.raw_secret(),
            ))
        })?;
        Ok(parsed)
    }

    async fn post_graphql(
        &self,
        query: &str,
        variables: Value,
    ) -> Result<Value, LinearBidirectionalError> {
        let parsed = self.post_graphql_raw(query, variables).await?;
        let errors = extract_graphql_errors(&parsed, self.auth.raw_secret());
        if !errors.is_empty() {
            return Err(LinearSyncError::GraphQl(errors.join("; ")).into());
        }
        Ok(parsed)
    }
}

#[async_trait]
impl LinearGraphqlClient for ReqwestLinearGraphqlClient {
    async fn list_team_workflow_states(
        &self,
        linear_team_id: &str,
    ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
        let body = self
            .post_graphql(
                TEAM_WORKFLOW_STATES_QUERY,
                json!({ "teamId": linear_team_id }),
            )
            .await?;
        let nodes = body
            .pointer("/data/team/states/nodes")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                LinearSyncError::Decode(format!(
                    "team `{linear_team_id}` workflow states response missing `data.team.states.nodes`"
                ))
            })?;

        let mut states = Vec::with_capacity(nodes.len());
        for (idx, node) in nodes.iter().enumerate() {
            states.push(parse_workflow_state(node, idx)?);
        }
        Ok(states)
    }

    async fn create_workflow_state(
        &self,
        input: CreateWorkflowStateInput,
    ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
        let mut payload = serde_json::Map::new();
        payload.insert("teamId".to_string(), json!(input.team_id));
        payload.insert("name".to_string(), json!(input.name));
        payload.insert("type".to_string(), json!(input.state_type));
        payload.insert("color".to_string(), json!(input.color));
        if let Some(description) = input.description {
            payload.insert("description".to_string(), json!(description));
        }

        let body = self
            .post_graphql(
                WORKFLOW_STATE_CREATE_MUTATION,
                json!({ "input": Value::Object(payload) }),
            )
            .await?;
        let result = body.pointer("/data/workflowStateCreate").ok_or_else(|| {
            LinearSyncError::Decode(
                "workflowStateCreate response missing `data.workflowStateCreate`".to_string(),
            )
        })?;
        let success = result
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !success {
            return Err(LinearSyncError::GraphQl(
                "workflowStateCreate returned success=false".to_string(),
            )
            .into());
        }
        let state_node = result.get("workflowState").ok_or_else(|| {
            LinearSyncError::Decode(
                "workflowStateCreate response missing `workflowState`".to_string(),
            )
        })?;
        Ok(parse_workflow_state(state_node, 0)?)
    }

    async fn update_issue(
        &self,
        input: UpdateLinearIssueInput,
    ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
        let mut mutation_input = serde_json::Map::new();
        if let Some(state_id) = &input.state_id {
            mutation_input.insert("stateId".to_string(), json!(state_id));
        }
        if let Some(delegate_id) = &input.delegate_id {
            mutation_input.insert("delegateId".to_string(), json!(delegate_id));
        }
        if let Some(assignee_id) = &input.assignee_id {
            mutation_input.insert("assigneeId".to_string(), json!(assignee_id));
        }
        if let Some(title) = &input.title {
            mutation_input.insert("title".to_string(), json!(title));
        }
        if let Some(description) = &input.description {
            mutation_input.insert("description".to_string(), json!(description));
        }

        let body = self
            .post_graphql(
                ISSUE_UPDATE_MUTATION,
                json!({
                    "id": input.issue_id,
                    "input": Value::Object(mutation_input),
                }),
            )
            .await?;
        let payload = body.pointer("/data/issueUpdate").ok_or_else(|| {
            LinearSyncError::Decode("issueUpdate response missing `data.issueUpdate`".to_string())
        })?;
        let success = payload
            .get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !success {
            return Err(
                LinearSyncError::GraphQl("issueUpdate returned success=false".to_string()).into(),
            );
        }

        let issue = payload.get("issue");
        let issue_id = issue
            .and_then(|v| v.get("id"))
            .and_then(Value::as_str)
            .unwrap_or(&input.issue_id)
            .to_string();
        let state_id = issue
            .and_then(|v| v.pointer("/state/id"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .or(input.state_id);
        let updated_at = issue
            .and_then(|v| v.get("updatedAt"))
            .and_then(Value::as_str)
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&Utc));

        Ok(LinearIssueUpdateResult {
            success,
            issue_id,
            state_id,
            updated_at,
        })
    }

    async fn get_issue(
        &self,
        linear_issue_id: &str,
    ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
        let body = self
            .post_graphql_raw(ISSUE_GET_QUERY, json!({ "id": linear_issue_id }))
            .await?;
        parse_get_issue_response(&body, linear_issue_id, self.auth.raw_secret())
    }

    async fn fetch_catchup_issues(
        &self,
        since: DateTime<Utc>,
        limit: usize,
        max_pages: usize,
    ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
        let windows = ResourceWatermarks {
            issues: Some(since),
            comments: None,
            projects: None,
            agent_sessions: None,
        };
        let events = self
            .catchup
            .fetch_catchup_by_resource(&windows, limit, max_pages)
            .await?;
        Ok(events)
    }
}

fn parse_workflow_state(node: &Value, idx: usize) -> Result<LinearWorkflowState, LinearSyncError> {
    let id = node
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| LinearSyncError::Decode(format!("workflowState[{idx}] missing `id`")))?
        .to_string();
    let name = node
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| LinearSyncError::Decode(format!("workflowState[{idx}] missing `name`")))?
        .to_string();
    let state_type = node
        .get("type")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| LinearSyncError::Decode(format!("workflowState[{idx}] missing `type`")))?
        .to_string();
    let position = node
        .get("position")
        .and_then(Value::as_f64)
        .unwrap_or(idx as f64);

    Ok(LinearWorkflowState {
        id,
        name,
        state_type,
        position,
    })
}

fn parse_issue_snapshot(node: &Value) -> Result<LinearIssueSnapshot, LinearSyncError> {
    let id = node
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| LinearSyncError::Decode("issue snapshot missing `id`".to_string()))?
        .to_string();
    let updated_raw = node
        .get("updatedAt")
        .and_then(Value::as_str)
        .ok_or_else(|| LinearSyncError::Decode("issue snapshot missing `updatedAt`".to_string()))?;
    let updated_at = DateTime::parse_from_rfc3339(updated_raw)
        .map_err(|_| LinearSyncError::Decode("issue snapshot has invalid `updatedAt`".to_string()))?
        .with_timezone(&Utc);

    let non_empty = |v: Option<&Value>| {
        v.and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };

    Ok(LinearIssueSnapshot {
        id,
        team_id: non_empty(node.pointer("/team/id")),
        project_id: non_empty(node.pointer("/project/id")),
        state_id: non_empty(node.pointer("/state/id")),
        state_name: non_empty(node.pointer("/state/name")),
        state_type: non_empty(node.pointer("/state/type")),
        assignee_id: non_empty(node.pointer("/assignee/id")),
        delegate_id: non_empty(node.pointer("/delegate/id")),
        title: non_empty(node.get("title")),
        description: node
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string),
        updated_at,
    })
}

fn is_linear_entity_not_found_error(err: &Value) -> bool {
    if let Some(ext_type) = err.pointer("/extensions/type").and_then(Value::as_str)
        && ext_type.eq_ignore_ascii_case("EntityNotFound")
    {
        return true;
    }
    if let Some(ext_code) = err.pointer("/extensions/code").and_then(Value::as_str)
        && ext_code.eq_ignore_ascii_case("ENTITY_NOT_FOUND")
    {
        return true;
    }
    err.get("message")
        .and_then(Value::as_str)
        .is_some_and(|msg| msg.to_ascii_lowercase().contains("entity not found"))
}

fn is_root_issue_error_path(err: &Value) -> bool {
    match err.get("path") {
        None | Some(Value::Null) => true,
        Some(Value::Array(path)) => path.len() == 1 && path[0].as_str() == Some("issue"),
        Some(_) => false,
    }
}

fn parse_get_issue_response(
    body: &Value,
    linear_issue_id: &str,
    secret: &str,
) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
    if let Some(errs) = body.get("errors").and_then(Value::as_array)
        && !errs.is_empty()
    {
        let root_issue_absent = body.pointer("/data/issue").is_none_or(Value::is_null);
        if root_issue_absent
            && errs
                .iter()
                .all(|err| is_linear_entity_not_found_error(err) && is_root_issue_error_path(err))
        {
            return Ok(None);
        }
        let messages = extract_graphql_errors(body, secret);
        return Err(LinearSyncError::GraphQl(messages.join("; ")).into());
    }

    let Some(issue) = body.pointer("/data/issue") else {
        return Err(LinearSyncError::Decode(format!(
            "get_issue response missing `/data/issue` for `{linear_issue_id}`"
        ))
        .into());
    };
    if issue.is_null() {
        return Ok(None);
    }
    Ok(Some(parse_issue_snapshot(issue)?))
}

fn extract_graphql_errors(body: &Value, secret: &str) -> Vec<String> {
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
                    let mut tags = Vec::new();
                    if let Some(code) = err
                        .pointer("/extensions/code")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        tags.push(format!("code={code}"));
                    }
                    if let Some(ext_type) = err
                        .pointer("/extensions/type")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        tags.push(format!("type={ext_type}"));
                    }
                    if let Some(status) = err
                        .pointer("/extensions/statusCode")
                        .or_else(|| err.pointer("/extensions/http/status"))
                        .and_then(Value::as_u64)
                    {
                        tags.push(format!("status={status}"));
                    }
                    let formatted = if tags.is_empty() {
                        msg
                    } else {
                        format!("[{}] {msg}", tags.join(", "))
                    };
                    redact_secret_occurrences(&formatted, secret)
                })
                .collect()
        })
        .unwrap_or_default()
}

async fn read_bounded_strict(
    response: &mut reqwest::Response,
    max_bytes: usize,
    raw_secret: &str,
) -> Result<Vec<u8>, LinearSyncError> {
    if let Some(len) = response.content_length()
        && len > max_bytes as u64
    {
        return Err(LinearSyncError::ResponseTooLarge { max_bytes });
    }
    let mut buf = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|err| {
        LinearSyncError::Http(redact_secret_occurrences(&err.to_string(), raw_secret))
    })? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(LinearSyncError::ResponseTooLarge { max_bytes });
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

async fn read_bounded_truncating(
    response: &mut reqwest::Response,
    max_bytes: usize,
    raw_secret: &str,
) -> Result<Vec<u8>, LinearSyncError> {
    let mut buf = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|err| {
        LinearSyncError::Http(redact_secret_occurrences(&err.to_string(), raw_secret))
    })? {
        let remaining = max_bytes.saturating_sub(buf.len());
        if remaining == 0 {
            break;
        }
        let take = chunk.len().min(remaining);
        buf.extend_from_slice(&chunk[..take]);
        if buf.len() >= max_bytes {
            break;
        }
    }
    Ok(buf)
}

fn truncate_snippet(input: &str, max_chars: usize) -> String {
    let mut chars = input.chars();
    let snippet: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{snippet}...")
    } else {
        snippet
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_get_issue_response_returns_none_for_explicit_null_issue() {
        let body = json!({ "data": { "issue": null } });
        let parsed = parse_get_issue_response(&body, "lin-1", "secret").expect("valid null");
        assert!(parsed.is_none());
    }

    #[test]
    fn parse_get_issue_response_rejects_missing_data_or_issue_field() {
        for body in [json!({}), json!({ "data": {} }), json!({ "data": null })] {
            let err = parse_get_issue_response(&body, "lin-1", "secret")
                .expect_err("malformed payload must fail decode");
            assert!(
                matches!(
                    err,
                    LinearBidirectionalError::Transport(LinearSyncError::Decode(_))
                ),
                "expected Decode error for {body}, got {err:?}"
            );
        }
    }

    #[test]
    fn parse_get_issue_response_maps_linear_entity_not_found_errors_to_none() {
        let payloads = [
            json!({
                "errors": [{
                    "message": "Entity not found: Issue",
                    "extensions": { "type": "EntityNotFound" }
                }],
                "data": null
            }),
            json!({
                "errors": [{
                    "message": "Could not locate issue",
                    "extensions": { "code": "ENTITY_NOT_FOUND" }
                }]
            }),
            json!({
                "errors": [{
                    "message": "Entity not found",
                    "path": ["issue"]
                }],
                "data": { "issue": null }
            }),
        ];

        for body in payloads {
            let parsed =
                parse_get_issue_response(&body, "lin-1", "secret").expect("not-found maps to None");
            assert!(parsed.is_none(), "expected None for {body}");
        }
    }

    #[test]
    fn parse_get_issue_response_rejects_nested_entity_not_found_errors_on_live_or_null_data() {
        let payloads = [
            json!({
                "errors": [{
                    "message": "Entity not found: User",
                    "path": ["issue", "assignee"],
                    "extensions": { "type": "EntityNotFound" }
                }],
                "data": {
                    "issue": {
                        "id": "lin-1",
                        "updatedAt": "2026-01-01T00:00:00Z",
                        "assignee": null
                    }
                }
            }),
            json!({
                "errors": [{
                    "message": "Entity not found: Project",
                    "path": ["issue", "project"],
                    "extensions": { "code": "ENTITY_NOT_FOUND" }
                }],
                "data": null
            }),
            json!({
                "errors": [{
                    "message": "Entity not found",
                    "extensions": { "type": "EntityNotFound" }
                }],
                "data": {
                    "issue": {
                        "id": "lin-1",
                        "updatedAt": "2026-01-01T00:00:00Z"
                    }
                }
            }),
        ];

        for body in payloads {
            let err = parse_get_issue_response(&body, "lin-1", "secret")
                .expect_err("nested or non-null-issue EntityNotFound must fail as GraphQl");
            assert!(
                matches!(
                    err,
                    LinearBidirectionalError::Transport(LinearSyncError::GraphQl(_))
                ),
                "expected GraphQl error for {body}, got {err:?}"
            );
        }
    }

    #[test]
    fn parse_get_issue_response_returns_graphql_error_for_other_or_mixed_errors() {
        let payloads = [
            json!({
                "errors": [{
                    "message": "Rate limit exceeded",
                    "extensions": { "code": "RATELIMITED" }
                }]
            }),
            json!({
                "errors": [
                    {
                        "message": "Entity not found: Issue",
                        "extensions": { "type": "EntityNotFound" }
                    },
                    {
                        "message": "Internal server error"
                    }
                ]
            }),
        ];

        for body in payloads {
            let err = parse_get_issue_response(&body, "lin-1", "secret")
                .expect_err("non-not-found GraphQL errors must remain errors");
            assert!(
                matches!(
                    err,
                    LinearBidirectionalError::Transport(LinearSyncError::GraphQl(_))
                ),
                "expected GraphQl error for {body}, got {err:?}"
            );
        }
    }
}
