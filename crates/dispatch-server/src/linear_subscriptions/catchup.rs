use std::collections::HashSet;
use std::fmt;
use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, DATE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE, DEFAULT_MAX_HTTP_RESPONSE_BYTES, EventSource,
    LinearAuth, LinearSyncError, NormalizedLinearEvent, RedactedEventSummary, ResourceKind,
    ResourceWatermarks, extract_agent_session_event_snapshot, extract_comment_event_snapshot,
    extract_issue_event_snapshot, json_field_shape, redact_secret_occurrences,
    validate_endpoint_url, validate_positive_duration,
};

const MAX_HTTP_ERROR_BODY_BYTES: usize = 64 * 1024;

const ROOT_TYPES_INTROSPECTION_QUERY: &str = r#"
query DispatchRootTypesProbe {
  viewer {
    id
  }
  __schema {
    queryType {
      name
    }
    mutationType {
      name
    }
    subscriptionType {
      name
    }
  }
}
"#;

const TYPE_FIELDS_INTROSPECTION_QUERY: &str = r#"
query DispatchTypeFieldsProbe($typeName: String!) {
  __type(name: $typeName) {
    kind
    name
    fields {
      name
      description
      args {
        name
      }
      type {
        name
        kind
        ofType {
          name
          kind
        }
      }
    }
  }
}
"#;

/// Lightweight root `Query`/`Mutation` field introspection omitting `description` and nested
/// `args` so large schemas stay well under Linear's 10,000-point GraphQL complexity limit.
const ROOT_TYPE_SLIM_FIELDS_QUERY: &str = r#"
query DispatchRootTypeSlimFieldsProbe($typeName: String!) {
  __type(name: $typeName) {
    kind
    name
    fields {
      name
      type {
        name
        kind
        ofType {
          name
          kind
        }
      }
    }
  }
}
"#;

const ISSUES_CATCHUP_QUERY: &str = r#"
query DispatchCatchUpIssues($since: DateTimeOrDuration!, $first: Int!, $after: String) {
  issues(
    first: $first
    after: $after
    filter: { updatedAt: { gte: $since } }
    orderBy: updatedAt
  ) {
    pageInfo {
      hasNextPage
      endCursor
    }
    nodes {
      id
      createdAt
      updatedAt
      description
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
}
"#;

const COMMENTS_CATCHUP_QUERY: &str = r#"
query DispatchCatchUpComments($since: DateTimeOrDuration!, $first: Int!, $after: String) {
  comments(
    first: $first
    after: $after
    filter: { updatedAt: { gte: $since } }
    orderBy: updatedAt
  ) {
    pageInfo {
      hasNextPage
      endCursor
    }
    nodes {
      id
      createdAt
      updatedAt
      body
      user {
        id
      }
      issue {
        id
        assignee {
          id
        }
        delegate {
          id
        }
      }
    }
  }
}
"#;

const PROJECTS_CATCHUP_QUERY: &str = r#"
query DispatchCatchUpProjects($since: DateTimeOrDuration!, $first: Int!, $after: String) {
  projects(
    first: $first
    after: $after
    filter: { updatedAt: { gte: $since } }
    orderBy: updatedAt
  ) {
    pageInfo {
      hasNextPage
      endCursor
    }
    nodes {
      id
      createdAt
      updatedAt
      status {
        id
        name
        type
      }
    }
  }
}
"#;

const VIEWER_APP_PROBE_QUERY: &str = r#"
query DispatchViewerActorProbe {
  viewer {
    id
    app
  }
}
"#;

const TYPE_FIELD_NAMES_QUERY: &str = r#"
query DispatchTypeFieldNamesProbe($typeName: String!) {
  __type(name: $typeName) {
    kind
    name
    fields {
      name
    }
  }
}
"#;

const AGENT_SESSIONS_CATCHUP_QUERY: &str = r#"
query DispatchCatchUpAgentSessions($first: Int!, $after: String) {
  agentSessions(
    first: $first
    after: $after
    orderBy: updatedAt
  ) {
    pageInfo {
      hasNextPage
      endCursor
    }
    nodes {
      id
      createdAt
      updatedAt
      status
      appUser {
        id
      }
      comment {
        body
      }
      issue {
        id
        assignee {
          id
        }
        delegate {
          id
        }
      }
    }
  }
}
"#;

const AGENT_ACTIVITY_CREATE_MUTATION: &str = r#"
mutation DispatchAgentThoughtAck($input: AgentActivityCreateInput!) {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntrospectedField {
    pub name: String,
    pub description: Option<String>,
    pub return_type: String,
    pub arg_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaIntrospectionReport {
    pub http_status: u16,
    pub latency_ms: u64,
    pub viewer_authenticated: bool,
    pub query_type_name: Option<String>,
    pub mutation_type_name: Option<String>,
    pub subscription_type_name: Option<String>,
    pub subscription_fields: Vec<IntrospectedField>,
    pub subscription_object_type_kind: Option<String>,
    pub subscription_object_field_names: Vec<String>,
    pub graphql_errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentSessionSchemaReport {
    pub viewer_is_app: Option<bool>,
    pub agent_subscription_fields: Vec<IntrospectedField>,
    pub agent_query_fields: Vec<IntrospectedField>,
    pub agent_mutation_fields: Vec<IntrospectedField>,
    pub agent_session_type_fields: Vec<String>,
    pub agent_activity_type_fields: Vec<String>,
    pub graphql_errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentActivityAckResult {
    pub success: bool,
    pub rpc_latency_ms: u64,
    pub completed_at: DateTime<Utc>,
    pub created_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatchUpProbeResult {
    pub succeeded: bool,
    pub latency_ms: u64,
    pub since: DateTime<Utc>,
    pub recovered_count: usize,
    pub sample_shapes: Vec<RedactedEventSummary>,
    pub error: Option<String>,
}

/// Per-resource monotonic instants corresponding to [`CatchUpBatchOutcome::resource_server_times`].
#[derive(Debug, Clone, Default)]
pub(crate) struct ResourceInstants {
    pub issues: Option<Instant>,
    pub comments: Option<Instant>,
    pub projects: Option<Instant>,
    pub agent_sessions: Option<Instant>,
}

impl ResourceInstants {
    pub(crate) const fn get(&self, resource: ResourceKind) -> Option<Instant> {
        match resource {
            ResourceKind::Issue => self.issues,
            ResourceKind::Comment => self.comments,
            ResourceKind::Project => self.projects,
            ResourceKind::AgentSession => self.agent_sessions,
            ResourceKind::AgentActivity | ResourceKind::Unknown => None,
        }
    }

    pub(crate) fn set(&mut self, resource: ResourceKind, value: Option<Instant>) {
        match resource {
            ResourceKind::Issue => self.issues = value,
            ResourceKind::Comment => self.comments = value,
            ResourceKind::Project => self.projects = value,
            ResourceKind::AgentSession => self.agent_sessions = value,
            ResourceKind::AgentActivity | ResourceKind::Unknown => {}
        }
    }
}

/// Per-resource catch-up outcome allowing successful resources to deliver events and clear their
/// recovery floors independently of any sibling resource that failed or hit its page cap.
#[derive(Debug)]
pub struct CatchUpBatchOutcome {
    pub events: Vec<NormalizedLinearEvent>,
    pub succeeded_resources: Vec<ResourceKind>,
    pub failed_resources: Vec<(ResourceKind, LinearSyncError)>,
    /// Per-resource lower-bound server timestamps parsed from each resource's own HTTP `Date`
    /// response headers (adjusted by request elapsed duration + 1s HTTP `Date` truncation margin).
    pub resource_server_times: ResourceWatermarks,
    /// Per-resource monotonic `Instant` when the earliest server-dated HTTP request started.
    pub(crate) resource_server_instants: ResourceInstants,
}

/// Secret-safe HTTP GraphQL client for schema introspection and missed-event gap recovery.
#[derive(Clone)]
pub struct LinearHttpClient {
    http_url: String,
    auth: LinearAuth,
    client: reqwest::Client,
    max_response_bytes: usize,
}

impl fmt::Debug for LinearHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinearHttpClient")
            .field("http_url", &self.http_url)
            .field("auth", &self.auth)
            .field("max_response_bytes", &self.max_response_bytes)
            .finish()
    }
}

impl LinearHttpClient {
    pub fn new(
        http_url: impl Into<String>,
        auth: LinearAuth,
        timeout: Duration,
    ) -> Result<Self, LinearSyncError> {
        let http_url = http_url.into();
        if auth.is_empty() {
            return Err(LinearSyncError::MissingCredential(
                auth.credential_env_key(),
            ));
        }
        validate_endpoint_url(&http_url, "https", "http", "LINEAR_GRAPHQL_URL")?;
        validate_positive_duration(timeout, "http_timeout")?;

        let client = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("dispatch-linear-spike/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| LinearSyncError::Http(err.to_string()))?;

        Ok(Self {
            http_url,
            auth,
            client,
            max_response_bytes: DEFAULT_MAX_HTTP_RESPONSE_BYTES,
        })
    }

    pub fn with_max_response_bytes(mut self, max_bytes: usize) -> Result<Self, LinearSyncError> {
        if max_bytes < 1024 {
            return Err(LinearSyncError::InvalidConfig {
                field: "max_http_response_bytes",
                reason: "must be at least 1024 bytes".to_string(),
            });
        }
        self.max_response_bytes = max_bytes;
        Ok(self)
    }

    /// Executes lightweight authenticated GraphQL introspection queries (staying well within
    /// Linear's GraphQL query complexity budget) to verify whether the API exposes a root
    /// `subscriptionType` and what fields (if any) it supports.
    pub async fn introspect_schema(&self) -> Result<SchemaIntrospectionReport, LinearSyncError> {
        let started = Instant::now();
        let (status, _server_date, body) = self
            .post_graphql(ROOT_TYPES_INTROSPECTION_QUERY, json!({}))
            .await?;

        let mut graphql_errors = extract_redacted_errors(&body, self.auth.raw_secret());
        let data = body.get("data").unwrap_or(&Value::Null);

        let viewer_authenticated = data
            .pointer("/viewer/id")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.is_empty());

        let query_type_name = data
            .pointer("/__schema/queryType/name")
            .and_then(Value::as_str)
            .map(str::to_string);
        let mutation_type_name = data
            .pointer("/__schema/mutationType/name")
            .and_then(Value::as_str)
            .map(str::to_string);
        let subscription_type_name = data
            .pointer("/__schema/subscriptionType/name")
            .and_then(Value::as_str)
            .map(str::to_string);

        let mut subscription_fields = Vec::new();
        if let Some(ref root_sub_name) = subscription_type_name {
            let (_sub_status, _sub_date, sub_body) = self
                .post_graphql(
                    TYPE_FIELDS_INTROSPECTION_QUERY,
                    json!({ "typeName": root_sub_name }),
                )
                .await?;
            graphql_errors.extend(extract_redacted_errors(&sub_body, self.auth.raw_secret()));
            if let Some(fields) = sub_body
                .pointer("/data/__type/fields")
                .and_then(Value::as_array)
            {
                subscription_fields = fields.iter().filter_map(parse_introspected_field).collect();
            }
        }

        // Also inspect any object type named `Subscription` to distinguish Linear's billing/model
        // object type from a GraphQL root `subscriptionType`.
        let (_obj_status, _obj_date, obj_body) = self
            .post_graphql(
                r#"query DispatchSubscriptionObjectProbe { __type(name: "Subscription") { kind name fields { name } } }"#,
                json!({}),
            )
            .await?;
        graphql_errors.extend(extract_redacted_errors(&obj_body, self.auth.raw_secret()));

        let subscription_object_type_kind = obj_body
            .pointer("/data/__type/kind")
            .and_then(Value::as_str)
            .map(str::to_string);
        let subscription_object_field_names = obj_body
            .pointer("/data/__type/fields")
            .and_then(Value::as_array)
            .map(|fields| {
                fields
                    .iter()
                    .filter_map(|field| {
                        field
                            .get("name")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        let latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

        Ok(SchemaIntrospectionReport {
            http_status: status,
            latency_ms,
            viewer_authenticated,
            query_type_name,
            mutation_type_name,
            subscription_type_name,
            subscription_fields,
            subscription_object_type_kind,
            subscription_object_field_names,
            graphql_errors,
        })
    }

    /// Inspects `AgentSession` / `AgentActivity` subscription, query, mutation, and object fields,
    /// plus whether the authenticated viewer is an `actor=app` OAuth application identity.
    pub async fn introspect_agent_session_schema(
        &self,
        base_schema: &SchemaIntrospectionReport,
    ) -> Result<AgentSessionSchemaReport, LinearSyncError> {
        let mut graphql_errors = Vec::new();

        let agent_subscription_fields: Vec<IntrospectedField> = base_schema
            .subscription_fields
            .iter()
            .filter(|field| field.name.to_ascii_lowercase().contains("agent"))
            .cloned()
            .collect();

        // Check `viewer { id app }` best-effort so mock/older schemas without `app` don't abort.
        let viewer_is_app = match self.post_graphql(VIEWER_APP_PROBE_QUERY, json!({})).await {
            Ok((_status, _date, body)) => {
                graphql_errors.extend(extract_redacted_errors(&body, self.auth.raw_secret()));
                body.pointer("/data/viewer/app").and_then(Value::as_bool)
            }
            Err(err) => {
                graphql_errors.push(redact_secret_occurrences(
                    &err.to_string(),
                    self.auth.raw_secret(),
                ));
                None
            }
        };

        let mut agent_query_fields = Vec::new();
        if let Some(ref query_type) = base_schema.query_type_name {
            match self
                .post_graphql(
                    ROOT_TYPE_SLIM_FIELDS_QUERY,
                    json!({ "typeName": query_type }),
                )
                .await
            {
                Ok((_status, _date, body)) => {
                    graphql_errors.extend(extract_redacted_errors(&body, self.auth.raw_secret()));
                    if let Some(fields) = body
                        .pointer("/data/__type/fields")
                        .and_then(Value::as_array)
                    {
                        agent_query_fields = fields
                            .iter()
                            .filter_map(parse_introspected_field)
                            .filter(|field| field.name.to_ascii_lowercase().contains("agent"))
                            .collect();
                    }
                }
                Err(err) => graphql_errors.push(redact_secret_occurrences(
                    &err.to_string(),
                    self.auth.raw_secret(),
                )),
            }
        }

        let mut agent_mutation_fields = Vec::new();
        if let Some(ref mutation_type) = base_schema.mutation_type_name {
            match self
                .post_graphql(
                    ROOT_TYPE_SLIM_FIELDS_QUERY,
                    json!({ "typeName": mutation_type }),
                )
                .await
            {
                Ok((_status, _date, body)) => {
                    graphql_errors.extend(extract_redacted_errors(&body, self.auth.raw_secret()));
                    if let Some(fields) = body
                        .pointer("/data/__type/fields")
                        .and_then(Value::as_array)
                    {
                        agent_mutation_fields = fields
                            .iter()
                            .filter_map(parse_introspected_field)
                            .filter(|field| field.name.to_ascii_lowercase().contains("agent"))
                            .collect();
                    }
                }
                Err(err) => graphql_errors.push(redact_secret_occurrences(
                    &err.to_string(),
                    self.auth.raw_secret(),
                )),
            }
        }

        let agent_session_type_fields = self
            .introspect_type_field_names("AgentSession", &mut graphql_errors)
            .await;
        let agent_activity_type_fields = self
            .introspect_type_field_names("AgentActivity", &mut graphql_errors)
            .await;

        Ok(AgentSessionSchemaReport {
            viewer_is_app,
            agent_subscription_fields,
            agent_query_fields,
            agent_mutation_fields,
            agent_session_type_fields,
            agent_activity_type_fields,
            graphql_errors,
        })
    }

    /// Lightweight schema discovery for `watch` startup under a single `total_timeout` deadline:
    /// queries root `Subscription` fields, then fetches `AgentSession` and `AgentActivity` object
    /// field names concurrently within the remaining budget so a slow object-field lookup never
    /// discards already-discovered subscription roots.
    pub async fn introspect_agent_watch_schema(
        &self,
        total_timeout: Duration,
    ) -> Result<AgentSessionSchemaReport, LinearSyncError> {
        let deadline = tokio::time::Instant::now() + total_timeout;
        let mut graphql_errors = Vec::new();
        let (_status, _date, root_body) = tokio::time::timeout_at(
            deadline,
            self.post_graphql(ROOT_TYPES_INTROSPECTION_QUERY, json!({})),
        )
        .await
        .map_err(|_| {
            LinearSyncError::Http(format!(
                "watch schema root discovery timed out after {total_timeout:?}"
            ))
        })??;
        graphql_errors.extend(extract_redacted_errors(&root_body, self.auth.raw_secret()));

        let subscription_type_name = root_body
            .pointer("/data/__schema/subscriptionType/name")
            .and_then(Value::as_str)
            .map(str::to_string);

        let mut agent_subscription_fields = Vec::new();
        if let Some(ref sub_type) = subscription_type_name {
            let (_status, _date, sub_body) = tokio::time::timeout_at(
                deadline,
                self.post_graphql(ROOT_TYPE_SLIM_FIELDS_QUERY, json!({ "typeName": sub_type })),
            )
            .await
            .map_err(|_| {
                LinearSyncError::Http(format!(
                    "watch Subscription fields discovery timed out after {total_timeout:?}"
                ))
            })??;
            graphql_errors.extend(extract_redacted_errors(&sub_body, self.auth.raw_secret()));
            if let Some(fields) = sub_body
                .pointer("/data/__type/fields")
                .and_then(Value::as_array)
            {
                agent_subscription_fields = fields
                    .iter()
                    .filter_map(parse_introspected_field)
                    .filter(|field| field.name.to_ascii_lowercase().contains("agent"))
                    .collect();
            }
        }

        let need_session_fields = agent_subscription_fields.iter().any(|f| {
            f.return_type
                .trim_matches(|c| c == '!' || c == '[' || c == ']')
                == "AgentSession"
        });
        let need_activity_fields = agent_subscription_fields.iter().any(|f| {
            f.return_type
                .trim_matches(|c| c == '!' || c == '[' || c == ']')
                == "AgentActivity"
        });
        if !need_session_fields && !need_activity_fields {
            return Ok(AgentSessionSchemaReport {
                viewer_is_app: None,
                agent_subscription_fields,
                agent_query_fields: Vec::new(),
                agent_mutation_fields: Vec::new(),
                agent_session_type_fields: Vec::new(),
                agent_activity_type_fields: Vec::new(),
                graphql_errors,
            });
        }

        let mut session_errors = Vec::new();
        let mut activity_errors = Vec::new();
        let (session_res, activity_res) = tokio::join!(
            async {
                if need_session_fields {
                    tokio::time::timeout_at(
                        deadline,
                        self.introspect_type_field_names("AgentSession", &mut session_errors),
                    )
                    .await
                } else {
                    Ok(Vec::new())
                }
            },
            async {
                if need_activity_fields {
                    tokio::time::timeout_at(
                        deadline,
                        self.introspect_type_field_names("AgentActivity", &mut activity_errors),
                    )
                    .await
                } else {
                    Ok(Vec::new())
                }
            },
        );
        graphql_errors.extend(session_errors);
        graphql_errors.extend(activity_errors);

        let agent_session_type_fields = match session_res {
            Ok(fields) => fields,
            Err(_) => {
                graphql_errors.push(format!(
                    "AgentSession field discovery timed out after {total_timeout:?}"
                ));
                Vec::new()
            }
        };
        let agent_activity_type_fields = match activity_res {
            Ok(fields) => fields,
            Err(_) => {
                graphql_errors.push(format!(
                    "AgentActivity field discovery timed out after {total_timeout:?}"
                ));
                Vec::new()
            }
        };

        Ok(AgentSessionSchemaReport {
            viewer_is_app: None,
            agent_subscription_fields,
            agent_query_fields: Vec::new(),
            agent_mutation_fields: Vec::new(),
            agent_session_type_fields,
            agent_activity_type_fields,
            graphql_errors,
        })
    }

    async fn introspect_type_field_names(
        &self,
        type_name: &str,
        graphql_errors: &mut Vec<String>,
    ) -> Vec<String> {
        match self
            .post_graphql(TYPE_FIELD_NAMES_QUERY, json!({ "typeName": type_name }))
            .await
        {
            Ok((_status, _date, body)) => {
                graphql_errors.extend(extract_redacted_errors(&body, self.auth.raw_secret()));
                body.pointer("/data/__type/fields")
                    .and_then(Value::as_array)
                    .map(|fields| {
                        fields
                            .iter()
                            .filter_map(|field| {
                                field
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .map(str::to_string)
                            })
                            .collect()
                    })
                    .unwrap_or_default()
            }
            Err(err) => {
                graphql_errors.push(redact_secret_occurrences(
                    &err.to_string(),
                    self.auth.raw_secret(),
                ));
                Vec::new()
            }
        }
    }

    /// Emits an immediate `AgentActivity` thought acknowledgement on an `AgentSession` via
    /// `agentActivityCreate`, returning redacted RPC latency and completion timestamps.
    pub async fn create_agent_thought_activity(
        &self,
        agent_session_id: &str,
        body: &str,
        ephemeral: bool,
    ) -> Result<AgentActivityAckResult, LinearSyncError> {
        let trimmed_id = agent_session_id.trim();
        if trimmed_id.is_empty() {
            return Err(LinearSyncError::InvalidConfig {
                field: "agent_session_id",
                reason: "must be non-empty".to_string(),
            });
        }
        let started = Instant::now();
        let variables = json!({
            "input": {
                "agentSessionId": trimmed_id,
                "ephemeral": ephemeral,
                "content": {
                    "type": "thought",
                    "body": body,
                }
            }
        });
        let (_status, _date, response_body) = self
            .post_graphql(AGENT_ACTIVITY_CREATE_MUTATION, variables)
            .await?;
        let completed_at = Utc::now();
        let rpc_latency_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

        let errors = extract_redacted_errors(&response_body, self.auth.raw_secret());
        if !errors.is_empty() {
            return Err(LinearSyncError::GraphQl(errors.join("; ")));
        }

        let payload = response_body
            .pointer("/data/agentActivityCreate")
            .ok_or_else(|| {
                LinearSyncError::Decode(
                    "agentActivityCreate response missing `data.agentActivityCreate`".to_string(),
                )
            })?;
        let success = payload
            .get("success")
            .and_then(Value::as_bool)
            .ok_or_else(|| {
                LinearSyncError::Decode(
                    "agentActivityCreate response missing boolean `success`".to_string(),
                )
            })?;
        let created_at = payload
            .pointer("/agentActivity/createdAt")
            .and_then(Value::as_str)
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&Utc));

        Ok(AgentActivityAckResult {
            success,
            rpc_latency_ms,
            completed_at,
            created_at,
        })
    }

    /// Queries issues, comments, and projects updated at or after `since` for gap recovery,
    /// paginating each connection until `hasNextPage == false` (up to the default safety cap).
    pub async fn fetch_catchup_since(
        &self,
        since: DateTime<Utc>,
        limit_per_resource: usize,
    ) -> Result<Vec<NormalizedLinearEvent>, LinearSyncError> {
        self.fetch_catchup_by_resource(
            &ResourceWatermarks::uniform(Some(since)),
            limit_per_resource,
            DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE,
        )
        .await
    }

    /// Queries each resource with its own watermark window, paginating via `pageInfo` + `after`
    /// cursors until `hasNextPage == false` and failing explicitly if any resource fails or
    /// exceeds `max_pages_per_resource`.
    pub async fn fetch_catchup_by_resource(
        &self,
        windows: &ResourceWatermarks,
        limit_per_resource: usize,
        max_pages_per_resource: usize,
    ) -> Result<Vec<NormalizedLinearEvent>, LinearSyncError> {
        let outcome = self
            .fetch_catchup_by_resource_partial(windows, limit_per_resource, max_pages_per_resource)
            .await?;
        if let Some((_resource, err)) = outcome.failed_resources.into_iter().next() {
            return Err(err);
        }
        Ok(outcome.events)
    }

    /// Queries each resource independently so a failure or page-cap hit on one resource does not
    /// starve or discard recovered pages from sibling resources.
    pub async fn fetch_catchup_by_resource_partial(
        &self,
        windows: &ResourceWatermarks,
        limit_per_resource: usize,
        max_pages_per_resource: usize,
    ) -> Result<CatchUpBatchOutcome, LinearSyncError> {
        if max_pages_per_resource == 0 {
            return Err(LinearSyncError::InvalidConfig {
                field: "catchup_max_pages_per_resource",
                reason: "must be at least 1".to_string(),
            });
        }
        let page_size = limit_per_resource.clamp(1, 250);
        let observed_at = Utc::now();
        let mut events = Vec::new();
        let mut succeeded_resources = Vec::new();
        let mut failed_resources = Vec::new();
        let mut resource_server_times = ResourceWatermarks::default();
        let mut resource_server_instants = ResourceInstants::default();

        for (resource, query, connection_key, since_opt, server_side_filter) in [
            (
                ResourceKind::Issue,
                ISSUES_CATCHUP_QUERY,
                "issues",
                windows.issues,
                true,
            ),
            (
                ResourceKind::Comment,
                COMMENTS_CATCHUP_QUERY,
                "comments",
                windows.comments,
                true,
            ),
            (
                ResourceKind::Project,
                PROJECTS_CATCHUP_QUERY,
                "projects",
                windows.projects,
                true,
            ),
            (
                ResourceKind::AgentSession,
                AGENT_SESSIONS_CATCHUP_QUERY,
                "agentSessions",
                windows.agent_sessions,
                false,
            ),
        ] {
            let Some(since) = since_opt else {
                continue;
            };
            let mut resource_events = Vec::new();
            match self
                .fetch_resource_pages(
                    resource,
                    query,
                    connection_key,
                    since,
                    server_side_filter,
                    page_size,
                    max_pages_per_resource,
                    observed_at,
                    &mut resource_events,
                )
                .await
            {
                Ok(resource_server_sample) => {
                    if let Some((server_ts, request_started)) = resource_server_sample {
                        resource_server_times.set(resource, Some(server_ts));
                        resource_server_instants.set(resource, Some(request_started));
                    }
                    events.extend(resource_events);
                    succeeded_resources.push(resource);
                }
                Err(err) => {
                    failed_resources.push((resource, err));
                }
            }
        }

        events.sort_by(|a, b| {
            a.updated_at
                .cmp(&b.updated_at)
                .then_with(|| a.dedupe_key.cmp(&b.dedupe_key))
        });

        Ok(CatchUpBatchOutcome {
            events,
            succeeded_resources,
            failed_resources,
            resource_server_times,
            resource_server_instants,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_resource_pages(
        &self,
        resource: ResourceKind,
        query: &str,
        connection_key: &str,
        since: DateTime<Utc>,
        server_side_filter: bool,
        page_size: usize,
        max_pages: usize,
        observed_at: DateTime<Utc>,
        out: &mut Vec<NormalizedLinearEvent>,
    ) -> Result<Option<(DateTime<Utc>, Instant)>, LinearSyncError> {
        let mut after: Option<String> = None;
        let mut pages_fetched = 0_usize;
        let mut seen_cursors: HashSet<String> = HashSet::new();
        let mut earliest_server_time: Option<(DateTime<Utc>, Instant)> = None;
        let mut prev_updated_at: Option<DateTime<Utc>> = None;

        loop {
            pages_fetched = pages_fetched.saturating_add(1);
            let variables = if server_side_filter {
                json!({
                    "since": since.to_rfc3339(),
                    "first": page_size,
                    "after": after,
                })
            } else {
                json!({
                    "first": page_size,
                    "after": after,
                })
            };
            let request_started = Instant::now();
            let (_status, server_date, body) = self.post_graphql(query, variables).await?;
            if let Some(ts) = server_date {
                // Subtract local request duration plus 1s for HTTP Date 1-second truncation so
                // this lower bound precedes when the server executed the query snapshot.
                let adjustment =
                    ChronoDuration::from_std(request_started.elapsed() + Duration::from_secs(1))
                        .unwrap_or_else(|_| ChronoDuration::seconds(1));
                let lower_bound = ts - adjustment;
                earliest_server_time = Some(match earliest_server_time {
                    Some((existing_ts, existing_instant)) if existing_ts <= lower_bound => {
                        (existing_ts, existing_instant)
                    }
                    _ => (lower_bound, request_started),
                });
            }

            let errors = extract_redacted_errors(&body, self.auth.raw_secret());
            if !errors.is_empty() {
                return Err(LinearSyncError::GraphQl(errors.join("; ")));
            }

            let data = body.get("data").ok_or_else(|| {
                LinearSyncError::Decode("catch-up GraphQL response missing `data`".to_string())
            })?;
            let connection = data.get(connection_key).ok_or_else(|| {
                LinearSyncError::Decode(format!(
                    "catch-up GraphQL response missing `{connection_key}` connection"
                ))
            })?;

            let local_since = (!server_side_filter).then_some(since);
            let crossed_watermark = collect_resource_nodes(
                connection,
                connection_key,
                resource,
                observed_at,
                local_since,
                &mut prev_updated_at,
                out,
            )?;

            let page_info = connection.get("pageInfo").ok_or_else(|| {
                LinearSyncError::Decode(format!(
                    "catch-up `{connection_key}` connection missing `pageInfo`"
                ))
            })?;
            let has_next_page = page_info
                .get("hasNextPage")
                .and_then(Value::as_bool)
                .ok_or_else(|| {
                    LinearSyncError::Decode(format!(
                        "catch-up `{connection_key}.pageInfo` missing boolean `hasNextPage`"
                    ))
                })?;

            if crossed_watermark || !has_next_page {
                break;
            }

            if pages_fetched >= max_pages {
                return Err(LinearSyncError::CatchUpLimitExceeded {
                    resource,
                    pages_fetched,
                    max_pages,
                });
            }

            let end_cursor = page_info
                .get("endCursor")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|cursor| !cursor.is_empty())
                .ok_or_else(|| {
                    LinearSyncError::Decode(format!(
                        "catch-up `{connection_key}.pageInfo` reported hasNextPage=true without endCursor"
                    ))
                })?
                .to_string();

            if !seen_cursors.insert(end_cursor.clone()) {
                return Err(LinearSyncError::Decode(format!(
                    "catch-up `{connection_key}` returned repeated pagination cursor"
                )));
            }

            after = Some(end_cursor);
        }

        Ok(earliest_server_time)
    }

    /// Runs a diagnostic catch-up probe for issues, comments, and projects and returns redacted summaries.
    pub async fn probe_catchup(
        &self,
        since: DateTime<Utc>,
        limit_per_resource: usize,
    ) -> CatchUpProbeResult {
        self.probe_catchup_windows(
            &ResourceWatermarks::uniform(Some(since)),
            limit_per_resource,
        )
        .await
    }

    /// Runs a diagnostic catch-up probe for the configured per-resource watermark windows
    /// (allowing callers to include `agent_sessions` when opted in) and returns redacted summaries.
    pub async fn probe_catchup_windows(
        &self,
        windows: &ResourceWatermarks,
        limit_per_resource: usize,
    ) -> CatchUpProbeResult {
        if windows.is_empty() {
            return CatchUpProbeResult {
                succeeded: false,
                latency_ms: 0,
                since: Utc::now(),
                recovered_count: 0,
                sample_shapes: Vec::new(),
                error: Some(
                    "catch-up probe requires at least one configured resource watermark"
                        .to_string(),
                ),
            };
        }
        let started = Instant::now();
        let since = windows.overall_min().expect("checked non-empty windows");
        match self
            .fetch_catchup_by_resource(
                windows,
                limit_per_resource,
                DEFAULT_CATCHUP_MAX_PAGES_PER_RESOURCE,
            )
            .await
        {
            Ok(events) => {
                let sample_shapes = events
                    .iter()
                    .take(5)
                    .map(NormalizedLinearEvent::redacted_summary)
                    .collect();
                CatchUpProbeResult {
                    succeeded: true,
                    latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    since,
                    recovered_count: events.len(),
                    sample_shapes,
                    error: None,
                }
            }
            Err(err) => CatchUpProbeResult {
                succeeded: false,
                latency_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                since,
                recovered_count: 0,
                sample_shapes: Vec::new(),
                error: Some(redact_secret_occurrences(
                    &err.to_string(),
                    self.auth.raw_secret(),
                )),
            },
        }
    }

    async fn post_graphql(
        &self,
        query: &str,
        variables: Value,
    ) -> Result<(u16, Option<DateTime<Utc>>, Value), LinearSyncError> {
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
        let server_date = parse_http_date_header(response.headers());

        if !(200..300).contains(&status) {
            let error_bytes = read_bounded_body_truncating(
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
            return Err(LinearSyncError::HttpStatus {
                status,
                body_snippet: snippet,
            });
        }

        let body_bytes = read_bounded_body_strict(
            &mut response,
            self.max_response_bytes,
            self.auth.raw_secret(),
        )
        .await?;

        let parsed: Value = serde_json::from_slice(&body_bytes).map_err(|err| {
            LinearSyncError::Decode(redact_secret_occurrences(
                &err.to_string(),
                self.auth.raw_secret(),
            ))
        })?;

        Ok((status, server_date, parsed))
    }
}

pub(crate) fn parse_http_date_header(headers: &HeaderMap) -> Option<DateTime<Utc>> {
    headers
        .get(DATE)
        .and_then(|value| value.to_str().ok())
        .and_then(|raw| DateTime::parse_from_rfc2822(raw.trim()).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

async fn read_bounded_body_strict(
    response: &mut reqwest::Response,
    max_bytes: usize,
    raw_secret: &str,
) -> Result<Vec<u8>, LinearSyncError> {
    if let Some(content_len) = response.content_length()
        && content_len > max_bytes as u64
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

async fn read_bounded_body_truncating(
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

/// Collects normalized events from a connection's `nodes` array.
/// When `local_since` is `Some(watermark)` (for descending `orderBy: updatedAt` connections that
/// do not expose a server-side `filter` argument), verifies monotonic non-increasing `updatedAt`
/// ordering across nodes and pages, skips nodes older than `watermark`, and returns `Ok(true)`
/// once the watermark boundary is crossed.
fn collect_resource_nodes(
    connection: &Value,
    connection_key: &str,
    resource: ResourceKind,
    observed_at: DateTime<Utc>,
    local_since: Option<DateTime<Utc>>,
    prev_updated_at: &mut Option<DateTime<Utc>>,
    out: &mut Vec<NormalizedLinearEvent>,
) -> Result<bool, LinearSyncError> {
    let nodes = connection
        .get("nodes")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            LinearSyncError::Decode(format!(
                "catch-up `{connection_key}` connection missing array `nodes`"
            ))
        })?;

    let mut crossed_watermark = false;
    for (idx, node) in nodes.iter().enumerate() {
        let entity_id = node
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                LinearSyncError::Decode(format!(
                    "catch-up `{connection_key}.nodes[{idx}]` missing non-empty `id`"
                ))
            })?;
        let updated_raw = node
            .get("updatedAt")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                LinearSyncError::Decode(format!(
                    "catch-up `{connection_key}.nodes[{idx}]` missing `updatedAt`"
                ))
            })?;
        let updated_at = DateTime::parse_from_rfc3339(updated_raw)
            .map_err(|_| {
                LinearSyncError::Decode(format!(
                    "catch-up `{connection_key}.nodes[{idx}]` has invalid RFC3339 `updatedAt`"
                ))
            })?
            .with_timezone(&Utc);
        if let Some(since) = local_since {
            if let Some(prev) = *prev_updated_at
                && updated_at > prev
            {
                return Err(LinearSyncError::Decode(format!(
                    "catch-up `{connection_key}.nodes[{idx}]` violated descending `updatedAt` order ({updated_at} > {prev})"
                )));
            }
            *prev_updated_at = Some(updated_at);
            if updated_at < since {
                crossed_watermark = true;
            }
            if crossed_watermark {
                continue;
            }
        }
        let created_raw = node.get("createdAt").and_then(Value::as_str);
        let created_at = created_raw
            .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
            .map(|dt| dt.with_timezone(&Utc));
        let action = if created_raw == Some(updated_raw) {
            "create"
        } else {
            "update"
        };

        let issue = (resource == ResourceKind::Issue)
            .then(|| extract_issue_event_snapshot(node))
            .flatten();
        let comment = (resource == ResourceKind::Comment)
            .then(|| extract_comment_event_snapshot(node))
            .flatten();
        let agent_session = (resource == ResourceKind::AgentSession)
            .then(|| extract_agent_session_event_snapshot(node))
            .flatten();

        out.push(NormalizedLinearEvent {
            dedupe_key: NormalizedLinearEvent::build_dedupe_key(resource, entity_id, updated_at),
            resource,
            action: action.to_string(),
            entity_id: entity_id.to_string(),
            created_at,
            updated_at,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at,
            source: EventSource::CatchUpQuery,
            field_shape: json_field_shape(node),
            issue,
            comment,
            agent_session,
        });
    }

    Ok(crossed_watermark)
}

fn parse_introspected_field(field: &Value) -> Option<IntrospectedField> {
    let name = field.get("name")?.as_str()?.to_string();
    let description = field
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_string);
    let return_type = format_type_ref(field.get("type"));
    let arg_names = field
        .get("args")
        .and_then(Value::as_array)
        .map(|args| {
            args.iter()
                .filter_map(|arg| arg.get("name").and_then(Value::as_str).map(str::to_string))
                .collect()
        })
        .unwrap_or_default();

    Some(IntrospectedField {
        name,
        description,
        return_type,
        arg_names,
    })
}

fn format_type_ref(value: Option<&Value>) -> String {
    let Some(value) = value else {
        return "Unknown".to_string();
    };
    if let Some(name) = value.get("name").and_then(Value::as_str) {
        return name.to_string();
    }
    let kind = value
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("UNKNOWN");
    if let Some(of_type) = value.get("ofType") {
        let inner = format_type_ref(Some(of_type));
        match kind {
            "NON_NULL" => format!("{inner}!"),
            "LIST" => format!("[{inner}]"),
            _ => format!("{kind}({inner})"),
        }
    } else {
        kind.to_string()
    }
}

fn extract_redacted_errors(body: &Value, secret: &str) -> Vec<String> {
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
                    redact_secret_occurrences(&msg, secret)
                })
                .collect()
        })
        .unwrap_or_default()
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
