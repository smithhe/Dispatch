use std::fmt;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    EventSource, LinearAuth, LinearSyncError, NormalizedLinearEvent, RedactedEventSummary,
    ResourceKind, json_field_shape, redact_secret_occurrences,
};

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

const CATCHUP_QUERY: &str = r#"
query DispatchCatchUpSince($since: DateTimeOrDuration!, $first: Int!) {
  issues(
    first: $first
    filter: { updatedAt: { gte: $since } }
    orderBy: updatedAt
  ) {
    nodes {
      id
      createdAt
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
  comments(
    first: $first
    filter: { updatedAt: { gte: $since } }
    orderBy: updatedAt
  ) {
    nodes {
      id
      createdAt
      updatedAt
      issue {
        id
      }
    }
  }
  projects(
    first: $first
    filter: { updatedAt: { gte: $since } }
    orderBy: updatedAt
  ) {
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
pub struct CatchUpProbeResult {
    pub succeeded: bool,
    pub latency_ms: u64,
    pub since: DateTime<Utc>,
    pub recovered_count: usize,
    pub sample_shapes: Vec<RedactedEventSummary>,
    pub error: Option<String>,
}

/// Secret-safe HTTP GraphQL client for schema introspection and missed-event gap recovery.
#[derive(Clone)]
pub struct LinearHttpClient {
    http_url: String,
    auth: LinearAuth,
    client: reqwest::Client,
}

impl fmt::Debug for LinearHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinearHttpClient")
            .field("http_url", &self.http_url)
            .field("auth", &self.auth)
            .finish()
    }
}

impl LinearHttpClient {
    pub fn new(
        http_url: impl Into<String>,
        auth: LinearAuth,
        timeout: Duration,
    ) -> Result<Self, LinearSyncError> {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .user_agent(concat!("dispatch-linear-spike/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| LinearSyncError::Http(err.to_string()))?;

        Ok(Self {
            http_url: http_url.into(),
            auth,
            client,
        })
    }

    /// Executes lightweight authenticated GraphQL introspection queries (staying well within
    /// Linear's GraphQL query complexity budget) to verify whether the API exposes a root
    /// `subscriptionType` and what fields (if any) it supports.
    pub async fn introspect_schema(&self) -> Result<SchemaIntrospectionReport, LinearSyncError> {
        let started = Instant::now();
        let (status, body) = self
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
            let (_sub_status, sub_body) = self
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
        let (_obj_status, obj_body) = self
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

    /// Queries issues, comments, and projects updated at or after `since` for gap recovery.
    pub async fn fetch_catchup_since(
        &self,
        since: DateTime<Utc>,
        limit_per_resource: usize,
    ) -> Result<Vec<NormalizedLinearEvent>, LinearSyncError> {
        let variables = json!({
            "since": since.to_rfc3339(),
            "first": limit_per_resource.clamp(1, 250),
        });
        let (_status, body) = self.post_graphql(CATCHUP_QUERY, variables).await?;

        let errors = extract_redacted_errors(&body, self.auth.raw_secret());
        if !errors.is_empty() {
            return Err(LinearSyncError::GraphQl(errors.join("; ")));
        }

        let data = body.get("data").ok_or_else(|| {
            LinearSyncError::Decode("catch-up GraphQL response missing `data`".to_string())
        })?;
        let observed_at = Utc::now();

        let mut events = Vec::new();
        collect_resource_nodes(
            data,
            "issues",
            ResourceKind::Issue,
            observed_at,
            &mut events,
        );
        collect_resource_nodes(
            data,
            "comments",
            ResourceKind::Comment,
            observed_at,
            &mut events,
        );
        collect_resource_nodes(
            data,
            "projects",
            ResourceKind::Project,
            observed_at,
            &mut events,
        );

        events.sort_by(|a, b| {
            a.updated_at
                .cmp(&b.updated_at)
                .then_with(|| a.dedupe_key.cmp(&b.dedupe_key))
        });

        Ok(events)
    }

    /// Runs a diagnostic catch-up probe and returns redacted summaries.
    pub async fn probe_catchup(
        &self,
        since: DateTime<Utc>,
        limit_per_resource: usize,
    ) -> CatchUpProbeResult {
        let started = Instant::now();
        match self.fetch_catchup_since(since, limit_per_resource).await {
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
    ) -> Result<(u16, Value), LinearSyncError> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let auth_header =
            HeaderValue::from_str(&self.auth.authorization_header_value()).map_err(|_| {
                LinearSyncError::InvalidEndpoint {
                    field: "LINEAR_API_KEY",
                    reason: "authorization header contains invalid characters".to_string(),
                }
            })?;
        headers.insert(AUTHORIZATION, auth_header);

        let response = self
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
        let text = response.text().await.map_err(|err| {
            LinearSyncError::Http(redact_secret_occurrences(
                &err.to_string(),
                self.auth.raw_secret(),
            ))
        })?;

        if !(200..300).contains(&status) {
            let snippet = truncate_snippet(
                &redact_secret_occurrences(&text, self.auth.raw_secret()),
                300,
            );
            return Err(LinearSyncError::HttpStatus {
                status,
                body_snippet: snippet,
            });
        }

        let parsed: Value = serde_json::from_str(&text).map_err(|err| {
            LinearSyncError::Decode(redact_secret_occurrences(
                &err.to_string(),
                self.auth.raw_secret(),
            ))
        })?;

        Ok((status, parsed))
    }
}

fn collect_resource_nodes(
    data: &Value,
    connection_key: &str,
    resource: ResourceKind,
    observed_at: DateTime<Utc>,
    out: &mut Vec<NormalizedLinearEvent>,
) {
    let Some(nodes) = data
        .get(connection_key)
        .and_then(|conn| conn.get("nodes"))
        .and_then(Value::as_array)
    else {
        return;
    };

    for node in nodes {
        let Some(entity_id) = node.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Some(updated_raw) = node.get("updatedAt").and_then(Value::as_str) else {
            continue;
        };
        let Ok(updated_at) = DateTime::parse_from_rfc3339(updated_raw) else {
            continue;
        };
        let updated_at = updated_at.with_timezone(&Utc);
        let created_raw = node.get("createdAt").and_then(Value::as_str);
        let action = if created_raw == Some(updated_raw) {
            "create"
        } else {
            "update"
        };

        out.push(NormalizedLinearEvent {
            dedupe_key: NormalizedLinearEvent::build_dedupe_key(resource, entity_id, updated_at),
            resource,
            action: action.to_string(),
            entity_id: entity_id.to_string(),
            updated_at,
            observed_at,
            source: EventSource::CatchUpQuery,
            field_shape: json_field_shape(node),
        });
    }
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
