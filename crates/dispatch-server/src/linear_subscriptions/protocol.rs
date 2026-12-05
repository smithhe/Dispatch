use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

/// Standard subprotocol header value for GraphQL over WebSocket (`graphql-ws`).
pub const GRAPHQL_TRANSPORT_WS_PROTOCOL: &str = "graphql-transport-ws";

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("failed to serialize graphql-transport-ws frame: {0}")]
    Serialize(String),
    #[error("failed to parse graphql-transport-ws frame: {0}")]
    Parse(String),
    #[error("missing required field `{0}` in graphql-transport-ws message")]
    MissingField(&'static str),
    #[error("unknown graphql-transport-ws message type `{0}`")]
    UnknownMessageType(String),
}

/// Payload for a `subscribe` operation in `graphql-transport-ws`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribePayload {
    pub query: String,
    #[serde(rename = "operationName", skip_serializing_if = "Option::is_none")]
    pub operation_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variables: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extensions: Option<Value>,
}

impl SubscribePayload {
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            operation_name: None,
            variables: None,
            extensions: None,
        }
    }

    pub fn with_operation_name(mut self, name: impl Into<String>) -> Self {
        self.operation_name = Some(name.into());
        self
    }

    pub fn with_variables(mut self, variables: Value) -> Self {
        self.variables = Some(variables);
        self
    }
}

/// Client-to-server messages defined by `graphql-transport-ws`.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type")]
pub enum ClientMessage {
    #[serde(rename = "connection_init")]
    ConnectionInit {
        #[serde(skip_serializing_if = "Option::is_none")]
        payload: Option<Value>,
    },
    #[serde(rename = "ping")]
    Ping {
        #[serde(skip_serializing_if = "Option::is_none")]
        payload: Option<Value>,
    },
    #[serde(rename = "pong")]
    Pong {
        #[serde(skip_serializing_if = "Option::is_none")]
        payload: Option<Value>,
    },
    #[serde(rename = "subscribe")]
    Subscribe {
        id: String,
        payload: SubscribePayload,
    },
    #[serde(rename = "complete")]
    Complete { id: String },
}

impl fmt::Debug for ClientMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConnectionInit { payload } => f
                .debug_struct("ConnectionInit")
                .field("payload", &payload.as_ref().map(|_| "[REDACTED]"))
                .finish(),
            Self::Ping { payload } => f.debug_struct("Ping").field("payload", payload).finish(),
            Self::Pong { payload } => f.debug_struct("Pong").field("payload", payload).finish(),
            Self::Subscribe { id, payload } => f
                .debug_struct("Subscribe")
                .field("id", id)
                .field("payload", payload)
                .finish(),
            Self::Complete { id } => f.debug_struct("Complete").field("id", id).finish(),
        }
    }
}

impl ClientMessage {
    /// Builds a `connection_init` frame carrying the Authorization credential in its payload.
    pub fn connection_init_with_authorization(authorization_header: &str) -> Self {
        Self::ConnectionInit {
            payload: Some(json!({
                "Authorization": authorization_header,
                "authorization": authorization_header,
            })),
        }
    }

    pub fn ping(payload: Option<Value>) -> Self {
        Self::Ping { payload }
    }

    pub fn pong(payload: Option<Value>) -> Self {
        Self::Pong { payload }
    }

    pub fn subscribe(id: impl Into<String>, payload: SubscribePayload) -> Self {
        Self::Subscribe {
            id: id.into(),
            payload,
        }
    }

    pub fn complete(id: impl Into<String>) -> Self {
        Self::Complete { id: id.into() }
    }

    pub fn to_json(&self) -> Result<String, ProtocolError> {
        serde_json::to_string(self).map_err(|err| ProtocolError::Serialize(err.to_string()))
    }
}

/// Server-to-client messages defined by `graphql-transport-ws`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type")]
pub enum ServerMessage {
    #[serde(rename = "connection_ack")]
    ConnectionAck {
        #[serde(skip_serializing_if = "Option::is_none")]
        payload: Option<Value>,
    },
    #[serde(rename = "ping")]
    Ping {
        #[serde(skip_serializing_if = "Option::is_none")]
        payload: Option<Value>,
    },
    #[serde(rename = "pong")]
    Pong {
        #[serde(skip_serializing_if = "Option::is_none")]
        payload: Option<Value>,
    },
    #[serde(rename = "next")]
    Next { id: String, payload: Value },
    #[serde(rename = "error")]
    Error { id: String, payload: Value },
    #[serde(rename = "complete")]
    Complete { id: String },
}

impl ServerMessage {
    pub fn from_json(raw: &str) -> Result<Self, ProtocolError> {
        let mut obj: serde_json::Map<String, Value> =
            serde_json::from_str(raw).map_err(|err| ProtocolError::Parse(err.to_string()))?;

        let msg_type = obj
            .remove("type")
            .and_then(|value| value.as_str().map(str::to_string))
            .ok_or(ProtocolError::MissingField("type"))?;

        match msg_type.as_str() {
            "connection_ack" => Ok(Self::ConnectionAck {
                payload: obj.remove("payload"),
            }),
            "ping" => Ok(Self::Ping {
                payload: obj.remove("payload"),
            }),
            "pong" => Ok(Self::Pong {
                payload: obj.remove("payload"),
            }),
            "next" => {
                let id = take_required_string(&mut obj, "id")?;
                let payload = obj
                    .remove("payload")
                    .ok_or(ProtocolError::MissingField("payload"))?;
                Ok(Self::Next { id, payload })
            }
            "error" => {
                let id = take_required_string(&mut obj, "id")?;
                let payload = obj
                    .remove("payload")
                    .ok_or(ProtocolError::MissingField("payload"))?;
                Ok(Self::Error { id, payload })
            }
            "complete" => {
                let id = take_required_string(&mut obj, "id")?;
                Ok(Self::Complete { id })
            }
            other => Err(ProtocolError::UnknownMessageType(other.to_string())),
        }
    }
}

fn take_required_string(
    obj: &mut serde_json::Map<String, Value>,
    field: &'static str,
) -> Result<String, ProtocolError> {
    obj.remove(field)
        .and_then(|value| value.as_str().map(str::to_string))
        .filter(|value| !value.is_empty())
        .ok_or(ProtocolError::MissingField(field))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_connection_init_debug_redacts_secret_payload() {
        let msg = ClientMessage::connection_init_with_authorization("lin_api_super_secret_token");
        let debug = format!("{msg:?}");
        assert!(!debug.contains("lin_api_super_secret_token"));
        assert!(debug.contains("[REDACTED]"));

        let wire = msg.to_json().expect("serialize connection_init");
        let parsed: Value = serde_json::from_str(&wire).expect("parse wire json");
        assert_eq!(parsed["type"], "connection_init");
        assert_eq!(
            parsed["payload"]["Authorization"],
            "lin_api_super_secret_token"
        );
    }

    #[test]
    fn parses_all_standard_server_frames() {
        assert_eq!(
            ServerMessage::from_json(r#"{"type":"connection_ack"}"#).expect("ack"),
            ServerMessage::ConnectionAck { payload: None }
        );
        assert_eq!(
            ServerMessage::from_json(r#"{"type":"ping","payload":{"ts":1}}"#).expect("ping"),
            ServerMessage::Ping {
                payload: Some(json!({"ts": 1}))
            }
        );
        assert_eq!(
            ServerMessage::from_json(r#"{"type":"pong"}"#).expect("pong"),
            ServerMessage::Pong { payload: None }
        );
        assert_eq!(
            ServerMessage::from_json(r#"{"type":"next","id":"sub-1","payload":{"data":{}}}"#)
                .expect("next"),
            ServerMessage::Next {
                id: "sub-1".into(),
                payload: json!({"data": {}})
            }
        );
        assert_eq!(
            ServerMessage::from_json(
                r#"{"type":"error","id":"sub-1","payload":[{"message":"boom"}]}"#
            )
            .expect("error"),
            ServerMessage::Error {
                id: "sub-1".into(),
                payload: json!([{"message": "boom"}])
            }
        );
        assert_eq!(
            ServerMessage::from_json(r#"{"type":"complete","id":"sub-1"}"#).expect("complete"),
            ServerMessage::Complete { id: "sub-1".into() }
        );
    }

    #[test]
    fn rejects_invalid_or_unknown_server_frames() {
        assert_eq!(
            ServerMessage::from_json(r#"{"type":"next","payload":{}}"#),
            Err(ProtocolError::MissingField("id"))
        );
        assert_eq!(
            ServerMessage::from_json(r#"{"type":"legacy_ka"}"#),
            Err(ProtocolError::UnknownMessageType("legacy_ka".into()))
        );
    }
}
