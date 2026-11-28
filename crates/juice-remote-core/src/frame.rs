//! Protocol frames for the Reverse Channel.

use serde::{Deserialize, Serialize};

/// Remote → server, first frame on the channel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Announcement {
    pub name: String,
}

/// Server → remote, answer to the announcement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ack {
    pub accepted: bool,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub error: Option<String>,
}

/// Server → remote: a task to execute.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct TaskEnvelope {
    pub id: String,
    #[serde(default)]
    pub target: Option<String>,
    #[serde(rename = "type")]
    pub task_type: String,
    #[serde(default = "empty_object")]
    pub metadata: serde_json::Value,
    #[serde(default = "empty_object")]
    pub payload: serde_json::Value,
}

/// Remote → server results.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TaskResult {
    Ok {
        id: String,
        #[serde(rename = "status")]
        status: String,
        result: serde_json::Value,
    },
    Error {
        id: String,
        #[serde(rename = "status")]
        status: String,
        ename: String,
        evalue: String,
        traceback: String,
    },
}

impl TaskResult {
    pub fn ok(id: impl Into<String>, result: serde_json::Value) -> Self {
        Self::Ok {
            id: id.into(),
            status: "ok".into(),
            result,
        }
    }

    pub fn error(
        id: impl Into<String>,
        ename: impl Into<String>,
        evalue: impl Into<String>,
        traceback: impl Into<String>,
    ) -> Self {
        Self::Error {
            id: id.into(),
            status: "error".into(),
            ename: ename.into(),
            evalue: evalue.into(),
            traceback: traceback.into(),
        }
    }
}

fn empty_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn announcement_roundtrip() {
        let a = Announcement {
            name: "test".into(),
        };
        let json = serde_json::to_string(&a).unwrap();
        assert_eq!(json, r#"{"name":"test"}"#);
        let decoded: Announcement = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, a);
    }

    #[test]
    fn ack_accepted_json() {
        let ack = Ack {
            accepted: true,
            error: None,
        };
        let json = serde_json::to_string(&ack).unwrap();
        assert_eq!(json, r#"{"accepted":true}"#);
    }

    #[test]
    fn ack_rejected_json() {
        let ack = Ack {
            accepted: false,
            error: Some("reason".into()),
        };
        let json = serde_json::to_string(&ack).unwrap();
        assert_eq!(json, r#"{"accepted":false,"error":"reason"}"#);
    }

    #[test]
    fn task_envelope_deserialization() {
        let json = json!({
            "id": "123",
            "target": "remote",
            "type": "Ping",
            "metadata": {"foo": "bar"},
            "payload": {"message": "hello"}
        });
        let env: TaskEnvelope = serde_json::from_value(json).unwrap();
        assert_eq!(env.id, "123");
        assert_eq!(env.task_type, "Ping");
        assert_eq!(env.payload["message"], "hello");
    }

    #[test]
    fn task_result_ok_json() {
        let r = TaskResult::ok("id1", json!("hello"));
        let json = serde_json::to_string(&r).unwrap();
        assert_eq!(json, r#"{"id":"id1","status":"ok","result":"hello"}"#);
    }

    #[test]
    fn task_result_error_json() {
        let r = TaskResult::error("id2", "ValueError", "oops", "");
        let json = serde_json::to_string(&r).unwrap();
        assert_eq!(
            json,
            r#"{"id":"id2","status":"error","ename":"ValueError","evalue":"oops","traceback":""}"#
        );
    }
}
