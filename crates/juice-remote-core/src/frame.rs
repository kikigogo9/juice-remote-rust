/// Remote → server, first frame on the channel.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Announcement { pub name: String }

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
    pub task_type: String,          // `type` is a Rust reserved word → rename
    #[serde(default = "frame::empty_object")]
    pub metadata: serde_json::Value,
    #[serde(default = "frame::empty_object")]
    pub payload: serde_json::Value,
}

/// Remote → server results (both variants appear on the same channel).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TaskResult {
    Ok {
        id: String,
        #[serde(rename = "status")]
        status: String,             // "ok"
        result: serde_json::Value,
    },
    Error {
        id: String,
        #[serde(rename = "status")]
        status: String,             // "error"
        ename: String,
        evalue: String,
        traceback: String,
    },
}

impl TaskResult {
    pub fn ok(id: impl Into<String>, result: serde_json::Value) -> Self;
    pub fn error(id: impl Into<String>, ename: impl Into<String>,
                 evalue: impl Into<String>, traceback: impl Into<String>) -> Self;
}
