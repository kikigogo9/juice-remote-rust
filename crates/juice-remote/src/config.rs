#[derive(Debug, Clone)]
pub struct RemoteConfig {
    pub max_message_size: usize,
}

impl Default for RemoteConfig {
    fn default() -> Self {
        Self {
            max_message_size: 50 * 1024 * 1024,
        }
    }
}
