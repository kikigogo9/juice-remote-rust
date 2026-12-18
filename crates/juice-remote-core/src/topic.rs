//! Topic handling for the Events transport.
//!
//! The wire topic (part 0 of a multipart bus frame) is `name.` or `name.topic.`,
//! where `name` is the event type name. Subscriptions filter client-side by
//! longest `b"."`-prefix match against registered names, plus an optional topic
//! filter.

/// Build a ZMQ-style topic: `name.` when `topic` is `None`, otherwise
/// `name.topic.`. Returns owned bytes.
pub fn zmq_topic(name: &str, topic: Option<&str>) -> Vec<u8> {
    match topic {
        Some(topic) => format!("{name}.{topic}.").into_bytes(),
        None => format!("{name}.").into_bytes(),
    }
}

/// True when `zmq_topic` (the topic bytes of an incoming multipart frame) is
/// addressed to event type `name`: the topic is `name.` or `name.<rest>`.
///
/// A topic `foo.bar.` matches name `foo`; a topic `foo.` does **not** match
/// name `foobar`, and `foobar.` does not match `foo`. Names may themselves
/// contain dots (`Foo.Bar` matches `Foo.Bar.` and `Foo.Bar.x.`). Because
/// [`check_subscription_ambiguity`] rejects names that are `.`-prefixes of
/// each other, at most one registered name matches a topic, which makes this
/// prefix test equivalent to longest-prefix matching.
pub fn topic_matches(zmq_topic: &[u8], name: &str) -> bool {
    let name = name.as_bytes();
    zmq_topic.starts_with(name) && zmq_topic.get(name.len()) == Some(&b'.')
}

/// Error returned when a subscription's name prefix is ambiguous with an
/// existing one.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AmbiguousPrefix {
    /// `existing` is a `b"."`-delimited prefix of `new`.
    #[error("ambiguous subscription prefix: '{new}' has existing prefix '{existing}'")]
    ExistingIsPrefix {
        /// The already-registered name.
        existing: String,
        /// The newly-registered name that conflicts.
        new: String,
    },
    /// `new` is a `b"."`-delimited prefix of `existing`.
    #[error("ambiguous subscription prefix: '{new}' is a prefix of existing '{existing}'")]
    NewIsPrefix {
        /// The already-registered name.
        existing: String,
        /// The newly-registered name that conflicts.
        new: String,
    },
}

/// Reject ambiguous name prefixes (parity with Python `_store_msg_type`).
///
/// Two subscriptions are ambiguous when one name is a `b"."`-delimited prefix
/// of the other, because a frame for the shorter name would also match the
/// longer one's leading segment. Returns `Err` if registering `name` would be
/// ambiguous with any entry in `existing`.
///
/// `existing` holds `(topic_bytes, name)` pairs of already-registered
/// subscriptions; only the `name` field is used for the ambiguity check.
///
/// # Errors
///
/// Returns `Err` if `name` is a `b"."`-delimited prefix of (or prefixed by)
/// any already-registered name.
pub fn check_subscription_ambiguity(
    existing: &[(Vec<u8>, &str)],
    name: &str,
) -> Result<(), AmbiguousPrefix> {
    let name_bytes = name.as_bytes();
    for (_, existing_name) in existing {
        let eb = existing_name.as_bytes();
        // `name` is a prefix of `existing_name` (existing is longer and the
        // next byte after name's length is `.`).
        if eb.starts_with(name_bytes) && eb.get(name_bytes.len()) == Some(&b'.') {
            return Err(AmbiguousPrefix::NewIsPrefix {
                existing: existing_name.to_string(),
                new: name.to_string(),
            });
        }
        // `existing_name` is a prefix of `name`.
        if name_bytes.starts_with(eb) && name_bytes.get(eb.len()) == Some(&b'.') {
            return Err(AmbiguousPrefix::ExistingIsPrefix {
                existing: existing_name.to_string(),
                new: name.to_string(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zmq_topic_no_filter() {
        assert_eq!(zmq_topic("Ping", None), b"Ping.");
    }

    #[test]
    fn zmq_topic_with_filter() {
        assert_eq!(zmq_topic("Ping", Some("a.b")), b"Ping.a.b.");
    }

    #[test]
    fn topic_matches_exact() {
        assert!(topic_matches(b"Ping.", "Ping"));
    }

    #[test]
    fn topic_matches_with_subtopic() {
        assert!(topic_matches(b"Ping.a.b.", "Ping"));
    }

    #[test]
    fn topic_matches_rejects_longer_prefix() {
        // "Ping" must not match topic "Pinger." — different leading segment.
        assert!(!topic_matches(b"Pinger.", "Ping"));
    }

    #[test]
    fn topic_matches_empty() {
        assert!(!topic_matches(b"", "Ping"));
    }

    #[test]
    fn topic_matches_dotted_name() {
        assert!(topic_matches(b"Foo.Bar.", "Foo.Bar"));
        assert!(topic_matches(b"Foo.Bar.x.", "Foo.Bar"));
        assert!(!topic_matches(b"Foo.Baz.", "Foo.Bar"));
        assert!(!topic_matches(b"Foo.Bar", "Foo.Bar"));
    }

    #[test]
    fn ambiguity_none() {
        let existing: Vec<(Vec<u8>, &str)> = vec![(b"Foo.".to_vec(), "Foo")];
        assert!(check_subscription_ambiguity(&existing, "Bar").is_ok());
    }

    #[test]
    fn ambiguity_new_is_prefix() {
        let existing: Vec<(Vec<u8>, &str)> = vec![(b"Foo.Bar.".to_vec(), "Foo.Bar")];
        let err = check_subscription_ambiguity(&existing, "Foo").unwrap_err();
        assert!(matches!(err, AmbiguousPrefix::NewIsPrefix { .. }));
    }

    #[test]
    fn ambiguity_existing_is_prefix() {
        let existing: Vec<(Vec<u8>, &str)> = vec![(b"Foo.".to_vec(), "Foo")];
        let err = check_subscription_ambiguity(&existing, "Foo.Bar").unwrap_err();
        assert!(matches!(err, AmbiguousPrefix::ExistingIsPrefix { .. }));
    }
}
