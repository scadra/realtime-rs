//! The messages the server sends, as supabase-swift's
//! `RealtimeCore+Inbound.swift`.

use super::{ChannelId, Effect, Machine};
use crate::protocol::Message;

impl Machine {
    /// Routes a message from the server: heartbeat replies on the `phoenix`
    /// topic, then the close, the error and the join reply of a channel.
    /// Every other message is dropped until its issue.
    pub(super) fn receive(&mut self, message: Message) -> Vec<Effect> {
        if message.topic == "phoenix" {
            return self.receive_heartbeat_reply(&message);
        }
        match message.event.as_str() {
            "phx_close" => self.receive_close(&message),
            "phx_error" => self.receive_channel_error(&message),
            "phx_reply" => self.receive_join_reply(&message),
            _ => {
                match self.routed_channel(&message.topic, None) {
                    Some(_) => tracing::debug!(
                        "Dropping '{}' on '{}': unhandled event type",
                        message.event,
                        super::topic(&message.topic)
                    ),
                    None => tracing::debug!(
                        "Dropping '{}' for unknown topic '{}'",
                        message.event,
                        message.topic
                    ),
                }
                Vec::new()
            }
        }
    }

    /// The channel of `message` whose frames carry `join_ref`, as
    /// [`Machine::routed_channel`]. A frame that matches no channel is
    /// logged.
    pub(super) fn route(&self, message: &Message, join_ref: Option<&str>) -> Option<ChannelId> {
        let channel = self.routed_channel(&message.topic, join_ref);
        if channel.is_none() {
            tracing::debug!(
                "Dropping '{}' on '{}': no channel for join_ref {}",
                message.event,
                message.topic,
                join_ref.unwrap_or("<none>")
            );
        }
        channel
    }

    /// The channel of the wire topic `topic` whose frames carry `join_ref`:
    /// the channel of that join, or of the leave that ends it. With no
    /// `join_ref`, the live channel of the topic.
    fn routed_channel(&self, topic: &str, join_ref: Option<&str>) -> Option<ChannelId> {
        self.channels
            .iter()
            .find(|(_, record)| {
                record.wire_topic == topic
                    && match join_ref {
                        Some(join_ref) => record.inbound_join_ref() == Some(join_ref),
                        // The live channel of the topic, not one being
                        // removed.
                        None => !record.is_removing,
                    }
            })
            .map(|(channel, _)| *channel)
    }
}

/// The status of a reply, such as `"ok"` or `"error"`.
pub(super) fn reply_status(message: &Message) -> Option<&str> {
    message.payload.get("status")?.as_str()
}

/// The reason an error reply gives: its `response.reason`, or a `response`
/// that is a string, or else `default`.
pub(super) fn reply_reason(message: &Message, default: &str) -> String {
    let response = message.payload.get("response");
    response
        .and_then(|response| response.get("reason"))
        .and_then(|reason| reason.as_str())
        .or_else(|| response.and_then(|response| response.as_str()))
        .unwrap_or(default)
        .to_owned()
}
