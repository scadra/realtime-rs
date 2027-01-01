//! The messages the server sends, as supabase-swift's
//! `RealtimeCore+Inbound.swift`.

use serde_json::Value;

use super::{ChannelId, Delivery, Effect, Machine};
use crate::{
    BroadcastMessage, ErrorKind, PostgresChange,
    protocol::{DecodedBroadcast, Message},
};

impl Machine {
    /// Routes a message from the server: heartbeat replies on the `phoenix`
    /// topic, then the close, the error, the `system` report and the join
    /// reply of a channel, then the frames of a live channel.
    pub(super) fn receive(&mut self, message: Message) -> Vec<Effect> {
        if message.topic == "phoenix" {
            return self.receive_heartbeat_reply(&message);
        }
        match message.event.as_str() {
            "phx_close" => self.receive_close(&message),
            "phx_error" => self.receive_channel_error(&message),
            "system" => self.receive_system(&message),
            "phx_reply" => {
                let pushed = message.ref_.as_deref().and_then(|ref_| {
                    Some((ref_, self.channel_awaiting_reply(&message.topic, ref_)?))
                });
                match pushed {
                    Some((ref_, channel)) => self.receive_push_reply(&message, ref_, channel),
                    None => self.receive_join_reply(&message),
                }
            }
            _ => self.receive_frame(message),
        }
    }

    /// Routes a frame to the live channel of its topic: a broadcast or a
    /// Postgres change goes to its streams, and a presence state or diff to
    /// its presence. A frame for a topic with no live
    /// channel, or whose event is not handled yet, is dropped.
    fn receive_frame(&mut self, message: Message) -> Vec<Effect> {
        let Some(channel) = self.routed_channel(&message.topic, None) else {
            tracing::debug!(
                "Dropping '{}' for unknown topic '{}'",
                message.event,
                message.topic
            );
            return Vec::new();
        };
        match message.event.as_str() {
            "broadcast" => {
                let topic = super::topic(&message.topic).to_owned();
                let Some(broadcast) = BroadcastMessage::from_text(message.payload) else {
                    tracing::debug!("Dropping a broadcast without an event on '{topic}'");
                    return Vec::new();
                };
                vec![Effect::Deliver(channel, Delivery::Broadcast(broadcast))]
            }
            "postgres_changes" => self.receive_postgres_change(&message, channel),
            "presence_state" | "presence_diff" => self.receive_presence(&message, channel),
            _ => {
                tracing::debug!(
                    "Dropping '{}' on '{}': unhandled event type",
                    message.event,
                    super::topic(&message.topic)
                );
                Vec::new()
            }
        }
    }

    /// Delivers the Postgres change `message` with the bindings the server
    /// echoed whose ids it names, as supabase-swift's
    /// `receivePostgresChange`. A change without `data`, or that does not
    /// decode, is dropped with a log line that holds no value of the row.
    fn receive_postgres_change(&self, message: &Message, channel: ChannelId) -> Vec<Effect> {
        let Some(data) = message.payload.get("data") else {
            tracing::debug!("Expected \"data\" key in message payload.");
            return Vec::new();
        };
        let Some(change) = data.as_object().and_then(PostgresChange::from_data) else {
            tracing::debug!(
                "Dropping a Postgres change on '{}': {:?}",
                super::topic(&message.topic),
                ErrorKind::Decoding
            );
            return Vec::new();
        };
        let ids: Vec<i64> = message
            .payload
            .get("ids")
            .and_then(Value::as_array)
            .map(|ids| ids.iter().filter_map(Value::as_i64).collect())
            .unwrap_or_default();
        let matched: Vec<_> = self
            .channels
            .get(&channel)
            .map(|record| {
                record
                    .server_changes
                    .iter()
                    .filter(|binding| ids.contains(&binding.id))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        vec![Effect::Deliver(
            channel,
            Delivery::PostgresChange { change, matched },
        )]
    }

    /// Applies the `presence_state` or `presence_diff` `message` to
    /// `channel`, and delivers the change with the new state unless it
    /// changed nothing, as supabase-swift's `receivePresence`. A diff
    /// before the join's first state waits for it, unless the join has no
    /// presence: then it is dropped, where supabase-swift keeps it without
    /// bound. Presence for a join that is not the current one is dropped.
    fn receive_presence(&mut self, message: &Message, channel: ChannelId) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        // Presence for an earlier join carries that join's `join_ref`. The
        // diffs the server fastlanes carry none.
        if let Some(join_ref) = message
            .join_ref
            .as_deref()
            .filter(|join_ref| record.current_join_ref() != Some(join_ref))
        {
            tracing::debug!(
                "Ignoring presence for stale join_ref {join_ref} on '{}'",
                super::topic(&message.topic)
            );
            return Vec::new();
        }
        let change = if message.event == "presence_state" {
            Some(record.presence.apply_state(&message.payload))
        } else if record.presence.has_state() || record.joins_with_presence() {
            record.presence.apply_diff(&message.payload)
        } else {
            // A public channel gets the diffs of its members even when its
            // join did not ask for presence, and no state ever comes for
            // them to wait for.
            tracing::debug!(
                "Dropping a presence diff on '{}': the join has no presence state",
                super::topic(&message.topic)
            );
            return Vec::new();
        };
        // A diff that waits for the join's first state changes nothing yet.
        let Some(change) = change.filter(|change| !change.is_empty()) else {
            return Vec::new();
        };
        vec![Effect::Deliver(
            channel,
            Delivery::Presence {
                change,
                state: record.presence.state().clone(),
            },
        )]
    }

    /// Delivers a binary broadcast to the live channel of its wire topic.
    pub(super) fn receive_binary_broadcast(&mut self, broadcast: DecodedBroadcast) -> Vec<Effect> {
        let Some(channel) = self.routed_channel(&broadcast.topic, None) else {
            tracing::debug!(
                "Dropping a binary broadcast for unknown topic '{}'",
                broadcast.topic
            );
            return Vec::new();
        };
        vec![Effect::Deliver(
            channel,
            Delivery::Broadcast(BroadcastMessage::from_binary(broadcast)),
        )]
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

/// The reason an error reply to a push gives: its `response.error`, or else
/// as [`reply_reason`], as supabase-swift's `pushReplyReason`.
pub(super) fn push_reply_reason(message: &Message, default: &str) -> String {
    message
        .payload
        .get("response")
        .and_then(|response| response.get("error"))
        .and_then(|error| error.as_str())
        .map_or_else(|| reply_reason(message, default), str::to_owned)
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
