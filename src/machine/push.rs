//! What a subscribed channel sends, as supabase-swift's
//! `RealtimeCore+Push.swift`.

use super::{ChannelId, Effect, Machine, Outcome, Phase, WaiterId};
use serde_json::{Map, Value};

use crate::{RealtimeError, protocol::MAX_HEADER_FIELD_BYTES};

impl Machine {
    /// Sends a broadcast on `channel` as a binary frame. The waiter returns
    /// once the frame is queued. Only a subscribed channel on an open socket
    /// sends; otherwise the waiter fails, and nothing is kept to send later.
    /// On a subscribed channel, an event or wire topic over 255 bytes fails
    /// the waiter as an invalid request, and nothing is sent.
    pub(super) fn broadcast(
        &mut self,
        channel: ChannelId,
        event: String,
        payload: Map<String, Value>,
        waiter: WaiterId,
    ) -> Vec<Effect> {
        let Some((join_ref, topic)) = self.subscribed_join_ref(channel) else {
            tracing::debug!(
                "Dropping broadcast '{event}' for channel '{}': not subscribed",
                self.topic_of(channel)
            );
            return vec![Effect::Resume(
                waiter,
                Outcome::Failure(RealtimeError::not_subscribed()),
            )];
        };
        if event.len() > MAX_HEADER_FIELD_BYTES || topic.len() > MAX_HEADER_FIELD_BYTES {
            return vec![Effect::Resume(
                waiter,
                Outcome::Failure(RealtimeError::broadcast_field_too_long()),
            )];
        }
        let ref_ = self.make_ref();
        vec![
            Effect::SendBroadcast {
                join_ref,
                ref_,
                topic,
                event,
                payload,
            },
            Effect::Resume(waiter, Outcome::Success),
        ]
    }

    /// The topic of `channel`, for log lines; its id when it has no record,
    /// as supabase-swift's `topic(of:)`.
    fn topic_of(&self, channel: ChannelId) -> String {
        self.channels.get(&channel).map_or_else(
            || channel.0.to_string(),
            |record| super::topic(&record.wire_topic).to_owned(),
        )
    }

    /// The join ref and the wire topic of `channel` when it is subscribed on
    /// an open socket.
    fn subscribed_join_ref(&self, channel: ChannelId) -> Option<(String, String)> {
        let record = self.channels.get(&channel)?;
        match &record.phase {
            Phase::Subscribed { join_ref } if self.is_connected() => {
                Some((join_ref.clone(), record.wire_topic.clone()))
            }
            _ => None,
        }
    }
}
