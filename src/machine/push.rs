//! What a subscribed channel sends, as supabase-swift's
//! `RealtimeCore+Push.swift`.

use serde_json::{Map, Value};

use super::{ChannelId, Effect, Machine, Outcome, Phase, TimerId, WaiterId, inbound};
use crate::{
    RealtimeError,
    protocol::{FramePayload, MAX_HEADER_FIELD_BYTES, Message},
};

impl Machine {
    /// Sends `event` with `payload` on `channel`, and waits for the server's
    /// reply within the request timeout. Only a subscribed channel on an
    /// open socket sends; otherwise the waiter fails, and nothing is kept to
    /// send later.
    pub(super) fn push(
        &mut self,
        channel: ChannelId,
        event: String,
        payload: Map<String, Value>,
        waiter: WaiterId,
    ) -> Vec<Effect> {
        let Some((join_ref, topic)) = self.subscribed_join_ref(channel) else {
            tracing::debug!(
                "Dropping push '{event}' for channel '{}': not subscribed",
                self.topic_of(channel)
            );
            return vec![Effect::Resume(
                waiter,
                Outcome::Failure(RealtimeError::not_subscribed()),
            )];
        };
        let ref_ = self.make_ref();
        let send = Effect::Send(Message {
            join_ref: Some(join_ref),
            ref_: Some(ref_.clone()),
            topic,
            event,
            payload,
        });
        vec![send, self.await_reply(channel, ref_, waiter)]
    }

    /// Sends a broadcast on `channel` as a binary frame, with `metadata`
    /// when there is some. The waiter returns once the frame is queued, or,
    /// when the channel acknowledges broadcasts, once the server replies,
    /// within the request timeout. Only a subscribed channel on an open
    /// socket sends; otherwise the waiter fails, and nothing is kept to send
    /// later.
    /// On a subscribed channel, an event or wire topic over 255 bytes fails
    /// the waiter as an invalid request, and nothing is sent.
    pub(super) fn broadcast(
        &mut self,
        channel: ChannelId,
        event: String,
        payload: FramePayload,
        metadata: Option<Map<String, Value>>,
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
        let send = Effect::SendBroadcast {
            join_ref,
            ref_: ref_.clone(),
            topic,
            event,
            payload,
            metadata,
        };
        let acknowledges = self
            .channels
            .get(&channel)
            .is_some_and(|record| record.configuration.acknowledges_broadcasts);
        if !acknowledges {
            return vec![send, Effect::Resume(waiter, Outcome::Success)];
        }
        vec![send, self.await_reply(channel, ref_, waiter)]
    }

    /// Keeps `waiter` until the server replies to the push `ref_` of
    /// `channel`, and returns the timer that fails it after the request
    /// timeout.
    fn await_reply(&mut self, channel: ChannelId, ref_: String, waiter: WaiterId) -> Effect {
        if let Some(record) = self.channels.get_mut(&channel) {
            record.pending_pushes.insert(ref_.clone(), waiter);
        }
        Effect::Schedule(TimerId::PushTimeout { channel, ref_ }, self.options.timeout)
    }

    /// Fails the push `ref_` of `channel` that had no reply in time.
    pub(super) fn push_timed_out(&mut self, channel: ChannelId, ref_: &str) -> Vec<Effect> {
        let Some(waiter) = self
            .channels
            .get_mut(&channel)
            .and_then(|record| record.pending_pushes.remove(ref_))
        else {
            return Vec::new();
        };
        tracing::debug!("Push {ref_} on '{}' timed out", self.topic_of(channel));
        vec![Effect::Resume(
            waiter,
            Outcome::Failure(RealtimeError::push_timeout()),
        )]
    }

    /// Settles the push `ref_` of `channel` with the server's reply:
    /// `error` fails it with the server's reason, and any other status
    /// resolves it.
    pub(super) fn receive_push_reply(
        &mut self,
        message: &Message,
        ref_: &str,
        channel: ChannelId,
    ) -> Vec<Effect> {
        let Some(status) = inbound::reply_status(message) else {
            tracing::debug!(
                "Dropping a reply without a status on '{}'",
                self.topic_of(channel)
            );
            return Vec::new();
        };
        let Some(waiter) = self
            .channels
            .get_mut(&channel)
            .and_then(|record| record.pending_pushes.remove(ref_))
        else {
            return Vec::new();
        };
        let outcome = if status == "error" {
            let reason = inbound::push_reply_reason(message, "the server rejected the push");
            Outcome::Failure(RealtimeError::ack_error(&reason))
        } else {
            Outcome::Success
        };
        vec![
            Effect::Resume(waiter, outcome),
            Effect::Cancel(TimerId::PushTimeout {
                channel,
                ref_: ref_.to_owned(),
            }),
        ]
    }

    /// Fails with `error` every push of `channel` that waits for a reply,
    /// in the order they were sent, and stops their timeouts.
    pub(super) fn fail_pending_pushes(
        &mut self,
        channel: ChannelId,
        error: &RealtimeError,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        let mut pushes: Vec<_> = std::mem::take(&mut record.pending_pushes)
            .into_iter()
            .collect();
        // Refs are counters, so "10" comes after "9".
        pushes.sort_by_key(|(ref_, _)| ref_.parse::<u64>().unwrap_or(0));
        pushes
            .into_iter()
            .flat_map(|(ref_, waiter)| {
                [
                    Effect::Resume(waiter, Outcome::Failure(error.clone())),
                    Effect::Cancel(TimerId::PushTimeout { channel, ref_ }),
                ]
            })
            .collect()
    }

    /// The channel of the wire topic `topic` with a push `ref_` that waits
    /// for its reply.
    pub(super) fn channel_awaiting_reply(&self, topic: &str, ref_: &str) -> Option<ChannelId> {
        self.channels
            .iter()
            .find(|(_, record)| {
                record.wire_topic == topic && record.pending_pushes.contains_key(ref_)
            })
            .map(|(channel, _)| *channel)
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
