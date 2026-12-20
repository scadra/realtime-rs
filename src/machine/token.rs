//! The access token, as supabase-swift's `RealtimeCore+Token.swift`: the
//! token the app sets, and the `access_token` messages that send a new one
//! to the joined channels.

use serde_json::{Map, Value};

use super::{AccessToken, Effect, Machine, Phase};
use crate::protocol::Message;

impl Machine {
    /// Stores `token` and sends it to the joined channels. An unchanged
    /// token sends nothing.
    pub(super) fn set_auth(&mut self, token: AccessToken) -> Vec<Effect> {
        if self.token.as_ref() == Some(&token) {
            return Vec::new();
        }
        self.token = Some(token.clone());
        self.push_access_token(&token)
    }

    /// Sends `token` to every subscribed channel, and to every channel whose
    /// `phx_join` went out and that last sent another token. A channel that
    /// waits to join joins with the stored token.
    fn push_access_token(&mut self, token: &AccessToken) -> Vec<Effect> {
        if !self.is_connected() {
            return Vec::new();
        }
        let channels: Vec<_> = self.channels.keys().copied().collect();
        let mut effects = Vec::new();
        for channel in channels {
            let Some(record) = self.channels.get(&channel) else {
                continue;
            };
            let Some(join_ref) = record.current_join_ref().map(str::to_owned) else {
                continue;
            };
            let is_subscribed = matches!(record.phase, Phase::Subscribed { .. });
            // Compared with the last token sent, not the join's: the server
            // may hold a token pushed after the join.
            if !is_subscribed && record.sent_access_token.as_ref() == Some(token) {
                continue;
            }
            let wire_topic = record.wire_topic.clone();
            let ref_ = self.make_ref();
            if let Some(record) = self.channels.get_mut(&channel) {
                record.sent_access_token = Some(token.clone());
            }
            effects.push(Effect::Send(Message {
                join_ref: Some(join_ref),
                ref_: Some(ref_),
                topic: wire_topic,
                event: "access_token".to_owned(),
                payload: Map::from_iter([("access_token".to_owned(), Value::from(token.as_str()))]),
            }));
        }
        effects
    }
}
