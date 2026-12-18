//! The messages the server sends, as supabase-swift's
//! `RealtimeCore+Inbound.swift`.

use super::{Effect, Machine};
use crate::protocol::Message;

impl Machine {
    /// Routes a message from the server. Only heartbeat replies, on the
    /// `phoenix` topic, mean something until channels exist.
    pub(super) fn receive(&mut self, message: Message) -> Vec<Effect> {
        if message.topic == "phoenix" {
            return self.receive_heartbeat_reply(&message);
        }
        Vec::new()
    }
}
