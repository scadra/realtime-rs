//! The presence of a channel, as supabase-swift's `Presence.swift` and
//! `PresenceTracker.swift`: who is on the channel, and who joined and left.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

/// One tracked client under a presence key, as supabase-swift's
/// `PresenceEntry`.
///
/// A presence key groups every client that tracks under it, so one key
/// holds one entry per device or tab. Set the key with
/// [`RealtimeChannelConfiguration::presence_key`](crate::RealtimeChannelConfiguration::presence_key);
/// without one, the server gives each client its own key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PresenceEntry {
    pub(crate) ref_: String,
    /// The ref of the entry this one replaced. `None` for a first track.
    pub(crate) previous_ref: Option<String>,
    pub(crate) payload: Map<String, Value>,
}

impl PresenceEntry {
    /// The reference the server gave this entry, its `phx_ref`.
    pub fn ref_(&self) -> &str {
        &self.ref_
    }

    /// The reference of the entry this one replaced when the client tracked
    /// again, its `phx_ref_prev`. `None` for a first track.
    pub fn previous_ref(&self) -> Option<&str> {
        self.previous_ref.as_deref()
    }

    /// The payload the client tracked, without the server's `phx_ref` and
    /// `phx_ref_prev`.
    pub fn payload(&self) -> &Map<String, Value> {
        &self.payload
    }
}

/// The clients present on a channel, by presence key, as supabase-swift's
/// `PresenceState`, from
/// [`RealtimeChannel::presence_state`](crate::RealtimeChannel::presence_state).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PresenceState {
    pub(crate) entries: BTreeMap<String, Vec<PresenceEntry>>,
}

impl PresenceState {
    /// The entries of each presence key, in key order. A key with several
    /// entries is a client on several devices or tabs.
    pub fn entries(&self) -> &BTreeMap<String, Vec<PresenceEntry>> {
        &self.entries
    }
}

/// The entries that joined and left a channel's presence in one sync, as
/// supabase-swift's `PresenceChange`. An update to a tracked payload shows
/// up as a join of the new entry, with its previous ref, and a leave of the
/// old one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PresenceChange {
    /// The entries that joined, by presence key.
    joins: BTreeMap<String, Vec<PresenceEntry>>,
    /// The entries that left, by presence key.
    leaves: BTreeMap<String, Vec<PresenceEntry>>,
}

impl PresenceChange {
    /// Whether no entry joined or left.
    pub(crate) fn is_empty(&self) -> bool {
        self.joins.is_empty() && self.leaves.is_empty()
    }
}

/// The presence sync of one channel, as supabase-swift's
/// `PresenceTracker`: a `presence_state` replaces the state, and a
/// `presence_diff` merges into it by key and `phx_ref`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PresenceTracker {
    state: PresenceState,
}

impl PresenceTracker {
    /// The clients present, as of the last sync.
    pub(crate) fn state(&self) -> &PresenceState {
        &self.state
    }

    /// Replaces the state with the `presence_state` payload `raw`, and
    /// returns the entries it adds and removes.
    pub(crate) fn apply_state(&mut self, raw: &Map<String, Value>) -> PresenceChange {
        let before = std::mem::replace(&mut self.state.entries, decode(raw));
        let keys = before
            .keys()
            .chain(self.state.entries.keys())
            .cloned()
            .collect();
        change(&before, &self.state.entries, &keys)
    }

    /// Merges the `presence_diff` payload `raw` into the state, and returns
    /// the entries it adds and removes.
    pub(crate) fn apply_diff(&mut self, raw: &Map<String, Value>) -> PresenceChange {
        let diff = Diff::decode(raw);
        let keys = diff.keys();
        // Only the keys the diff names can change, so only they are kept.
        let before = keys
            .iter()
            .filter_map(|key| Some((key.clone(), self.state.entries.get(key)?.clone())))
            .collect();
        self.merge(diff);
        change(&before, &self.state.entries, &keys)
    }

    /// Merges `diff` into the state, as supabase-swift's
    /// `PresenceTracker.merge`. A join replaces the entry of the same ref,
    /// and a leave removes it, keeping the other entries of its key and
    /// dropping a key left with none.
    fn merge(&mut self, diff: Diff) {
        let entries = &mut self.state.entries;
        for (key, joined) in diff.joins {
            let kept = entries.entry(key).or_default();
            kept.retain(|entry| !joined.iter().any(|other| other.ref_ == entry.ref_));
            kept.extend(joined);
        }
        for (key, left) in diff.leaves {
            if let Some(kept) = entries.get_mut(&key) {
                kept.retain(|entry| !left.iter().any(|other| other.ref_ == entry.ref_));
                if kept.is_empty() {
                    entries.remove(&key);
                }
            }
        }
    }
}

/// The entries a `presence_diff` adds and removes, by presence key.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Diff {
    /// The entries that join.
    joins: BTreeMap<String, Vec<PresenceEntry>>,
    /// The entries that leave.
    leaves: BTreeMap<String, Vec<PresenceEntry>>,
}

impl Diff {
    /// The diff of the payload `{"joins": ..., "leaves": ...}` `raw`. A side
    /// that is missing or not an object is empty.
    fn decode(raw: &Map<String, Value>) -> Self {
        /// The entries of `raw` under `side`.
        fn side(raw: &Map<String, Value>, side: &str) -> BTreeMap<String, Vec<PresenceEntry>> {
            raw.get(side)
                .and_then(Value::as_object)
                .map(decode)
                .unwrap_or_default()
        }
        Diff {
            joins: side(raw, "joins"),
            leaves: side(raw, "leaves"),
        }
    }

    /// The keys the diff names.
    fn keys(&self) -> BTreeSet<String> {
        self.joins
            .keys()
            .chain(self.leaves.keys())
            .cloned()
            .collect()
    }
}

/// The entries of `{key: {metas: [{phx_ref, phx_ref_prev?, ...payload}]}}`,
/// as supabase-swift's `PresenceTracker.decode`. A meta that is not an
/// object or has no string `phx_ref` is skipped, and so is a key left with
/// no entry.
fn decode(raw: &Map<String, Value>) -> BTreeMap<String, Vec<PresenceEntry>> {
    let mut entries = BTreeMap::new();
    for (key, value) in raw {
        let metas = value
            .get("metas")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let decoded: Vec<_> = metas
            .iter()
            .filter_map(|meta| {
                let mut payload = meta.as_object()?.clone();
                let Some(Value::String(ref_)) = payload.remove("phx_ref") else {
                    return None;
                };
                let previous_ref = match payload.remove("phx_ref_prev") {
                    Some(Value::String(previous_ref)) => Some(previous_ref),
                    _ => None,
                };
                Some(PresenceEntry {
                    ref_,
                    previous_ref,
                    payload,
                })
            })
            .collect();
        if !decoded.is_empty() {
            entries.insert(key.clone(), decoded);
        }
    }
    entries
}

/// The entries of `keys` whose `phx_ref` is only in `new` (joins) or only
/// in `old` (leaves), as supabase-swift's `PresenceTracker.change`: a change
/// never repeats an entry, and never reports one the state did not hold.
fn change(
    old: &BTreeMap<String, Vec<PresenceEntry>>,
    new: &BTreeMap<String, Vec<PresenceEntry>>,
    keys: &BTreeSet<String>,
) -> PresenceChange {
    /// The entries of `entries` whose ref none of `others` has.
    fn missing(entries: &[PresenceEntry], others: &[PresenceEntry]) -> Vec<PresenceEntry> {
        entries
            .iter()
            .filter(|entry| !others.iter().any(|other| other.ref_ == entry.ref_))
            .cloned()
            .collect()
    }
    let mut change = PresenceChange::default();
    for key in keys {
        let before = old.get(key).map(Vec::as_slice).unwrap_or_default();
        let after = new.get(key).map(Vec::as_slice).unwrap_or_default();
        let joined = missing(after, before);
        if !joined.is_empty() {
            change.joins.insert(key.clone(), joined);
        }
        let left = missing(before, after);
        if !left.is_empty() {
            change.leaves.insert(key.clone(), left);
        }
    }
    change
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::{PresenceEntry, PresenceTracker};

    /// The object `value`.
    fn object(value: Value) -> Map<String, Value> {
        let Value::Object(object) = value else {
            unreachable!("the value is an object");
        };
        object
    }

    /// The `metas` of the entries `(ref, previous ref, name)`.
    fn metas(entries: &[(&str, Option<&str>, &str)]) -> Value {
        let metas: Vec<_> = entries
            .iter()
            .map(|(ref_, previous_ref, name)| {
                let mut meta = json!({"phx_ref": ref_, "name": name});
                if let Some(previous_ref) = previous_ref {
                    meta["phx_ref_prev"] = json!(previous_ref);
                }
                meta
            })
            .collect();
        json!({"metas": metas})
    }

    /// The refs of the entries of `key` in `entries`.
    fn refs<'a>(
        entries: &'a std::collections::BTreeMap<String, Vec<PresenceEntry>>,
        key: &str,
    ) -> Vec<&'a str> {
        entries
            .get(key)
            .map(|entries| entries.iter().map(PresenceEntry::ref_).collect())
            .unwrap_or_default()
    }

    #[test]
    fn replaces_the_state_and_reports_its_joins_and_leaves() {
        let mut tracker = PresenceTracker::default();
        tracker.apply_state(&object(json!({
            "u1": metas(&[("r1", None, "ana")]),
            "u2": metas(&[("r2", None, "bo")]),
        })));
        let change = tracker.apply_state(&object(json!({
            "u1": metas(&[("r1", None, "ana"), ("r3", None, "ana-phone")]),
            "u3": metas(&[("r4", None, "cy")]),
        })));
        let entries = tracker.state().entries();
        assert_eq!(
            (
                entries.keys().map(String::as_str).collect::<Vec<_>>(),
                refs(entries, "u1"),
                refs(&change.joins, "u1"),
                refs(&change.joins, "u3"),
                refs(&change.leaves, "u2"),
                change.leaves.contains_key("u1"),
                entries["u1"][0].payload(),
            ),
            (
                vec!["u1", "u3"],
                vec!["r1", "r3"],
                vec!["r3"],
                vec!["r4"],
                vec!["r2"],
                false,
                &object(json!({"name": "ana"})),
            )
        );
    }

    #[test]
    fn takes_the_refs_out_of_the_payload() {
        let mut tracker = PresenceTracker::default();
        tracker.apply_state(&object(json!({"u1": metas(&[("r2", Some("r1"), "ana")])})));
        let entry = &tracker.state().entries()["u1"][0];
        assert_eq!(
            (entry.ref_(), entry.previous_ref(), entry.payload()),
            ("r2", Some("r1"), &object(json!({"name": "ana"}))),
        );
    }

    #[test]
    fn drops_a_previous_ref_that_is_not_a_string() {
        let mut tracker = PresenceTracker::default();
        tracker.apply_state(&object(json!({
            "u1": {"metas": [{"phx_ref": "r1", "phx_ref_prev": 1, "name": "ana"}]},
        })));
        let entry = &tracker.state().entries()["u1"][0];
        assert_eq!(
            (entry.previous_ref(), entry.payload()),
            (None, &object(json!({"name": "ana"}))),
        );
    }

    #[test]
    fn skips_the_malformed_metas() {
        let mut tracker = PresenceTracker::default();
        let change = tracker.apply_state(&object(json!({
            "u1": {"metas": [{"name": "no ref"}, {"phx_ref": 1}, "junk"]},
            "u2": "not an object",
            "u3": {"metas": "not a list"},
        })));
        assert_eq!(
            (tracker.state().entries().len(), change.is_empty()),
            (0, true)
        );
    }

    #[test]
    fn keeps_the_well_formed_metas_of_a_key() {
        let mut tracker = PresenceTracker::default();
        tracker.apply_state(&object(json!({
            "u1": {"metas": ["junk", {"phx_ref": "r1"}]},
        })));
        assert_eq!(refs(tracker.state().entries(), "u1"), ["r1"]);
    }

    #[test]
    fn reports_nothing_for_a_state_that_changes_no_ref() {
        let mut tracker = PresenceTracker::default();
        tracker.apply_state(&object(json!({"u1": metas(&[("r1", None, "ana")])})));
        let change = tracker.apply_state(&object(json!({"u1": metas(&[("r1", None, "ana")])})));
        assert!(change.is_empty(), "{change:?}");
    }

    /// The diff `{"joins": joins, "leaves": leaves}`.
    fn diff(joins: Value, leaves: Value) -> Map<String, Value> {
        object(json!({"joins": joins, "leaves": leaves}))
    }

    /// A tracker whose state holds `u1` with `ana`, ref `r1`.
    fn tracking_ana() -> PresenceTracker {
        let mut tracker = PresenceTracker::default();
        tracker.apply_state(&object(json!({"u1": metas(&[("r1", None, "ana")])})));
        tracker
    }

    #[test]
    fn adds_a_joined_entry_to_the_other_entries_of_its_key() {
        let mut tracker = tracking_ana();
        let change = tracker.apply_diff(&diff(
            json!({"u1": metas(&[("r2", None, "ana-phone")])}),
            json!({}),
        ));
        assert_eq!(
            (
                refs(tracker.state().entries(), "u1"),
                refs(&change.joins, "u1"),
                change.leaves.len(),
            ),
            (vec!["r1", "r2"], vec!["r2"], 0)
        );
    }

    #[test]
    fn keeps_the_other_entries_of_a_key_on_a_leave() {
        let mut tracker = tracking_ana();
        tracker.apply_diff(&diff(
            json!({"u1": metas(&[("r2", None, "ana-phone")])}),
            json!({}),
        ));
        let change = tracker.apply_diff(&diff(
            json!({}),
            json!({"u1": metas(&[("r1", None, "ana")])}),
        ));
        assert_eq!(
            (
                refs(tracker.state().entries(), "u1"),
                refs(&change.leaves, "u1"),
                change.joins.len(),
            ),
            (vec!["r2"], vec!["r1"], 0)
        );
    }

    #[test]
    fn drops_a_key_whose_last_entry_leaves() {
        let mut tracker = tracking_ana();
        tracker.apply_diff(&diff(
            json!({}),
            json!({"u1": metas(&[("r1", None, "ana")])}),
        ));
        let entries = tracker.state().entries();
        assert!(entries.is_empty(), "{entries:?}");
    }

    #[test]
    fn carries_the_previous_ref_of_an_update() {
        let mut tracker = tracking_ana();
        let change = tracker.apply_diff(&diff(
            json!({"u1": metas(&[("r2", Some("r1"), "ana!")])}),
            json!({"u1": metas(&[("r1", None, "ana")])}),
        ));
        let entries = tracker.state().entries();
        assert_eq!(
            (
                refs(entries, "u1"),
                change.joins["u1"][0].previous_ref(),
                refs(&change.leaves, "u1"),
                entries["u1"][0].payload(),
            ),
            (
                vec!["r2"],
                Some("r1"),
                vec!["r1"],
                &object(json!({"name": "ana!"})),
            )
        );
    }

    #[test]
    fn reports_only_the_entries_that_really_changed() {
        let mut tracker = tracking_ana();
        let change = tracker.apply_diff(&diff(
            json!({"u1": metas(&[("r1", None, "ana")])}),
            json!({
                "u1": metas(&[("r9", None, "ghost")]),
                "u2": metas(&[("r8", None, "ghost")]),
            }),
        ));
        assert_eq!(
            (change.is_empty(), refs(tracker.state().entries(), "u1")),
            (true, vec!["r1"]),
            "{change:?}"
        );
    }

    #[test]
    fn replaces_the_payload_of_a_join_of_the_same_ref() {
        let mut tracker = tracking_ana();
        tracker.apply_diff(&diff(
            json!({"u1": metas(&[("r1", None, "ana!")])}),
            json!({}),
        ));
        let entries = &tracker.state().entries()["u1"];
        assert_eq!(
            (entries.len(), entries[0].payload()),
            (1, &object(json!({"name": "ana!"})))
        );
    }

    #[test]
    fn reports_the_tracked_payload_of_a_leave() {
        let mut tracker = tracking_ana();
        let change = tracker.apply_diff(&diff(
            json!({}),
            json!({"u1": {"metas": [{"phx_ref": "r1"}]}}),
        ));
        assert_eq!(
            change.leaves["u1"][0].payload(),
            &object(json!({"name": "ana"}))
        );
    }

    #[test]
    fn reads_joins_and_leaves_that_are_not_objects_as_empty() {
        let mut tracker = tracking_ana();
        let change = tracker.apply_diff(&diff(json!("junk"), json!(["u1"])));
        assert_eq!(
            (change.is_empty(), refs(tracker.state().entries(), "u1")),
            (true, vec!["r1"]),
            "{change:?}"
        );
    }
}
