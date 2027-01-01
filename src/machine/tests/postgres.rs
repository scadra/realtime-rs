//! The Postgres changes of a channel: the bindings its join sends, those the
//! server echoes in its reply, and the changes it sends for them.

use super::*;
use crate::{
    PostgresChange, PostgresChangeEvent, PostgresChangesOptions, RealtimeChannelEvent,
    machine::Delivery, postgres_change::ServerPostgresBinding,
};

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The inserts on `public.todos`.
fn todo_inserts() -> PostgresChangesOptions {
    PostgresChangesOptions::new()
        .event(PostgresChangeEvent::Insert)
        .table("todos")
}

/// Every event on the row of `public.users` whose id is 1.
fn user_one() -> PostgresChangesOptions {
    PostgresChangesOptions::new()
        .table("users")
        .filter("id=eq.1")
}

/// The `subscribe` of `waiter` on the channel under test, with `bindings`.
fn subscribe_with(waiter: WaiterId, bindings: Vec<PostgresChangesOptions>) -> Event {
    Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration: RealtimeChannelConfiguration::default(),
        bindings,
        presence: false,
        waiter,
    }
}

/// The `phx_join` with `ref_` of the channel under test, with the
/// `postgres_changes` list `entries`.
fn join_with_bindings(ref_: &str, entries: Value) -> Effect {
    let Effect::Send(mut message) = join(ref_) else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["postgres_changes"] = entries;
    Effect::Send(message)
}

/// The server's echo of the inserts on `todos` with id 7.
fn echoed_todo_inserts() -> Value {
    json!({"id": 7, "event": "INSERT", "schema": "public", "table": "todos"})
}

/// The binding of [`echoed_todo_inserts`].
fn todo_inserts_binding() -> ServerPostgresBinding {
    ServerPostgresBinding {
        id: 7,
        event: Some("INSERT".to_owned()),
        schema: "public".to_owned(),
        table: Some("todos".to_owned()),
        filter: None,
    }
}

/// The `postgres_changes` frame of an insert into `todos` that names `ids`.
fn insert(ids: Value) -> Event {
    server_message(
        None,
        None,
        "postgres_changes",
        json!({
            "ids": ids,
            "data": {"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos", "record": {"id": 1}},
        }),
    )
}

/// The insert of [`insert`] as a change.
fn inserted() -> PostgresChange {
    let data = json!({"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos", "record": {"id": 1}});
    PostgresChange::from_data(data.as_object().expect("the data is an object"))
        .expect("the change decodes")
}

/// A machine whose channel joined with the inserts on `todos` and whose
/// reply echoed `echoed`.
fn subscribed_with(echoed: Value) -> Harness {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), vec![todo_inserts()]));
    assert_eq!(
        harness.handle(reply("1", "ok", json!({"postgres_changes": echoed}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
    harness
}

#[test]
fn sends_the_bindings_in_the_join_in_the_order_they_were_opened() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_with(
            WaiterId(2),
            vec![todo_inserts(), user_one()]
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_bindings(
                "1",
                json!([
                    {"event": "INSERT", "schema": "public", "table": "todos"},
                    {"event": "*", "schema": "public", "table": "users", "filter": "id=eq.1"},
                ])
            ),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_the_bindings_of_the_last_subscribe_in_a_rejoin() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), vec![todo_inserts()]));
    assert_eq!(
        harness.handle(subscribe_with(
            WaiterId(3),
            vec![todo_inserts(), user_one()]
        )),
        []
    );
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_bindings(
                "2",
                json!([
                    {"event": "INSERT", "schema": "public", "table": "todos"},
                    {"event": "*", "schema": "public", "table": "users", "filter": "id=eq.1"},
                ])
            ),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn delivers_a_change_with_the_echoed_bindings_its_ids_name() {
    let mut harness = subscribed_with(json!([
        echoed_todo_inserts(),
        {"id": 8, "event": "*", "schema": "public", "table": "users"},
    ]));
    assert_eq!(
        harness.handle(insert(json!([7]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![todo_inserts_binding()],
            }
        )]
    );
}

#[test]
fn reads_only_the_integer_ids_of_a_change() {
    let mut harness = subscribed_with(json!([
        echoed_todo_inserts(),
        {"id": 8, "event": "*", "schema": "public", "table": "users"},
    ]));
    assert_eq!(
        harness.handle(insert(json!(["8", 7]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![todo_inserts_binding()],
            }
        )]
    );
}

/// The delivery of [`inserted`] with no binding the server matched, which
/// reaches no stream, as in supabase-swift.
fn unmatched_insert() -> Effect {
    Effect::Deliver(
        CHANNEL,
        Delivery::PostgresChange {
            change: inserted(),
            matched: Vec::new(),
        },
    )
}

#[test]
fn delivers_a_change_whose_ids_name_no_echoed_binding_with_no_match() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(harness.handle(insert(json!([8]))), [unmatched_insert()]);
}

#[test]
fn delivers_a_change_without_ids_with_no_match() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(harness.handle(insert(Value::Null)), [unmatched_insert()]);
}

#[test]
fn replaces_the_echoed_bindings_with_those_of_the_next_join() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    harness.handle(unsubscribe(WaiterId(3)));
    harness.handle(server_message(Some("1"), Some("2"), "phx_close", json!({})));
    harness.handle(subscribe_with(WaiterId(4), vec![user_one()]));
    harness.handle(reply(
        "3",
        "ok",
        json!({"postgres_changes": [
            {"id": 8, "event": "*", "schema": "public", "table": "users", "filter": "id=eq.1"},
        ]}),
    ));
    assert_eq!(harness.handle(insert(json!([7]))), [unmatched_insert()]);
}

#[test]
fn drops_a_change_that_does_not_decode() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    let frames = [
        json!({"ids": [7]}),
        json!({"ids": [7], "data": "not an object"}),
        json!({"ids": [7], "data": {
            "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos",
        }}),
    ]
    .map(|payload| harness.handle(server_message(None, None, "postgres_changes", payload)));
    assert_eq!(frames, [vec![], vec![], vec![]]);
}

#[test]
fn skips_an_echoed_binding_that_does_not_decode() {
    let mut harness = subscribed_with(json!([
        echoed_todo_inserts(),
        {"id": 8, "event": "INSERT", "schema": 5},
    ]));
    assert_eq!(
        harness.handle(insert(json!([7, 8]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![todo_inserts_binding()],
            }
        )]
    );
}

#[test]
fn keeps_the_echoed_bindings_of_a_late_join_reply() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), vec![todo_inserts()]));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(reply(
            "1",
            "ok",
            json!({"postgres_changes": [echoed_todo_inserts()]})
        )),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            Effect::Cancel(REJOIN),
        ]
    );
    assert_eq!(
        harness.handle(insert(json!([7]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![todo_inserts_binding()],
            }
        )]
    );
}

#[test]
fn drops_a_change_without_a_readable_commit_timestamp() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    let frames = [
        json!({"ids": [7], "data": {"type": "INSERT", "schema": "public", "table": "todos"}}),
        json!({"ids": [7], "data": {
            "type": "INSERT", "commit_timestamp": "yesterday", "schema": "public", "table": "todos",
        }}),
    ]
    .map(|payload| harness.handle(server_message(None, None, "postgres_changes", payload)));
    assert_eq!(frames, [vec![], vec![]]);
}

/// A machine whose channel sent the join `"1"` with the inserts on `todos`.
fn joining_with_todo_inserts() -> Harness {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), vec![todo_inserts()]));
    harness
}

#[test]
fn fails_the_join_whose_echo_is_not_a_list() {
    let replies = [json!("not a list"), Value::Null, json!({"id": 7})].map(|echoed| {
        let mut harness = joining_with_todo_inserts();
        harness.handle(reply("1", "ok", json!({"postgres_changes": echoed})))
    });
    let error = RealtimeError::unreadable_join_reply();
    let failed = vec![
        Effect::Resume(WaiterId(2), Outcome::Failure(error.clone())),
        channel_status(RealtimeChannelStatus::Failed(error)),
        cancel_join_timeout("1"),
    ];
    assert_eq!(replies, [failed.clone(), failed.clone(), failed]);
}

#[test]
fn fails_a_late_join_reply_whose_echo_is_not_a_list() {
    let mut harness = joining_with_todo_inserts();
    harness.handle(Event::TimerFired(join_timeout("1")));
    let error = RealtimeError::unreadable_join_reply();
    assert_eq!(
        harness.handle(reply("1", "ok", json!({"postgres_changes": "not a list"}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(error.clone())),
            channel_status(RealtimeChannelStatus::Failed(error)),
            Effect::Cancel(REJOIN),
        ]
    );
}

#[test]
fn keeps_the_previous_echo_for_a_reply_without_a_list() {
    let replies = [json!({}), json!("not an object")].map(|response| {
        let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
        harness.handle(unsubscribe(WaiterId(3)));
        harness.handle(server_message(Some("1"), Some("2"), "phx_close", json!({})));
        harness.handle(subscribe_with(WaiterId(4), vec![todo_inserts()]));
        harness.handle(reply("3", "ok", response));
        harness.handle(insert(json!([7])))
    });
    let delivered = vec![Effect::Deliver(
        CHANNEL,
        Delivery::PostgresChange {
            change: inserted(),
            matched: vec![todo_inserts_binding()],
        },
    )];
    assert_eq!(replies, [delivered.clone(), delivered]);
}

#[test]
fn accepts_an_echoed_event_it_does_not_know() {
    let mut harness = subscribed_with(json!([
        {"id": 7, "event": "TRUNCATE", "schema": "public", "table": "todos"},
    ]));
    assert_eq!(
        harness.handle(insert(json!([7]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![ServerPostgresBinding {
                    event: Some("TRUNCATE".to_owned()),
                    ..todo_inserts_binding()
                }],
            }
        )]
    );
}

/// The Postgres changes streams of the channel under test now have the
/// options `bindings`.
fn bindings_changed(bindings: Vec<PostgresChangesOptions>) -> Event {
    Event::BindingsChanged {
        channel: CHANNEL,
        bindings,
    }
}

/// A machine whose channel joined with ref `"1"` and `bindings`, with no
/// echo.
fn subscribed_on(bindings: Vec<PostgresChangesOptions>) -> Harness {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), bindings));
    harness.handle(reply("1", "ok", json!({})));
    harness
}

#[test]
fn rejoins_a_subscribed_channel_with_a_new_binding() {
    let mut harness = subscribed_on(Vec::new());
    assert_eq!(
        harness.handle(bindings_changed(vec![todo_inserts()])),
        [
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_bindings(
                "3",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}])
            ),
            schedule_join_timeout("3"),
        ]
    );
    assert_eq!(
        harness.handle(reply("3", "ok", json!({}))),
        [
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("3"),
        ]
    );
}

#[test]
fn rejoins_once_the_join_is_confirmed_for_a_binding_added_during_it() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), Vec::new()));
    assert_eq!(harness.handle(bindings_changed(vec![todo_inserts()])), []);
    assert_eq!(
        harness.handle(reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_bindings(
                "3",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}])
            ),
            schedule_join_timeout("3"),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn does_not_rejoin_for_the_bindings_it_joined_with() {
    let mut harness = subscribed_on(vec![todo_inserts()]);
    assert_eq!(harness.handle(bindings_changed(vec![todo_inserts()])), []);
}

#[test]
fn does_not_rejoin_for_a_removed_binding() {
    let mut harness = subscribed_on(vec![todo_inserts(), user_one()]);
    assert_eq!(harness.handle(bindings_changed(vec![todo_inserts()])), []);
}

#[test]
fn rejoins_for_a_narrower_event_on_a_table_it_joined_for_every_event() {
    let mut harness = subscribed_on(vec![every_todo()]);
    let effects = harness.handle(bindings_changed(vec![
        every_todo(),
        every_todo().event(PostgresChangeEvent::Insert),
    ]));
    assert_eq!(effects.first(), Some(&leave("1", "2")), "{effects:?}");
}

/// Every event on `public.todos`.
fn every_todo() -> PostgresChangesOptions {
    PostgresChangesOptions::new().table("todos")
}

#[test]
fn does_not_rejoin_a_channel_that_is_not_subscribed() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), Vec::new()));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(harness.handle(bindings_changed(vec![todo_inserts()])), []);
}

#[test]
fn does_nothing_for_a_channel_that_never_subscribed() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(harness.handle(bindings_changed(vec![todo_inserts()])), []);
}

#[test]
fn joins_with_the_changed_bindings_on_its_next_join() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with(WaiterId(2), Vec::new()));
    harness.handle(Event::TimerFired(join_timeout("1")));
    harness.handle(bindings_changed(vec![todo_inserts()]));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_bindings(
                "2",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}])
            ),
            schedule_join_timeout("2"),
        ]
    );
}

/// The server's `system` report with `status` on the Postgres changes of
/// the join `join_ref`.
fn system(join_ref: Option<&str>, status: &str, extension: &str) -> Event {
    server_message(
        join_ref,
        None,
        "system",
        json!({"status": status, "extension": extension, "message": "Subscribed to PostgreSQL", "channel": TOPIC}),
    )
}

/// The ready event for the channel under test.
fn ready() -> Effect {
    Effect::Deliver(
        CHANNEL,
        Delivery::Event(RealtimeChannelEvent::PostgresChangesReady),
    )
}

#[test]
fn reports_the_postgres_changes_of_a_subscribed_channel_ready() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(
        harness.handle(system(Some("1"), "ok", "postgres_changes")),
        [ready()]
    );
}

#[test]
fn reports_ready_a_system_message_without_a_join_ref() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(
        harness.handle(system(None, "ok", "postgres_changes")),
        [ready()]
    );
}

#[test]
fn ignores_a_system_message_of_an_earlier_join() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(
        harness.handle(system(Some("9"), "ok", "postgres_changes")),
        []
    );
}

#[test]
fn ignores_a_system_ok_of_another_extension_on_a_subscribed_channel() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(harness.handle(system(Some("1"), "ok", "broadcast")), []);
}

#[test]
fn ignores_a_system_ok_for_the_join_a_leave_ends() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    harness.handle(unsubscribe(WaiterId(3)));
    assert_eq!(
        harness.handle(system(Some("1"), "ok", "postgres_changes")),
        []
    );
}

#[test]
fn confirms_a_join_on_a_system_ok_before_its_reply() {
    let mut harness = joining_with_todo_inserts();
    assert_eq!(
        harness.handle(system(Some("1"), "ok", "postgres_changes")),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
            ready(),
        ]
    );
}

#[test]
fn confirms_a_join_on_a_system_ok_of_another_extension_without_a_ready_event() {
    let mut harness = joining_with_todo_inserts();
    assert_eq!(
        harness.handle(system(Some("1"), "ok", "system")),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn ignores_the_join_reply_that_follows_a_system_confirmation() {
    let mut harness = joining_with_todo_inserts();
    harness.handle(system(Some("1"), "ok", "postgres_changes"));
    assert_eq!(harness.handle(reply("1", "ok", json!({}))), []);
}

#[test]
fn leaves_a_join_in_flight_on_a_system_message_of_an_earlier_join() {
    let mut harness = joining_with_todo_inserts();
    assert_eq!(
        harness.handle(system(Some("9"), "ok", "postgres_changes")),
        []
    );
    assert_eq!(
        harness.handle(reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn rejoins_for_a_binding_added_during_a_join_confirmed_by_a_system_ok() {
    let mut harness = joining_with_todo_inserts();
    harness.handle(bindings_changed(vec![todo_inserts(), user_one()]));
    assert_eq!(
        harness.handle(system(Some("1"), "ok", "postgres_changes")),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_bindings(
                "3",
                json!([
                    {"event": "INSERT", "schema": "public", "table": "todos"},
                    {"event": "*", "schema": "public", "table": "users", "filter": "id=eq.1"},
                ])
            ),
            schedule_join_timeout("3"),
            cancel_join_timeout("1"),
            ready(),
        ]
    );
}

/// A machine whose join `"1"` with the inserts on `todos` a `system` ok
/// confirmed before its reply.
fn confirmed_by_system() -> Harness {
    let mut harness = joining_with_todo_inserts();
    harness.handle(system(Some("1"), "ok", "postgres_changes"));
    harness
}

#[test]
fn keeps_the_echoed_bindings_of_a_reply_after_a_system_confirmation() {
    let mut harness = confirmed_by_system();
    assert_eq!(
        harness.handle(reply(
            "1",
            "ok",
            json!({"postgres_changes": [echoed_todo_inserts()]})
        )),
        []
    );
    assert_eq!(
        harness.handle(insert(json!([7]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![todo_inserts_binding()],
            }
        )]
    );
}

#[test]
fn ignores_an_error_reply_after_a_system_confirmation() {
    let mut harness = confirmed_by_system();
    assert_eq!(
        harness.handle(reply(
            "1",
            "error",
            json!({"postgres_changes": [echoed_todo_inserts()]})
        )),
        []
    );
    assert_eq!(harness.handle(insert(json!([7]))), [unmatched_insert()]);
}

#[test]
fn ignores_the_reply_to_another_join_after_a_system_confirmation() {
    let mut harness = confirmed_by_system();
    let Event::MessageReceived(mut message) = reply(
        "4",
        "ok",
        json!({"postgres_changes": [echoed_todo_inserts()]}),
    ) else {
        unreachable!("a reply is a message");
    };
    message.join_ref = Some("1".to_owned());
    assert_eq!(harness.handle(Event::MessageReceived(message)), []);
    assert_eq!(harness.handle(insert(json!([7]))), [unmatched_insert()]);
}

#[test]
fn keeps_no_echo_of_a_reply_that_is_not_a_list_after_a_system_confirmation() {
    let mut harness = confirmed_by_system();
    assert_eq!(
        harness.handle(reply("1", "ok", json!({"postgres_changes": {}}))),
        []
    );
    assert_eq!(harness.handle(insert(json!([7]))), [unmatched_insert()]);
}

/// A machine whose join `"1"` with the inserts on `todos` timed out and
/// that waits to rejoin.
fn waiting_to_retry() -> Harness {
    let mut harness = joining_with_todo_inserts();
    harness.handle(Event::TimerFired(join_timeout("1")));
    harness
}

#[test]
fn confirms_the_join_that_timed_out_on_a_system_ok_during_the_rejoin_wait() {
    let mut harness = waiting_to_retry();
    assert_eq!(
        harness.handle(system(Some("1"), "ok", "postgres_changes")),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            Effect::Cancel(REJOIN),
            ready(),
        ]
    );
}

#[test]
fn keeps_the_echoed_bindings_of_a_late_reply_after_a_system_ok_in_the_rejoin_wait() {
    let mut harness = waiting_to_retry();
    harness.handle(system(Some("1"), "ok", "postgres_changes"));
    assert_eq!(
        harness.handle(reply(
            "1",
            "ok",
            json!({"postgres_changes": [echoed_todo_inserts()]})
        )),
        []
    );
    assert_eq!(
        harness.handle(insert(json!([7]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![todo_inserts_binding()],
            }
        )]
    );
}

#[test]
fn keeps_waiting_to_rejoin_on_a_system_message_of_a_join_it_does_not_know() {
    let mut harness = waiting_to_retry();
    assert_eq!(
        harness.handle(system(Some("9"), "ok", "postgres_changes")),
        []
    );
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_bindings(
                "2",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}])
            ),
            schedule_join_timeout("2"),
        ]
    );
}

/// The server's `system` error on the Postgres changes of the join
/// `join_ref`, with `payload` merged in.
fn postgres_error(join_ref: Option<&str>, payload: Value) -> Event {
    let mut message = json!({"status": "error", "extension": "postgres_changes", "channel": TOPIC});
    if let (Some(message), Value::Object(payload)) = (message.as_object_mut(), payload) {
        message.extend(payload);
    }
    server_message(join_ref, None, "system", message)
}

/// The failed event for the channel under test, for `reason`.
fn failed(reason: &str) -> Effect {
    Effect::Deliver(
        CHANNEL,
        Delivery::Event(RealtimeChannelEvent::PostgresChangesFailed(
            reason.to_owned(),
        )),
    )
}

#[test]
fn reports_the_reason_of_a_postgres_changes_error_on_a_subscribed_channel() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(
        harness.handle(postgres_error(Some("1"), json!({"message": "boom"}))),
        [failed("boom")]
    );
    assert_eq!(
        harness.handle(insert(json!([7]))),
        [Effect::Deliver(
            CHANNEL,
            Delivery::PostgresChange {
                change: inserted(),
                matched: vec![todo_inserts_binding()],
            }
        )]
    );
}

#[test]
fn reports_a_postgres_changes_error_without_a_message_as_its_payload() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(
        harness.handle(postgres_error(Some("1"), json!({}))),
        [failed(
            r#"{"channel":"room:lobby","extension":"postgres_changes","status":"error"}"#
        )]
    );
}

#[test]
fn reports_a_postgres_changes_error_before_the_reply_and_keeps_joining() {
    let mut harness = joining_with_todo_inserts();
    assert_eq!(
        harness.handle(postgres_error(Some("1"), json!({"message": "boom"}))),
        [failed("boom")]
    );
    assert_eq!(
        harness.handle(reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn reports_a_postgres_changes_error_during_the_rejoin_wait_and_keeps_waiting() {
    let mut harness = waiting_to_retry();
    assert_eq!(
        harness.handle(postgres_error(Some("1"), json!({"message": "boom"}))),
        [failed("boom")]
    );
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_bindings(
                "2",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}])
            ),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn ignores_a_postgres_changes_error_of_a_join_it_does_not_know() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(
        harness.handle(postgres_error(Some("9"), json!({"message": "boom"}))),
        []
    );
}

#[test]
fn ignores_a_system_error_of_another_extension_on_a_subscribed_channel() {
    let mut harness = subscribed_with(json!([echoed_todo_inserts()]));
    assert_eq!(
        harness.handle(server_message(
            Some("1"),
            None,
            "system",
            json!({"status": "error", "extension": "broadcast", "message": "boom"})
        )),
        []
    );
}

/// The `subscribe` of `waiter` on the channel under test with
/// `configuration` and `bindings`.
fn subscribe_configured(
    waiter: WaiterId,
    configuration: RealtimeChannelConfiguration,
    bindings: Vec<PostgresChangesOptions>,
) -> Event {
    Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration,
        bindings,
        presence: false,
        waiter,
    }
}

/// The `phx_join` with `ref_` of the channel under test, with the
/// `postgres_changes` list `entries` and the `postgres_changes_options`
/// `options`.
fn join_waiting(ref_: &str, entries: Value, options: Value) -> Effect {
    let Effect::Send(mut message) = join_with_bindings(ref_, entries) else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["postgres_changes_options"] = options;
    Effect::Send(message)
}

/// The configuration of a channel that waits for its Postgres changes.
fn waiting() -> RealtimeChannelConfiguration {
    RealtimeChannelConfiguration::new().waits_for_postgres_changes(true)
}

#[test]
fn sends_the_wait_and_grows_the_join_timeout_by_it_with_a_binding() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(
            WaiterId(2),
            waiting(),
            vec![todo_inserts()]
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_waiting(
                "1",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}]),
                json!({"wait": true, "timeout": 15000})
            ),
            Effect::Schedule(join_timeout("1"), JOIN_TIMEOUT + Duration::from_secs(15)),
        ]
    );
}

#[test]
fn sends_the_wait_without_growing_the_join_timeout_without_a_binding() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(WaiterId(2), waiting(), Vec::new())),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_waiting("1", json!([]), json!({"wait": true, "timeout": 15000})),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn grows_the_timeout_of_a_rejoin_by_the_wait() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_configured(
        WaiterId(2),
        waiting(),
        vec![todo_inserts()],
    ));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_waiting(
                "2",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}]),
                json!({"wait": true, "timeout": 15000})
            ),
            Effect::Schedule(join_timeout("2"), JOIN_TIMEOUT + Duration::from_secs(15)),
        ]
    );
}

#[test]
fn grows_the_timeout_of_the_rejoin_for_a_new_binding_by_the_wait() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_configured(WaiterId(2), waiting(), Vec::new()));
    harness.handle(reply("1", "ok", json!({})));
    assert_eq!(
        harness.handle(bindings_changed(vec![todo_inserts()])),
        [
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_waiting(
                "3",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}]),
                json!({"wait": true, "timeout": 15000})
            ),
            Effect::Schedule(join_timeout("3"), JOIN_TIMEOUT + Duration::from_secs(15)),
        ]
    );
}

#[test]
fn sends_the_wait_it_is_given_and_grows_the_join_timeout_by_it() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(
            WaiterId(2),
            waiting().postgres_changes_timeout(Duration::from_secs(20)),
            vec![todo_inserts()]
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_waiting(
                "1",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}]),
                json!({"wait": true, "timeout": 20000})
            ),
            Effect::Schedule(join_timeout("1"), JOIN_TIMEOUT + Duration::from_secs(20)),
        ]
    );
}

#[test]
fn schedules_the_join_timeout_at_the_longest_duration_for_the_longest_wait() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(
            WaiterId(2),
            waiting().postgres_changes_timeout(Duration::MAX),
            vec![todo_inserts()]
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_waiting(
                "1",
                json!([{"event": "INSERT", "schema": "public", "table": "todos"}]),
                json!({"wait": true, "timeout": u64::MAX})
            ),
            Effect::Schedule(join_timeout("1"), Duration::MAX),
        ]
    );
}
