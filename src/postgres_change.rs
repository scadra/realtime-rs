//! The changes of Postgres rows, as supabase-swift's `PostgresChange.swift`,
//! the `PostgresChangeEvent` and `PostgresJoinConfig` of
//! `RealtimeJoinConfig.swift`, and `ServerPostgresBinding.swift`.

use std::time::SystemTime;

use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};

use crate::{RealtimeError, Result, timestamp};

/// The statements a [`PostgresChanges`](crate::PostgresChanges) stream asks
/// the server for, as supabase-swift's `PostgresChangeEvent`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum PostgresChangeEvent {
    /// The inserts only.
    Insert,
    /// The updates only.
    Update,
    /// The deletes only.
    Delete,
    /// The inserts, updates and deletes.
    #[default]
    All,
}

impl PostgresChangeEvent {
    /// The event as the server reads it, such as `"INSERT"`.
    fn as_str(self) -> &'static str {
        match self {
            PostgresChangeEvent::Insert => "INSERT",
            PostgresChangeEvent::Update => "UPDATE",
            PostgresChangeEvent::Delete => "DELETE",
            PostgresChangeEvent::All => "*",
        }
    }

    /// Whether `event`, as the server sends it, is one of the events.
    fn is_known(event: &str) -> bool {
        matches!(event, "INSERT" | "UPDATE" | "DELETE" | "*")
    }
}

/// The changes a
/// [`RealtimeChannel::postgres_changes`](crate::RealtimeChannel::postgres_changes)
/// stream receives: those of `event` on the rows of `schema`, of one table
/// or of every table, which `filter` matches.
///
/// # Example
///
/// ```
/// use supabase_realtime::{
///     PostgresChangeEvent, PostgresChangesOptions, RealtimePostgresFilter,
/// };
///
/// let filter = RealtimePostgresFilter::and([
///     RealtimePostgresFilter::eq("list", 1),
///     RealtimePostgresFilter::neq("title", "a, b"),
/// ]);
/// assert_eq!(String::from(filter.clone()), r#"list=eq.1,title=neq."a, b""#);
///
/// let options = PostgresChangesOptions::new()
///     .event(PostgresChangeEvent::Insert)
///     .table("todos")
///     .filter(filter);
/// # let _ = options;
/// ```
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// supabase_realtime::PostgresChangesOptions::new().table("todos");
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "options do nothing until a stream is opened with them"]
pub struct PostgresChangesOptions {
    pub(crate) event: PostgresChangeEvent,
    pub(crate) schema: String,
    /// The table. `None` asks for every table of the schema.
    pub(crate) table: Option<String>,
    /// The filter. `None` asks for every row.
    pub(crate) filter: Option<String>,
}

impl Default for PostgresChangesOptions {
    fn default() -> Self {
        PostgresChangesOptions {
            event: PostgresChangeEvent::All,
            schema: "public".to_owned(),
            table: None,
            filter: None,
        }
    }
}

impl PostgresChangesOptions {
    /// The default options: every event on every table of the `public`
    /// schema.
    pub fn new() -> Self {
        PostgresChangesOptions::default()
    }

    /// Sets the statements to receive. Defaults to
    /// [`PostgresChangeEvent::All`].
    pub fn event(mut self, event: PostgresChangeEvent) -> Self {
        self.event = event;
        self
    }

    /// Sets the schema of the table. Defaults to `"public"`.
    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = schema.into();
        self
    }

    /// Sets the table. By default the stream receives the changes of every
    /// table of the schema.
    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = Some(table.into());
        self
    }

    /// Sets the filter: a [`RealtimePostgresFilter`], which quotes the values
    /// that need it, or a string in the server's grammar
    /// `column=operator.value`, such as `"id=eq.1"` or `"title=like.%foo%"`,
    /// with the PostgREST operators that Realtime supports, `not.` before an
    /// operator to negate it, and a comma between conditions that must all
    /// hold. The server sends only the changes of the rows the filter matches.
    /// By default the stream receives the changes of every row.
    ///
    /// [`RealtimePostgresFilter`]: crate::RealtimePostgresFilter
    pub fn filter(mut self, filter: impl Into<String>) -> Self {
        self.filter = Some(filter.into());
        self
    }

    /// The entry of the `postgres_changes` list of a join, as
    /// supabase-swift's `PostgresJoinConfig` encodes it: `table` and
    /// `filter` are left out when unset.
    pub(crate) fn join_config(&self) -> Value {
        let mut entry = json!({"event": self.event.as_str(), "schema": self.schema});
        if let Some(table) = &self.table {
            entry["table"] = Value::from(table.as_str());
        }
        if let Some(filter) = &self.filter {
            entry["filter"] = Value::from(filter.as_str());
        }
        entry
    }
}

/// A binding the server echoed in a join reply, with the id that its change
/// frames name, as supabase-swift's `ServerPostgresBinding`.
///
/// `event` keeps the raw value, so an event this crate does not know does not
/// fail the join.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ServerPostgresBinding {
    pub(crate) id: i64,
    /// The event. `None` when the server echoed none.
    pub(crate) event: Option<String>,
    pub(crate) schema: String,
    /// The table. `None` for every table of the schema.
    pub(crate) table: Option<String>,
    /// The filter. `None` for every row.
    pub(crate) filter: Option<String>,
}

impl ServerPostgresBinding {
    /// Reads one entry of the `postgres_changes` list of a join reply.
    /// `None` when it does not decode: it has no integer `id` or no string
    /// `schema`, or an `event`, `table` or `filter` that is not a string.
    pub(crate) fn from_reply(entry: &Value) -> Option<ServerPostgresBinding> {
        let entry = entry.as_object()?;
        let optional = |key: &str| match entry.get(key) {
            None | Some(Value::Null) => Some(None),
            Some(Value::String(value)) => Some(Some(value.clone())),
            Some(_) => None,
        };
        Some(ServerPostgresBinding {
            id: entry.get("id")?.as_i64()?,
            event: optional("event")?,
            schema: entry.get("schema")?.as_str()?.to_owned(),
            table: optional("table")?,
            filter: optional("filter")?,
        })
    }

    /// Whether `change`, which the server matched to this binding, belongs to
    /// a stream opened with `options`: the same schema, table and filter, and
    /// an event that fits. When the echoed event is one this crate does not
    /// know, the change's own kind stands in for it.
    pub(crate) fn matches(
        &self,
        options: &PostgresChangesOptions,
        change: &PostgresChange,
    ) -> bool {
        if self.schema != options.schema
            || self.table != options.table
            || self.filter != options.filter
        {
            return false;
        }
        if options.event == PostgresChangeEvent::All {
            return true;
        }
        match self.event.as_deref() {
            Some(event) if !PostgresChangeEvent::is_known(event) => {
                change.kind.as_str() == options.event.as_str()
            }
            event => event == Some(options.event.as_str()),
        }
    }
}

/// The statement that made a [`PostgresChange`], as supabase-swift's
/// `PostgresChange.Kind`. The server owns this set, so a match on it keeps a
/// fallback branch.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PostgresChangeKind {
    /// A row was inserted.
    Insert,
    /// A row was updated.
    Update,
    /// A row was deleted.
    Delete,
    /// A statement this crate does not know, as the server sends it.
    Other(String),
}

impl PostgresChangeKind {
    /// The kind of the statement `kind`, as the server sends it.
    fn from_wire(kind: &str) -> PostgresChangeKind {
        match kind {
            "INSERT" => PostgresChangeKind::Insert,
            "UPDATE" => PostgresChangeKind::Update,
            "DELETE" => PostgresChangeKind::Delete,
            other => PostgresChangeKind::Other(other.to_owned()),
        }
    }

    /// The statement as the server sends it, such as `"INSERT"`.
    pub fn as_str(&self) -> &str {
        match self {
            PostgresChangeKind::Insert => "INSERT",
            PostgresChangeKind::Update => "UPDATE",
            PostgresChangeKind::Delete => "DELETE",
            PostgresChangeKind::Other(kind) => kind,
        }
    }
}

/// A row change the server read from the Postgres write-ahead log, from
/// [`RealtimeChannel::postgres_changes`](crate::RealtimeChannel::postgres_changes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresChange {
    pub(crate) kind: PostgresChangeKind,
    pub(crate) schema: String,
    pub(crate) table: String,
    pub(crate) commit_timestamp: SystemTime,
    pub(crate) columns: Vec<PostgresColumn>,
    /// The row after the change. `None` when the server sent none.
    pub(crate) record: Option<PostgresRow>,
    /// The row before the change. `None` when the server sent none.
    pub(crate) old_record: Option<PostgresRow>,
    pub(crate) errors: Vec<String>,
}

impl PostgresChange {
    /// Reads the `data` object of a `postgres_changes` message, as
    /// supabase-swift's `PostgresChange(payload:)`. `None` when it has no
    /// string `type`, `schema` or `table`, or no `commit_timestamp` that
    /// reads as a time. A column without a string `name`
    /// and `type`, and an error that is not a string, are skipped; a
    /// `columns` or `errors` that is not a list reads as empty, and a
    /// `record` or `old_record` that is not an object as `None`.
    pub(crate) fn from_data(data: &Map<String, Value>) -> Option<PostgresChange> {
        let text = |key: &str| data.get(key).and_then(Value::as_str);
        let list = |key: &str| {
            data.get(key)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        };
        let row = |key: &str| {
            data.get(key)
                .and_then(Value::as_object)
                .map(|values| PostgresRow {
                    values: values.clone(),
                })
        };
        Some(PostgresChange {
            kind: PostgresChangeKind::from_wire(text("type")?),
            schema: text("schema")?.to_owned(),
            table: text("table")?.to_owned(),
            commit_timestamp: timestamp::parse(text("commit_timestamp")?)?,
            columns: list("columns")
                .filter_map(PostgresColumn::from_data)
                .collect(),
            record: row("record"),
            old_record: row("old_record"),
            errors: list("errors")
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect(),
        })
    }

    /// The statement that made the change.
    pub fn kind(&self) -> &PostgresChangeKind {
        &self.kind
    }

    /// The schema of the changed table.
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// The changed table.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// When the transaction that made the change committed.
    ///
    /// On wasm32 a time before the Unix epoch cannot be held, so a change
    /// that the server dates before 1970 is dropped there.
    pub fn commit_timestamp(&self) -> SystemTime {
        self.commit_timestamp
    }

    /// The table's columns, with their Postgres type names.
    pub fn columns(&self) -> &[PostgresColumn] {
        &self.columns
    }

    /// The row after the change, or `None` when the server sent none.
    pub fn record(&self) -> Option<&PostgresRow> {
        self.record.as_ref()
    }

    /// The row before the change, or `None` when the server sent none, as
    /// for an insert. Without `REPLICA IDENTITY FULL` on the table, or under
    /// row level security, it holds only the primary key columns.
    pub fn old_record(&self) -> Option<&PostgresRow> {
        self.old_record.as_ref()
    }

    /// The errors the server reports for the change, such as
    /// `"Error 401: Unauthorized"` when row level security hides the row
    /// from the subscriber.
    pub fn errors(&self) -> &[String] {
        &self.errors
    }
}

/// A column of the table a [`PostgresChange`] changed, as supabase-swift's
/// `PostgresColumn`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresColumn {
    name: String,
    type_name: String,
}

impl PostgresColumn {
    /// Reads one entry of the `columns` list of a change. `None` when it
    /// has no string `name` or `type`.
    fn from_data(column: &Value) -> Option<PostgresColumn> {
        let text = |key: &str| Some(column.get(key)?.as_str()?.to_owned());
        Some(PostgresColumn {
            name: text("name")?,
            type_name: text("type")?,
        })
    }

    /// The column name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The Postgres type name, such as `"int8"` or `"timestamptz"`.
    pub fn type_name(&self) -> &str {
        &self.type_name
    }
}

/// A row of a [`PostgresChange`]: its column values, by column name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostgresRow {
    values: Map<String, Value>,
}

impl PostgresRow {
    /// The value of `column`, or `None` when the row does not have it.
    pub fn get(&self, column: impl AsRef<str>) -> Option<&Value> {
        self.values.get(column.as_ref())
    }

    /// The column values, by column name.
    pub fn as_json(&self) -> &Map<String, Value> {
        &self.values
    }

    /// Decodes the row as `T`.
    ///
    /// Fails with [`ErrorKind::Decoding`](crate::ErrorKind::Decoding) when
    /// the row does not decode as `T`; the `serde_json` error is its source.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use serde::Deserialize;
    /// use supabase_realtime::{PostgresChangesOptions, RealtimeClient};
    ///
    /// #[derive(Deserialize)]
    /// struct Todo {
    ///     id: i64,
    ///     title: String,
    /// }
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("todos");
    /// let mut changes = channel.postgres_changes(PostgresChangesOptions::new().table("todos"));
    /// channel.subscribe().await?;
    /// while let Some(change) = changes.next().await {
    ///     if let Some(row) = change.record() {
    ///         let todo: Todo = row.decode()?;
    ///         println!("{}: {}", todo.id, todo.title);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn decode<T>(&self) -> Result<T>
    where
        T: DeserializeOwned,
    {
        T::deserialize(&self.values).map_err(|error| {
            RealtimeError::row_decoding(std::any::type_name::<T>()).with_source(error)
        })
    }
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use std::time::{Duration, UNIX_EPOCH};

    use super::*;

    /// The commit timestamp of the changes under test,
    /// `2024-01-02T03:04:05Z`.
    fn timestamp() -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(1_704_164_645)
    }

    /// The server's echo of an insert binding on `todos`, with id 7.
    fn inserts_on_todos() -> ServerPostgresBinding {
        ServerPostgresBinding {
            id: 7,
            event: Some("INSERT".to_owned()),
            schema: "public".to_owned(),
            table: Some("todos".to_owned()),
            filter: None,
        }
    }

    /// A change of `kind` on `public.todos`, with no row.
    fn change(kind: PostgresChangeKind) -> PostgresChange {
        PostgresChange {
            kind,
            schema: "public".to_owned(),
            table: "todos".to_owned(),
            commit_timestamp: timestamp(),
            columns: Vec::new(),
            record: None,
            old_record: None,
            errors: Vec::new(),
        }
    }

    /// The options of the inserts on `todos`.
    fn insert_options() -> PostgresChangesOptions {
        PostgresChangesOptions::new()
            .event(PostgresChangeEvent::Insert)
            .table("todos")
    }

    #[test]
    fn asks_for_every_event_of_the_public_schema_by_default() {
        let entry = PostgresChangesOptions::new().join_config();
        assert_eq!(
            entry,
            json!({"event": "*", "schema": "public"}),
            "{entry:?}"
        );
    }

    #[test]
    fn sends_the_event_schema_table_and_filter_it_was_given() {
        let entry = PostgresChangesOptions::new()
            .event(PostgresChangeEvent::Delete)
            .schema("private")
            .table("todos")
            .filter("id=eq.1")
            .join_config();
        assert_eq!(
            entry,
            json!({"event": "DELETE", "schema": "private", "table": "todos", "filter": "id=eq.1"}),
            "{entry:?}"
        );
    }

    #[test]
    fn sends_each_event_as_the_server_reads_it() {
        let events = [
            PostgresChangeEvent::Insert,
            PostgresChangeEvent::Update,
            PostgresChangeEvent::Delete,
            PostgresChangeEvent::All,
        ]
        .map(PostgresChangeEvent::as_str);
        assert_eq!(events, ["INSERT", "UPDATE", "DELETE", "*"], "{events:?}");
    }

    #[test]
    fn reads_an_echoed_binding() {
        let binding = ServerPostgresBinding::from_reply(&json!({
            "id": 7, "event": "INSERT", "schema": "public", "table": "todos", "filter": "id=eq.1"
        }));
        assert_eq!(
            binding,
            Some(ServerPostgresBinding {
                filter: Some("id=eq.1".to_owned()),
                ..inserts_on_todos()
            }),
            "{binding:?}"
        );
    }

    #[test]
    fn reads_an_echoed_binding_without_event_table_or_filter() {
        let binding =
            ServerPostgresBinding::from_reply(&json!({"id": 7, "schema": "public", "table": null}));
        assert_eq!(
            binding,
            Some(ServerPostgresBinding {
                id: 7,
                event: None,
                schema: "public".to_owned(),
                table: None,
                filter: None,
            }),
            "{binding:?}"
        );
    }

    #[test]
    fn skips_an_echoed_binding_that_does_not_decode() {
        let bindings = [
            json!("not an object"),
            json!({"schema": "public"}),
            json!({"id": "7", "schema": "public"}),
            json!({"id": 7}),
            json!({"id": 7, "schema": 5}),
            json!({"id": 7, "schema": "public", "event": 1}),
            json!({"id": 7, "schema": "public", "table": 1}),
            json!({"id": 7, "schema": "public", "filter": 1}),
        ]
        .map(|entry| ServerPostgresBinding::from_reply(&entry));
        assert_eq!(bindings, [const { None }; 8], "{bindings:?}");
    }

    #[test]
    fn matches_a_change_of_the_same_schema_table_filter_and_event() {
        let matches =
            inserts_on_todos().matches(&insert_options(), &change(PostgresChangeKind::Insert));
        assert!(matches, "{matches:?}");
    }

    #[test]
    fn does_not_match_another_schema_table_or_filter() {
        let binding = inserts_on_todos();
        let options = [
            insert_options().schema("private"),
            insert_options().table("users"),
            insert_options().filter("id=eq.1"),
        ];
        let matches =
            options.map(|options| binding.matches(&options, &change(PostgresChangeKind::Insert)));
        assert_eq!(matches, [false; 3], "{matches:?}");
    }

    #[test]
    fn matches_every_event_for_a_stream_of_all_events() {
        let binding = ServerPostgresBinding {
            event: Some("*".to_owned()),
            ..inserts_on_todos()
        };
        let options = insert_options().event(PostgresChangeEvent::All);
        let matches = binding.matches(&options, &change(PostgresChangeKind::Delete));
        assert!(matches, "{matches:?}");
    }

    #[test]
    fn does_not_match_another_echoed_event() {
        let options = insert_options().event(PostgresChangeEvent::Update);
        let matches = inserts_on_todos().matches(&options, &change(PostgresChangeKind::Update));
        assert!(!matches, "{matches:?}");
    }

    #[test]
    fn does_not_match_an_echo_without_an_event() {
        let binding = ServerPostgresBinding {
            event: None,
            ..inserts_on_todos()
        };
        let matches = binding.matches(&insert_options(), &change(PostgresChangeKind::Insert));
        assert!(!matches, "{matches:?}");
    }

    #[test]
    fn lets_the_kind_decide_for_an_echoed_event_it_does_not_know() {
        let binding = ServerPostgresBinding {
            event: Some("TRUNCATE".to_owned()),
            ..inserts_on_todos()
        };
        let matches = [PostgresChangeKind::Insert, PostgresChangeKind::Update]
            .map(|kind| binding.matches(&insert_options(), &change(kind)));
        assert_eq!(matches, [true, false], "{matches:?}");
    }

    #[test]
    fn reads_a_change_with_its_kind_schema_table_and_record() {
        let data = json!({
            "type": "UPDATE", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos", "record": {"id": 1}
        });
        let change = PostgresChange::from_data(data.as_object().unwrap());
        let record = change
            .as_ref()
            .and_then(PostgresChange::record)
            .map(|row| row.get("id"));
        assert_eq!(
            change
                .as_ref()
                .map(|change| (change.kind(), change.schema(), change.table())),
            Some((&PostgresChangeKind::Update, "public", "todos")),
            "{change:?}"
        );
        assert_eq!(record, Some(Some(&json!(1))), "{record:?}");
    }

    #[test]
    fn reads_a_change_without_a_record_object() {
        let data = json!({"type": "DELETE", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos", "record": 1});
        let read = PostgresChange::from_data(data.as_object().unwrap());
        assert_eq!(read, Some(change(PostgresChangeKind::Delete)), "{read:?}");
    }

    #[test]
    fn does_not_read_a_change_without_a_type_schema_or_table() {
        let changes = [
            json!({"commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos"}),
            json!({"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "table": "todos"}),
            json!({"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public"}),
            json!({"type": 1, "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos"}),
        ]
        .map(|data| PostgresChange::from_data(data.as_object().unwrap()));
        assert_eq!(changes, [const { None }; 4], "{changes:?}");
    }

    #[test]
    fn reads_each_kind_as_the_server_sends_it() {
        let kinds = ["INSERT", "UPDATE", "DELETE", "TRUNCATE"].map(PostgresChangeKind::from_wire);
        assert_eq!(
            kinds,
            [
                PostgresChangeKind::Insert,
                PostgresChangeKind::Update,
                PostgresChangeKind::Delete,
                PostgresChangeKind::Other("TRUNCATE".to_owned()),
            ],
            "{kinds:?}"
        );
        let names = kinds.each_ref().map(PostgresChangeKind::as_str);
        assert_eq!(
            names,
            ["INSERT", "UPDATE", "DELETE", "TRUNCATE"],
            "{names:?}"
        );
    }

    #[test]
    fn reads_the_columns_of_a_row() {
        let data = json!({"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos", "record": {"id": 1}});
        let change = PostgresChange::from_data(data.as_object().unwrap()).unwrap();
        let row = change.record().unwrap();
        assert_eq!(
            (row.get("id"), row.get("name"), row.as_json()),
            (Some(&json!(1)), None, data["record"].as_object().unwrap()),
            "{row:?}"
        );
    }

    /// The change that the `data` object `data` holds.
    fn read(data: Value) -> PostgresChange {
        PostgresChange::from_data(data.as_object().expect("the data is an object"))
            .expect("the change decodes")
    }

    #[test]
    fn reads_the_old_record_columns_and_errors_of_a_change() {
        let change = read(json!({
            "type": "UPDATE",
            "commit_timestamp": "2024-01-02T03:04:05Z",
            "schema": "public",
            "table": "todos",
            "columns": [{"name": "id", "type": "int8"}, {"name": "title", "type": "text"}],
            "old_record": {"id": 1},
            "errors": ["Error 401: Unauthorized"],
        }));
        let columns: Vec<_> = change
            .columns()
            .iter()
            .map(|column| (column.name(), column.type_name()))
            .collect();
        assert_eq!(
            (
                columns,
                change.old_record().map(PostgresRow::as_json),
                change.errors(),
            ),
            (
                vec![("id", "int8"), ("title", "text")],
                json!({"id": 1}).as_object(),
                &["Error 401: Unauthorized".to_owned()][..],
            ),
            "{change:?}"
        );
    }

    #[test]
    fn reads_no_old_record_columns_or_errors_when_the_server_sent_none() {
        let changes = [
            json!({"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos"}),
            json!({
                "type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos",
                "columns": null, "old_record": null, "errors": null,
            }),
            json!({
                "type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos",
                "columns": {"name": "id"}, "old_record": [1], "errors": "Error 401",
            }),
        ]
        .map(read);
        assert_eq!(
            changes.each_ref().map(|change| (
                change.columns().is_empty(),
                change.old_record().is_none(),
                change.errors().is_empty(),
            )),
            [(true, true, true); 3],
            "{changes:?}"
        );
    }

    #[test]
    fn skips_a_column_without_a_string_name_and_type() {
        let change = read(json!({
            "type": "INSERT",
            "commit_timestamp": "2024-01-02T03:04:05Z",
            "schema": "public",
            "table": "todos",
            "columns": [
                {"name": "id"},
                {"type": "int8"},
                {"name": 1, "type": "int8"},
                {"name": "id", "type": 1},
                "id",
                {"name": "title", "type": "text"},
            ],
        }));
        let names: Vec<_> = change.columns().iter().map(PostgresColumn::name).collect();
        assert_eq!(names, ["title"], "{change:?}");
    }

    #[test]
    fn skips_an_error_that_is_not_a_string() {
        let change = read(json!({
            "type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos", "errors": [1, "Error 401", null],
        }));
        assert_eq!(change.errors(), ["Error 401"], "{change:?}");
    }

    #[test]
    fn reads_the_commit_timestamp_of_a_change() {
        let change = read(json!({
            "type": "INSERT",
            "commit_timestamp": "2024-01-02T03:04:05.5+00:00",
            "schema": "public",
            "table": "todos",
        }));
        assert_eq!(
            change.commit_timestamp(),
            timestamp() + Duration::from_millis(500),
            "{change:?}"
        );
    }

    #[test]
    fn does_not_read_a_change_without_a_readable_commit_timestamp() {
        let changes = [
            json!({"type": "INSERT", "schema": "public", "table": "todos"}),
            json!({"type": "INSERT", "commit_timestamp": null, "schema": "public", "table": "todos"}),
            json!({"type": "INSERT", "commit_timestamp": 1, "schema": "public", "table": "todos"}),
            json!({
                "type": "INSERT", "commit_timestamp": "2024-01-02 03:04:05", "schema": "public",
                "table": "todos",
            }),
        ]
        .map(|data| PostgresChange::from_data(data.as_object().unwrap()));
        assert_eq!(changes, [const { None }; 4], "{changes:?}");
    }

    /// A row of `todos`, as an app reads it.
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Todo {
        id: i64,
        title: String,
    }

    /// A row with the column values `values`.
    fn row(values: Value) -> PostgresRow {
        PostgresRow {
            values: values.as_object().expect("the row is an object").clone(),
        }
    }

    #[test]
    fn decodes_a_row_as_a_type() {
        let todo: Todo = row(json!({"id": 1, "title": "milk", "done": false}))
            .decode()
            .unwrap();
        assert_eq!(
            todo,
            Todo {
                id: 1,
                title: "milk".to_owned()
            }
        );
    }

    #[test]
    fn fails_with_the_type_a_row_did_not_decode_as() {
        let error = row(json!({"id": "secret-row-value", "title": "milk"}))
            .decode::<Todo>()
            .unwrap_err();
        assert_eq!(
            (
                error.kind(),
                error.message(),
                std::error::Error::source(&error).is_some()
            ),
            (
                crate::ErrorKind::Decoding,
                // The text of `type_name` may change between compilers.
                format!("row did not decode as {}", std::any::type_name::<Todo>()).as_str(),
                true
            ),
            "{error:?}"
        );
    }
}
