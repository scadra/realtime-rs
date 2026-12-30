//! The typed filter of a `postgres_changes` stream, as supabase-swift's
//! `RealtimePostgresFilter.swift` and `RealtimePostgresFilterValue.swift`.

/// A filter of the rows whose changes a
/// [`PostgresChanges`](crate::PostgresChanges) stream receives, as
/// supabase-swift's `RealtimePostgresFilter`.
///
/// A filter is a `column=operator.value` condition that the server
/// evaluates, such as `id=eq.1`. It turns into the string that
/// [`PostgresChangesOptions::filter`](crate::PostgresChangesOptions::filter)
/// takes.
///
/// # Example
///
/// ```
/// use supabase_realtime::{PostgresChangesOptions, RealtimePostgresFilter};
///
/// let filter = RealtimePostgresFilter::eq("id", "1");
/// assert_eq!(String::from(filter.clone()), "id=eq.1");
/// let options = PostgresChangesOptions::new().table("todos").filter(filter);
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RealtimePostgresFilter {
    repr: Repr,
}

/// The shape of a [`RealtimePostgresFilter`].
#[derive(Clone, Debug, PartialEq, Eq)]
enum Repr {
    /// One condition: `column`, then `=`, then `expr`, such as `eq.1`.
    Condition { column: String, expr: String },
}

impl RealtimePostgresFilter {
    /// Matches the rows whose `column` equals `value`: `column=eq.value`.
    pub fn eq<C, V>(column: C, value: V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter::condition(column, "eq", &value)
    }

    /// The condition `column=operator.value`.
    fn condition<C, V>(column: C, operator: &str, value: &V) -> RealtimePostgresFilter
    where
        C: Into<String>,
        V: RealtimePostgresFilterValue,
    {
        RealtimePostgresFilter {
            repr: Repr::Condition {
                column: column.into(),
                expr: format!("{operator}.{}", value.realtime_filter_value()),
            },
        }
    }
}

impl From<RealtimePostgresFilter> for String {
    /// Renders the filter in the server's grammar, as supabase-swift's
    /// `RealtimePostgresFilter.value`.
    fn from(filter: RealtimePostgresFilter) -> String {
        match filter.repr {
            Repr::Condition { column, expr } => format!("{column}={expr}"),
        }
    }
}

/// A value that a [`RealtimePostgresFilter`] compares a column with, as
/// supabase-swift's `RealtimePostgresFilterValue`.
///
/// Implement it for a type of the app by returning the value's text.
pub trait RealtimePostgresFilterValue {
    /// The value as it appears in the filter.
    fn realtime_filter_value(&self) -> String;
}

impl RealtimePostgresFilterValue for str {
    /// The string itself.
    fn realtime_filter_value(&self) -> String {
        self.to_owned()
    }
}

impl RealtimePostgresFilterValue for String {
    /// The string itself.
    fn realtime_filter_value(&self) -> String {
        self.clone()
    }
}

impl<T> RealtimePostgresFilterValue for &T
where
    T: RealtimePostgresFilterValue + ?Sized,
{
    /// The value of what the reference points to.
    fn realtime_filter_value(&self) -> String {
        (**self).realtime_filter_value()
    }
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::*;

    /// The string `filter` renders.
    fn rendered(filter: RealtimePostgresFilter) -> String {
        String::from(filter)
    }

    #[test]
    fn renders_an_eq_condition() {
        let filter = rendered(RealtimePostgresFilter::eq("column", "value"));
        assert_eq!(filter, "column=eq.value", "{filter:?}");
    }

    #[test]
    fn takes_an_owned_string_as_its_value() {
        let filter = rendered(RealtimePostgresFilter::eq("column", String::from("value")));
        assert_eq!(filter, "column=eq.value", "{filter:?}");
    }
}
