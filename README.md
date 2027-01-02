# supabase-realtime

A Rust client for [Supabase Realtime]: broadcast, presence and Postgres
changes over a WebSocket, on native targets and on `wasm32-unknown-unknown`.

> **Status:** early development. The client connects, keeps the connection alive
> with heartbeats, reconnects, disconnects and reports its status, on native
> targets and in JavaScript hosts. A channel subscribes, rejoins, unsubscribes
> and is removed, public or private, with an access token that the app sets or a
> callback refreshes. It sends and receives broadcasts, as JSON or raw bytes,
> typed by event or not, and on request receives its own broadcasts and waits
> for the server to acknowledge each broadcast it sends. It also sends
> broadcasts over HTTP, with no socket, and on a private channel asks the server
> to store a broadcast, over the socket or HTTP, which a channel that joins
> later asks the server to replay. A channel also receives the inserts, updates
> and deletes of Postgres rows, of a table or only of the rows a filter matches,
> typed or a string, with several conditions joined by `and`, and decodes a row
> as a type. Its event stream reports when the server has set up those
> changes, or could not, and a channel can wait for them in its join, for a
> time it sets. A channel the server shuts down fails with the server's
> reason. A channel also reads and follows who is present, by presence key,
> as a state or as joins and leaves, and decodes their payloads as a type.
> Tracking this client's own presence comes next.
> Do not use it in production.

## Example

```rust
use supabase_realtime::{RealtimeClient, serde_json::json};

#[tokio::main]
async fn main() -> supabase_realtime::Result<()> {
    let client = RealtimeClient::new("https://<project>.supabase.co/realtime/v1", "<anon key>")?;
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts("cursor");
    channel.subscribe().await?;
    channel.broadcast("cursor", &json!({ "x": 10 })).await?;
    // The server does not send a client its own broadcasts: these come from
    // the other clients on the channel, unless the channel is created with
    // `RealtimeChannelConfiguration::receives_own_broadcasts`.
    while let Some(message) = cursors.next().await {
        println!("{:?}", message.payload());
    }
    client.disconnect().await;
    Ok(())
}
```

## Goals

- Every Realtime feature of the [Supabase capability matrix], with a test for
  each.
- Realtime protocol 2.0.0 (`vsn=2.0.0`), with binary broadcast frames.
- A Sans-IO core, as in supabase-swift: the protocol is a synchronous state
  machine, tested without a network or a clock, and an async shell runs it on
  a WebSocket transport that you can replace.

## Minimum supported Rust version

Rust 1.85 (`rust-version` in `Cargo.toml`). Raising it is a minor release.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in the work by you, as defined in the Apache-2.0 license, shall be
dual licensed as above, without any additional terms or conditions.

[Supabase Realtime]: https://supabase.com/docs/guides/realtime
[Supabase capability matrix]: https://github.com/supabase/sdk/blob/main/packages/capability-matrix/capabilities/realtime.yaml
