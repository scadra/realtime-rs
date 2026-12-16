//! The Sans-IO core (the *machine*): the Realtime protocol as a synchronous state machine.
//!
//! It owns the connection state, the channels, the message refs and the
//! heartbeat. It never reads a clock, spawns a task or touches a socket: the
//! caller passes the current time with each event and runs the effects it
//! returns.
