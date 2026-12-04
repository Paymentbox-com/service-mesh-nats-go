# Transport Specific Implementation

The [Service Mesh API
Specification](https://github.com/Paymentbox-com/service-mesh-api) leaves some
behavior to each transport, such as how a `Target` becomes an address, what
configuration it reads, and how delivery and failures work. This page describes
what this transport does in each of those places. The `nats` package
documentation has the same detail on each exported name.

This transport follows the [Service Mesh NATS API
Specification](https://github.com/Paymentbox-com/service-mesh-nats-api), which
defines the behavior every NATS transport shares.

## Targets

A target's segments join with `.` into a NATS subject. A segment must be
non-empty and free of `.`, `*`, `>`, whitespace, and non-printable characters.
Targets are literal and hold no wildcards.

## Configuration

All values are strings. `NewClient` reads the connection keys, and `New` reads
`deployment_group`, which is required, `concurrency`, and `max_deliver`. Each
constructor ignores the other's keys, so one `Config` can be given to both.

| Key | Read by | Default | Meaning | Sent over the connection |
|---|---|---|---|---|
| `url` | `NewClient` | `nats://127.0.0.1:4222` | The server URL, or a comma-separated list of them. An empty value takes the default. | No. It picks the server to connect to. |
| `name` | `NewClient` | none | The connection name reported to the server. | Yes, to the server when the client connects. |
| `connect_timeout` | `NewClient` | `5000` | How long the initial connection may take. | No. |
| `request_timeout` | `NewClient` | `30000` | How long `Request` waits for a reply, and a JetStream publish waits for its ack. A context deadline that comes sooner ends the call instead. A target's metadata or a call's options can override it, as described under [Settings](#settings). | Yes, on each request. The time left before the deadline goes to the endpoint as the `Mesh-Timeout` header. |
| `deadline_offset` | `NewClient` | `0` | How much earlier than the caller's deadline the handler's deadline falls, as described under [The Deadline Offset](#the-deadline-offset). It must be less than `request_timeout`. A target's metadata or a call's options can override it. | Yes, on each request, as the `Mesh-Deadline-Offset` header. |
| `deployment_group` | `New` | required | The queue group that endpoints and subscribers join. | Yes, to the server, as the queue group of every endpoint and subscriber whose `ConsumerGroup` is empty, and as the consumer name of such a JetStream subscriber. |
| `concurrency` | `New` | CPU count | The most handlers that run at once. | No. |
| `max_deliver` | `New` | `5` | The most times one JetStream message is delivered, for subscribers that do not set their own. | Yes, to the server, in the settings of each consumer the runtime creates or updates. |

Every duration is a whole number of milliseconds with no unit, such as
`"250"`, and is more than 0. `deadline_offset` may also be `"0"`.

A value that does not parse returns `ErrBadConfig`, and so does a
`deadline_offset` that is not less than `request_timeout`. A logger is passed
to `New` with `nats.WithLogger`, and defaults to `slog.Default()`.

## Settings

Settings that apply to one call, endpoint, or subscriber are read from the
first of these that has them:

1. The per-call options of `Request` or `Publish`.
2. The `Endpoint`'s or `Subscriber`'s metadata.
3. The `Target`'s metadata.
4. The `Config` given to `NewClient` or `New`, or this package's default.

`Request` reads `request_timeout`, `deadline_offset`, and `stream`. `Publish`
reads `request_timeout` and `stream`. `New` reads
`stream` and the other JetStream options listed in
[JetStream](jetstream.md#options). Endpoint and subscriber settings are read
when `New` runs.

Settings are not message metadata, and the transport never sends a setting
as a header under its own key. Some settings change what the transport
sends. The "Sent over the connection" column in the Configuration table above
and in [JetStream's options](jetstream.md#options) says which, and in what
form.

`stream` in an endpoint's settings makes `New` return `ErrBadConfig`, and in
a request's settings makes `Request` return `ErrInvalidRequest`.

## Metadata

Message metadata travels as NATS headers, one value per key.

The transport uses these keys the specification reserves:

| Key | Set on | Value |
|---|---|---|
| `Mesh-Handler-Error` | A reply whose endpoint handler failed | The failure's text. |
| `Mesh-Timeout` | Each request | The time left before the request's deadline, in whole milliseconds. |
| `Mesh-Deadline-Offset` | Each request | The request's `deadline_offset`, in whole milliseconds. |
| `Mesh-Deadline` | A request that carries `Mesh-Timeout`, when it reaches the endpoint handler | Its arrival time plus `Mesh-Timeout`, minus `Mesh-Deadline-Offset` when it parses. The handler's context carries the same deadline. |
| `Mesh-Deadline` | A JetStream delivery from a consumer that acks | When the server sends the message again unless it is acked, as described in [JetStream](jetstream.md#the-handlers-time-limit). |
| `Mesh-Delivery-Attempt` | A JetStream delivery | Which delivery of the message this is, starting at 1. |
| `Mesh-Message-Id` | A request or publish, by the caller or publisher | An ID that stays the same when the same message is sent again. |

`Mesh-Deadline` is in UTC, in RFC 3339 with nine fractional digits and a `Z`
suffix, such as `2026-12-03T15:04:05.120000000Z`.

`Mesh-Message-Id` and the NATS header `Nats-Msg-Id` are one field. On a request
or publish, `Mesh-Message-Id` wins, and the transport sets `Nats-Msg-Id` to its
value so a stream drops duplicates. On a message handed to a handler,
`Nats-Msg-Id` wins, and the transport sets `Mesh-Message-Id` to its value.

A JetStream delivery also carries the keys this transport defines under
`Mesh-Nats-`, listed in [JetStream](jetstream.md#delivery-metadata).

## Delivery

A consumer group is a NATS queue group. Every endpoint and subscriber joins the
runtime's `deployment_group` unless its `ConsumerGroup` field names another
group. An empty `ConsumerGroup` takes the runtime's `deployment_group`.

`none` gives a plain subscription, so every instance handles every message, and
for an endpoint every instance replies.

Two endpoints or subscribers on one subject are two NATS subscriptions, with
whatever delivery NATS gives them.

A subscriber with the `stream` setting consumes from a JetStream consumer
instead, as described in [JetStream](jetstream.md).

## Handler Failure

An endpoint handler that returns an error or panics produces an empty reply
carrying the error text in `Mesh-Handler-Error`. The requester receives a
`*nats.HandlerError` whose `Text` is that text.

A subscriber handler that returns an error is logged. A JetStream subscriber's
message is also nacked, unless its `ack_policy` is `none`.

## Timeouts

`Request` waits for the reply until the request timeout or the context's
deadline, whichever comes first. Expiry of the request timeout is reported as
`nats.ErrTimeout`, and a context deadline or cancellation as the context's own
error. A JetStream publish waits for its ack until the same deadline.

### The Deadline Offset

`deadline_offset` makes the handler's deadline earlier than the time the
caller stops waiting. It covers the time the request and its reply spend in
transport. The request carries it as `Mesh-Deadline-Offset`, and the runtime
that serves the request subtracts it from `Mesh-Deadline` and from the
handler's context deadline.

A request whose time left is no more than its `deadline_offset` is not sent,
as described under [Requests Without Enough
Time](https://github.com/Paymentbox-com/service-mesh-nats-api/blob/main/docs/settings.md#requests-without-enough-time)
in the specification, which gives the reason and the cases where it happens.

- When the request's own `request_timeout` is no more than its
  `deadline_offset`, `Request` returns `ErrInvalidRequest`.
- When the context's deadline comes first and leaves no more time than
  `deadline_offset`, `Request` returns `nats.ErrTimeout`, even though the
  context has not expired.

## Concurrency

At most `concurrency` handlers run at once, across all endpoints and
subscribers. Deliveries beyond that wait in nats.go's pending buffer.

## Lifecycle

### The Client

A `Client` owns one NATS connection. `NewClient` opens it and returns the
connected client, and a connection failure is returned from `NewClient`.
`Close` closes the connection, returns nil, and is idempotent. A closed client
is final, and `Request` and `Publish` on it return `ErrClosed`.

### The Runtime and Its Client

A `Runtime` is built from a `Client` the application constructed, and that
client is the runtime's connection. `New` takes a `*nats.Client`, not a
`mesh.Client`, because the runtime subscribes through the NATS connection the
client owns. `New` does not touch the connection.

`Runtime.Client()` returns the client in every state, and the client serves
requests before `Start` as well as during it. `Runtime.ServiceMap()` is the
client's.

### Starting

`Start` subscribes every endpoint and subscriber on the client's connection and
flushes, with a budget of five seconds, so the server knows every subscription
before `Start` returns. It first runs the
[boot check](jetstream.md#the-boot-check), and then creates or looks up each
JetStream subscriber's consumer.

`Start` on a closed client returns `ErrClosed`. A failure unsubscribes what
was subscribed, stops the consumers started so far, and leaves the runtime
and the client as they were, so `Start` can be called again.

Handlers that began before the failure keep running with a cancelled
context. Their messages are still acked or nacked by their results.

### Stopping

`Stop` drains every subscription and consumer, waits for in-flight handlers
until its context is done, cancels the handlers' context, flushes when every
handler finished, and closes the client. It returns the context's error when
handlers were abandoned. The specification's drain in seconds is the
context's deadline.

Draining stops new deliveries when `Stop` begins. Messages the runtime has
already received are still handed to their handlers, including requests
waiting for a free handler under `concurrency`, so those requests get their
replies.

When the drain ends first, `Stop` naks the JetStream messages still unsettled
and logs a warning for each, as described in [JetStream](jetstream.md#stopping).
Core messages still buffered at that point are dropped.

Cancellation is cooperative. A handler still running when the drain ends
keeps running after `Stop` returns, until it returns or the process exits.
Its result is discarded, so a late reply is not sent and a late JetStream
result does not settle a message `Stop` already nacked. Anything it sends
through the client fails with `ErrClosed`.

`Stop` on a runtime that is not running returns nil and leaves the client as it
is. Closing the client directly ends the runtime's connection, and a `Stop`
that follows skips the flush and returns the drain result.

A runtime does not restart. `Start` after `Stop` returns `ErrStopped`.

## Logging

The runtime logs through the `*slog.Logger` given to `New` with
`nats.WithLogger`, or `slog.Default()`. A `Client` logs nothing.

| Level | Message | Logged when | Attributes |
|---|---|---|---|
| Error | `nats: endpoint handler failed` | An endpoint handler returns an error or panics. | `subject`, `error` |
| Error | `nats: reply failed` | Publishing an endpoint's reply fails. | `subject`, `error` |
| Error | `nats: subscriber handler failed` | A subscriber handler returns an error or panics. | `subject`, `error`, and `stream` and `delivery_attempt` for JetStream |
| Error | `nats: message will not be delivered again` | A JetStream handler fails on the message's last delivery under `max_deliver`, after the nak. | `subject`, `stream`, `consumer`, `stream_sequence`, `delivery_attempt`, `max_deliver`, `message_id` when present |
| Error | `nats: consumer missing` | nats.go reports that a JetStream subscriber's consumer no longer exists, and every 5 seconds after that while the subscriber still receives nothing from it, as described in [JetStream](jetstream.md#a-missing-consumer). Not logged for an ordered consumer, which nats.go creates again. | `subject`, `stream`, `consumer`, and `error` when nats.go reports it or a lookup fails |
| Error | `nats: ack failed` | Acking a JetStream message after its handler succeeded fails. | `subject`, `stream`, `error` |
| Error | `nats: nak failed` | Nacking a JetStream message after its handler failed fails. | `subject`, `stream`, `error` |
| Warn | `nats: consume error` | nats.go reports an error while consuming a JetStream consumer, such as missed heartbeats. A missing consumer is logged as `nats: consumer missing` instead, unless it is ordered. | `subject`, `stream`, `error` |
| Warn | `nats: handler started after its ack deadline` | A JetStream handler starts after its delivery's ack deadline, as described in [JetStream](jetstream.md#handler-results). Logged at most once a minute for each consumer. | `subject`, `stream`, `consumer`, `stream_sequence`, `delivery_attempt`, `message_id` when present, `late_by`, `skipped` |
| Warn | `nats: message has no JetStream metadata` | A JetStream delivery's metadata cannot be read, so the handler gets the message without the delivery metadata keys. | `subject`, `error` |
| Warn | `nats: nacked a message at the end of the drain` | `Stop`'s drain ends while a JetStream message is not settled, as described in [JetStream](jetstream.md#stopping). | `subject`, `stream`, `consumer`, `stream_sequence`, `message_id` when present, `handler_running`, and `error` when the nak fails |
| Warn | `nats: flush during stop failed` | The flush in `Stop` fails after every handler finished. | `error` |

## Errors

nats.go errors are returned unchanged, including connection failures. The
package re-exports the two callers test for most often, `ErrNoResponders` and
`ErrTimeout`, so callers need not import nats.go. The three contract errors,
`mesh.ErrKindMismatch`, `mesh.ErrInvalidTarget`, and
`mesh.ErrNoDeploymentGroup`, come from `mesh`.

These are the errors this package defines.

| Error | Returned when |
|---|---|
| `ErrBadConfig` | A configuration value or a setting from a target, endpoint, subscriber, or call does not parse or does not apply where it is given. It is wrapped with the key and value. |
| `ErrInvalidRequest` | A request's settings do not allow it to be sent: `stream` is set, or `request_timeout` is no more than `deadline_offset`. It is wrapped with the keys and values. |
| `ErrClosed` | `Request` or `Publish` is called on a client after `Close`, which for a runtime's client is after `Stop`, or `Start` is called on a runtime whose client is closed. |
| `ErrAlreadyStarted` | `Start` is called on a running runtime. |
| `ErrStopped` | `Start` is called on a runtime after `Stop`. |
| `ErrStreamCoversRoute` | `Start` finds a stream covering one of the runtime's endpoint subjects. It is wrapped with the subject and the stream name. |
| `*HandlerError` | The serving endpoint handler returned an error or panicked. `Text` is its message. |
