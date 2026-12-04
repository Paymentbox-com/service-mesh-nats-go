// Package nats implements the mesh contract over NATS using nats.go. It
// follows the Service Mesh NATS API Specification,
// https://github.com/Paymentbox-com/service-mesh-nats-api.
//
// # Targets
//
// Segments are joined with "." to form a subject. A segment must be
// non-empty and free of ".", "*", ">", whitespace, and non-printable
// characters. Targets are literal; wildcards are not supported. A target that
// breaks these rules yields mesh.ErrInvalidTarget.
//
// # Configuration
//
// A mesh.Config is parsed at construction. NewClient reads the connection
// keys URLKey, NameKey, ConnectTimeoutKey, RequestTimeoutKey, and
// DeadlineOffsetKey. New reads
// mesh.DeploymentGroupKey, which is required, ConcurrencyKey, MaxDeliverKey,
// and the pull keys PullExpiryKey and PullHeartbeatKey. Each constructor
// ignores the other's keys, so one Config can be given to both.
// Every duration is a whole number of milliseconds, such as "250". A value
// that does not parse yields ErrBadConfig, and so does a DeadlineOffsetKey
// that is not less than RequestTimeoutKey. A logger is passed to New as
// WithLogger.
//
// # Metadata
//
// Message metadata travels as NATS headers, one value per key. The transport
// uses these keys the specification defines:
//
//   - mesh.HandlerErrorKey on a reply when an endpoint handler fails.
//   - mesh.TimeoutKey on each request, in whole milliseconds until the
//     request's deadline.
//   - mesh.DeadlineOffsetKey on each request, set to its DeadlineOffsetKey
//     setting in whole milliseconds.
//   - mesh.DeadlineKey on a request that carries mesh.TimeoutKey, set to its
//     arrival time plus the timeout, minus mesh.DeadlineOffsetKey when it
//     parses, and on a JetStream delivery from an acking consumer, set to
//     when the server sends it again. It is in UTC RFC 3339 with nine
//     fractional digits. The endpoint or subscriber handler's context
//     carries the same deadline.
//   - mesh.DeliveryAttemptKey on a JetStream delivery.
//   - mesh.MessageIDKey, which is one field with Nats-Msg-Id. On a sent
//     message mesh.MessageIDKey wins, and on a message handed to a handler
//     Nats-Msg-Id wins.
//
// A JetStream delivery also carries the Mesh-Nats- keys, such as
// StreamMetadataKey.
//
// # Settings
//
// Each setting is read from the first of these that has it: the per-call
// options of Request or Publish, the Endpoint's or Subscriber's Metadata,
// the Target's Metadata, and this package's default. For MaxDeliverKey and
// the pull keys, the runtime's Config comes before the default. Endpoint and
// Subscriber settings are read at construction. StreamKey and the other
// JetStream options configure a JetStream subscriber.
//
// Request reads RequestTimeoutKey, DeadlineOffsetKey, and StreamKey. A
// request is not sent, and Request returns ErrInvalidRequest, when StreamKey
// is set or RequestTimeoutKey is no more than DeadlineOffsetKey. When ctx's
// deadline comes first and leaves no more time than DeadlineOffsetKey, the
// request is not sent and Request returns nats.ErrTimeout.
//
// # Delivery
//
// A consumer group is a NATS queue group. Every endpoint and subscriber joins
// the group named by the runtime's mesh.DeploymentGroupKey unless its own
// ConsumerGroup field overrides it.
// mesh.ConsumerGroupNone gives a plain subscription: every instance receives
// every message, and for an endpoint every instance replies. Any other value
// names the group. Two endpoints or subscribers on one subject are two
// subscriptions, with
// whatever delivery NATS gives them.
//
// # JetStream
//
// JetStream applies to topic targets only. A Publish with StreamKey in its
// options sends a JetStream publish and waits for the stream's ack. A
// Subscriber with StreamKey consumes from a pull consumer on that stream
// instead of a queue subscription. Its consumer group names the consumer, and
// mesh.ConsumerGroupNone gives each instance its own consumer. Start creates
// or updates the consumers, and streams are created outside the runtime.
// docs/jetstream.md in the repository describes it in full.
//
// # Handler failure
//
// An endpoint handler that returns an error or panics produces an empty reply
// with mesh.HandlerErrorKey set to the error text, and the requester receives
// a *HandlerError. A request with no reply subject is handled and its result
// discarded. A failing subscriber handler is logged, and a JetStream
// subscriber's message is nacked unless its AckPolicyKey is "none".
//
// # Concurrency
//
// Handlers run on their own goroutines, at most ConcurrencyKey at once across
// all endpoints and subscribers. Beyond that, deliveries wait in nats.go's pending buffer.
// A JetStream subscriber's buffer holds up to ConcurrencyKey messages.
//
// # Lifecycle
//
// A Client owns a NATS connection. NewClient returns a connected client, and
// Close closes that connection; Close is idempotent. Request and Publish
// after Close return ErrClosed.
//
// A Runtime is built from a Client the application constructed, and that
// client is the runtime's connection. Runtime.Client returns it in every
// state. Start subscribes every endpoint and subscriber on the client's connection and
// flushes; on a closed client it returns ErrClosed. Stop drains every
// subscription and consumer, waits for in-flight handlers until its context
// is done, cancels the handlers' context, flushes, and closes the client. It
// returns ctx.Err() when handlers were abandoned, after nacking every
// JetStream message not yet settled. Start after Stop returns ErrStopped. Closing the
// client directly ends the runtime's connection; Stop afterwards returns the
// drain result.
//
// # Service map
//
// NewClient takes a mesh.ServiceMap. The client holds it and returns it from
// ServiceMap, and a runtime's ServiceMap is its client's. Nothing here
// validates a target against it.
//
// # Errors
//
// Transport errors from nats.go are returned unchanged, most often
// nats.ErrNoResponders when nothing serves a target and nats.ErrTimeout when
// the request timeout fires. ErrInvalidRequest is returned for a request
// whose settings do not allow it to be sent.
package nats
