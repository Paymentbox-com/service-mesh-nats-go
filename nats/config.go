package nats

import (
	"fmt"
	"log/slog"
	"math"
	"regexp"
	"runtime"
	"strconv"
	"time"

	natsio "github.com/nats-io/nats.go"

	"github.com/Paymentbox-com/service-mesh-go/mesh"
)

// Configuration keys this package reads from a mesh.Config. Every value is a
// string. NewClient reads URLKey, NameKey, ConnectTimeoutKey,
// RequestTimeoutKey, and DeadlineOffsetKey. New reads
// mesh.DeploymentGroupKey, ConcurrencyKey, MaxDeliverKey, and the pull keys
// PullExpiryKey and PullHeartbeatKey. Each constructor ignores the other's
// keys, so one Config can be given to both.
const (
	// URLKey is the NATS server URL or a comma-separated list. Default
	// natsio.DefaultURL.
	URLKey = "url"

	// NameKey is the connection name reported to the server. Optional.
	NameKey = "name"

	// ConnectTimeoutKey bounds the initial connection, in whole
	// milliseconds such as "5000". Default "5000".
	ConnectTimeoutKey = "connect_timeout"

	// RequestTimeoutKey bounds a Request, and the wait for a JetStream
	// publish ack, in whole milliseconds. Default "30000". A context deadline
	// that comes sooner bounds the call instead. Also read from the
	// settings of Request and Publish, which are their per-call options over
	// their Target's Metadata, where it overrides the configured value for
	// that call.
	RequestTimeoutKey = "request_timeout"

	// DeadlineOffsetKey is how much earlier than the request timeout a
	// request's handler deadline falls, in whole milliseconds, to allow for
	// the time the request takes to reach the handler and its reply takes to
	// return. Default "0". It must be less than RequestTimeoutKey. Also read
	// from the settings of Request, where it overrides the configured value
	// for that call. A request sends it as mesh.DeadlineOffsetKey.
	DeadlineOffsetKey = "deadline_offset"

	// ConcurrencyKey is the maximum number of handlers running at once across
	// all endpoints and subscribers, as a positive integer. Default is the
	// CPU count.
	ConcurrencyKey = "concurrency"

	// MaxDeliverKey is the most times one JetStream message is delivered, as
	// a positive integer. In a Config it is the default for subscribers that
	// do not set it, and its own default is 5. It is also a subscriber
	// option.
	MaxDeliverKey = "max_deliver"
)

// JetStream options, read from settings. A Request's or Publish's settings
// are its per-call options over its Target's Metadata, and an Endpoint's or
// Subscriber's are its Metadata over its Target's Metadata. StreamKey is read
// by Request, Publish, and New. The others are read from the settings of a
// Subscriber that sets StreamKey, along with MaxDeliverKey and the pull keys.
const (
	// StreamKey names a JetStream stream. On Publish it sends a JetStream
	// publish that expects this stream and waits for its ack. On a
	// Subscriber it consumes from a consumer on this stream. On an Endpoint
	// or a Request it is ErrBadConfig.
	StreamKey = "stream"

	// CreateConsumerKey is "true" or "false". Default "true". "false" leaves
	// a named consumer group's consumer to be created outside the runtime.
	CreateConsumerKey = "create_consumer"

	// AckPolicyKey is "double", "explicit", or "none". Default "double".
	// "double" acks each message and waits for the server to confirm it,
	// "explicit" acks without waiting, and "none" acks nothing.
	AckPolicyKey = "ack_policy"

	// AckWaitKey is how long the server waits for an ack before it sends a
	// message again, in whole milliseconds. Unset, the server's default
	// applies. Ignored when BackoffKey is set.
	AckWaitKey = "ack_wait"

	// BackoffKey is a comma-separated list of whole milliseconds, one for
	// each delivery in turn, that set how long the server waits for an ack
	// before it sends the message again. Deliveries past the end of the list
	// use its last entry. The server sets the consumer's ack wait to the
	// first entry. MaxDeliverKey must exceed its length.
	BackoffKey = "backoff"

	// NakDelayKey is how long the server waits before it sends a failed
	// message again, in whole milliseconds. Unset sends it again right
	// away.
	NakDelayKey = "nak_delay"

	// MaxAckPendingKey is the most unacked messages the consumer allows at
	// once, as a positive integer. Unset, the server's default applies.
	MaxAckPendingKey = "max_ack_pending"

	// DeliverPolicyKey is "all" or "new", where a newly created consumer
	// starts. Default "all".
	DeliverPolicyKey = "deliver_policy"

	// ConsumerInactiveThresholdKey is how long a consumer outlives its last
	// puller, in whole milliseconds. Default "604800000" (7 days) for a named
	// consumer group, "300000" (5 minutes) for a consumer group of
	// mesh.ConsumerGroupNone with AckPolicyKey "none", and the server's
	// default otherwise.
	ConsumerInactiveThresholdKey = "consumer_inactive_threshold"
)

// Pull keys set how a JetStream subscriber pulls messages from its consumer.
// They stay in the client and are never sent as consumer settings. Each is
// read from a subscriber's settings, and in a Config it is the default for
// subscribers that do not set it. Unset keys take nats.go's defaults. nats.go
// checks the limits given below when Start begins pulling, and a value
// outside them makes Start return its error. Each pull asks for up to
// ConcurrencyKey messages, and the subscriber pulls for the difference when
// fewer than half of ConcurrencyKey, rounded up, are still owed.
const (
	// PullExpiryKey is how long the server keeps a pull open while it has
	// nothing to send, in whole milliseconds of at least "1000". Default
	// "30000".
	PullExpiryKey = "pull_expiry"

	// PullHeartbeatKey is how often the server signals an open pull that has
	// nothing to send, in whole milliseconds from "500" to "30000" and no
	// more than half of PullExpiryKey. Two missed heartbeats make the
	// subscriber pull again. Default half of PullExpiryKey, or "5000" for an
	// ordered consumer.
	PullHeartbeatKey = "pull_heartbeat"
)

const (
	defaultConnectTimeout = 5 * time.Second
	defaultRequestTimeout = 30 * time.Second
	defaultMaxDeliver     = 5
)

// Option carries a setting that cannot be expressed as a string in a
// mesh.Config. New reads WithLogger.
type Option func(*options)

// WithLogger sets the logger that receives handler failures and reply or
// flush errors. Default slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(o *options) { o.logger = l }
}

type options struct {
	logger *slog.Logger
}

func applyOptions(opts []Option) options {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// clientSettings is what NewClient reads from a mesh.Config.
type clientSettings struct {
	url            string
	name           string
	connectTimeout time.Duration
	requestTimeout time.Duration
	deadlineOffset time.Duration
}

func parseClientSettings(cfg mesh.Config) (clientSettings, error) {
	s := clientSettings{
		url:            natsio.DefaultURL,
		connectTimeout: defaultConnectTimeout,
		requestTimeout: defaultRequestTimeout,
	}
	if v, ok := cfg[URLKey]; ok && v != "" {
		s.url = v
	}
	s.name = cfg[NameKey]

	var err error
	if s.connectTimeout, err = durationSetting(cfg, ConnectTimeoutKey, s.connectTimeout); err != nil {
		return clientSettings{}, err
	}
	if s.requestTimeout, err = durationSetting(cfg, RequestTimeoutKey, s.requestTimeout); err != nil {
		return clientSettings{}, err
	}
	if s.deadlineOffset, err = offsetSetting(cfg, DeadlineOffsetKey, 0); err != nil {
		return clientSettings{}, err
	}
	if s.deadlineOffset >= s.requestTimeout {
		return clientSettings{}, fmt.Errorf("%w: %s=%q must be less than %s=%q", ErrBadConfig,
			DeadlineOffsetKey, cfg[DeadlineOffsetKey], RequestTimeoutKey, strconv.FormatInt(s.requestTimeout.Milliseconds(), 10))
	}
	return s, nil
}

func (s clientSettings) connect() (*natsio.Conn, error) {
	opts := []natsio.Option{natsio.Timeout(s.connectTimeout)}
	if s.name != "" {
		opts = append(opts, natsio.Name(s.name))
	}
	return natsio.Connect(s.url, opts...)
}

// runtimeSettings is what New reads from a mesh.Config and Options.
type runtimeSettings struct {
	deploymentGroup string
	concurrency     int
	maxDeliver      int
	pull            pullSettings
	logger          *slog.Logger
}

// parseRuntimeSettings returns mesh.ErrNoDeploymentGroup when
// mesh.DeploymentGroupKey is absent or empty.
func parseRuntimeSettings(cfg mesh.Config, opts []Option) (runtimeSettings, error) {
	s := runtimeSettings{
		deploymentGroup: cfg[mesh.DeploymentGroupKey],
		concurrency:     runtime.NumCPU(),
		maxDeliver:      defaultMaxDeliver,
		logger:          applyOptions(opts).logger,
	}
	if s.deploymentGroup == "" {
		return runtimeSettings{}, mesh.ErrNoDeploymentGroup
	}
	var err error
	if s.concurrency, err = positiveIntSetting(cfg, ConcurrencyKey, s.concurrency); err != nil {
		return runtimeSettings{}, err
	}
	if s.maxDeliver, err = positiveIntSetting(cfg, MaxDeliverKey, s.maxDeliver); err != nil {
		return runtimeSettings{}, err
	}
	if s.pull, err = readPullSettings(cfg, pullSettings{}); err != nil {
		return runtimeSettings{}, err
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	return s, nil
}

// durationSetting reads key from cfg as a positive whole number of
// milliseconds, returning fallback when the key is absent.
func durationSetting(cfg map[string]string, key string, fallback time.Duration) (time.Duration, error) {
	v, ok := cfg[key]
	if !ok {
		return fallback, nil
	}
	d, ok := milliseconds(v)
	if !ok {
		return 0, fmt.Errorf("%w: %s=%q must be a positive whole number of milliseconds such as \"5000\"", ErrBadConfig, key, v)
	}
	return d, nil
}

// offsetSetting reads key from cfg as a whole number of milliseconds that
// may be zero, returning fallback when the key is absent.
func offsetSetting(cfg map[string]string, key string, fallback time.Duration) (time.Duration, error) {
	v, ok := cfg[key]
	if !ok {
		return fallback, nil
	}
	if v == "0" {
		return 0, nil
	}
	d, ok := milliseconds(v)
	if !ok {
		return 0, fmt.Errorf("%w: %s=%q must be a whole number of milliseconds such as \"0\" or \"50\"", ErrBadConfig, key, v)
	}
	return d, nil
}

// positiveMilliseconds is the format of every duration value.
var positiveMilliseconds = regexp.MustCompile(`^[1-9][0-9]*$`)

// milliseconds reads v as a positive whole number of milliseconds. It
// reports false when v does not match the format or does not fit in a
// time.Duration.
func milliseconds(v string) (time.Duration, bool) {
	if !positiveMilliseconds.MatchString(v) {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n > math.MaxInt64/int64(time.Millisecond) {
		return 0, false
	}
	return time.Duration(n) * time.Millisecond, true
}

// positiveIntSetting reads key from cfg as a positive integer, returning
// fallback when the key is absent.
func positiveIntSetting(cfg map[string]string, key string, fallback int) (int, error) {
	v, ok := cfg[key]
	if !ok {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%w: %s=%q must be a positive integer", ErrBadConfig, key, v)
	}
	return n, nil
}
