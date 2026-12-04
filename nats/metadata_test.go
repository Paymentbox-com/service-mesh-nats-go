package nats

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	natsio "github.com/nats-io/nats.go"

	"github.com/Paymentbox-com/service-mesh-go/mesh"
)

func TestRequest_HandlerSeesTimeoutAndDeadline(t *testing.T) {
	url := startServer(t)
	seen := make(chan map[string]string, 1)
	startRuntime(t, testConfig(url), []mesh.Endpoint{{Target: echoTarget, Handler: func(ctx context.Context, m mesh.Message) (mesh.Message, error) {
		seen <- m.Metadata
		return mesh.Message{}, nil
	}}}, nil)
	cfg := testConfig(url)
	cfg[RequestTimeoutKey] = "2000"
	c := testClient(t, cfg)

	sent := time.Now()
	if _, err := c.Request(context.Background(), mesh.Message{Target: echoTarget}, nil); err != nil {
		t.Fatal(err)
	}
	md := <-seen

	ms, err := strconv.Atoi(md[mesh.TimeoutKey])
	if err != nil || ms <= 1900 || ms > 2000 {
		t.Fatalf("Mesh-Timeout %q, want about 2000", md[mesh.TimeoutKey])
	}
	deadline, err := time.Parse(timestampLayout, md[mesh.DeadlineKey])
	if err != nil {
		t.Fatalf("Mesh-Deadline %q: %v", md[mesh.DeadlineKey], err)
	}
	if want := sent.Add(2 * time.Second); deadline.Before(want.Add(-100*time.Millisecond)) || deadline.After(want.Add(100*time.Millisecond)) {
		t.Fatalf("Mesh-Deadline %s, want about %s", deadline, want)
	}
}

func TestRequest_TimeoutFromSoonerContextDeadline(t *testing.T) {
	url := startServer(t)
	seen := make(chan map[string]string, 1)
	startRuntime(t, testConfig(url), []mesh.Endpoint{{Target: echoTarget, Handler: func(ctx context.Context, m mesh.Message) (mesh.Message, error) {
		seen <- m.Metadata
		return mesh.Message{}, nil
	}}}, nil)
	c := testClient(t, testConfig(url))

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := c.Request(ctx, mesh.Message{Target: echoTarget}, nil); err != nil {
		t.Fatal(err)
	}
	md := <-seen
	if ms, err := strconv.Atoi(md[mesh.TimeoutKey]); err != nil || ms <= 400 || ms > 500 {
		t.Fatalf("Mesh-Timeout %q, want about 500", md[mesh.TimeoutKey])
	}
}

func TestRequest_RequestTimeoutBeforeLaterContextDeadline(t *testing.T) {
	url := startServer(t)
	startRuntime(t, testConfig(url), []mesh.Endpoint{{Target: echoTarget, Handler: func(ctx context.Context, m mesh.Message) (mesh.Message, error) {
		<-ctx.Done()
		return mesh.Message{}, nil
	}}}, nil)
	cfg := testConfig(url)
	cfg[RequestTimeoutKey] = "200"
	c := testClient(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), testWait)
	defer cancel()
	start := time.Now()
	_, err := c.Request(ctx, mesh.Message{Target: echoTarget}, nil)
	if !errors.Is(err, natsio.ErrTimeout) || time.Since(start) > time.Second {
		t.Fatalf("want natsio.ErrTimeout after about 200ms, got %v after %s", err, time.Since(start))
	}
}

func TestEndpoint_ContextCarriesDeadline(t *testing.T) {
	url := startServer(t)
	type seenRequest struct {
		md       map[string]string
		deadline time.Time
		ok       bool
	}
	seen := make(chan seenRequest, 1)
	startRuntime(t, testConfig(url), []mesh.Endpoint{{Target: echoTarget, Handler: func(ctx context.Context, m mesh.Message) (mesh.Message, error) {
		d, ok := ctx.Deadline()
		seen <- seenRequest{md: m.Metadata, deadline: d, ok: ok}
		return mesh.Message{}, nil
	}}}, nil)
	c := testClient(t, testConfig(url))

	if _, err := c.Request(context.Background(), mesh.Message{Target: echoTarget}, nil); err != nil {
		t.Fatal(err)
	}
	got := <-seen
	if !got.ok {
		t.Fatal("handler context has no deadline")
	}
	if want := got.deadline.UTC().Format(timestampLayout); want != got.md[mesh.DeadlineKey] {
		t.Fatalf("context deadline %s, Mesh-Deadline %s", want, got.md[mesh.DeadlineKey])
	}
}

func TestRequest_SendsDeadlineOffset(t *testing.T) {
	url := startServer(t)
	nc, err := natsio.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	headers := make(chan natsio.Header, 1)
	if _, err := nc.Subscribe("test.echo", func(m *natsio.Msg) {
		headers <- m.Header
		_ = m.Respond(nil)
	}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		client string
		opts   map[string]string
		want   string
	}{
		{name: "no offset", want: "0"},
		{name: "client offset", client: "50", want: "50"},
		{name: "call offset over client offset", client: "50", opts: map[string]string{DeadlineOffsetKey: "20"}, want: "20"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(url)
			if tc.client != "" {
				cfg[DeadlineOffsetKey] = tc.client
			}
			c := testClient(t, cfg)
			if _, err := c.Request(context.Background(), mesh.Message{Target: echoTarget}, tc.opts); err != nil {
				t.Fatal(err)
			}
			if got := (<-headers).Get(mesh.DeadlineOffsetKey); got != tc.want {
				t.Fatalf("%s %q, want %q", mesh.DeadlineOffsetKey, got, tc.want)
			}
		})
	}
}

func TestRequest_NotSentWhenContextLeavesNoMoreThanOffset(t *testing.T) {
	url := startServer(t)
	nc, err := natsio.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	var received atomic.Int32
	if _, err := nc.Subscribe("test.echo", func(m *natsio.Msg) {
		received.Add(1)
		_ = m.Respond(nil)
	}); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig(url)
	cfg[DeadlineOffsetKey] = "200"
	c := testClient(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err = c.Request(ctx, mesh.Message{Target: echoTarget}, nil)
	if !errors.Is(err, natsio.ErrTimeout) || ctx.Err() != nil {
		t.Fatalf("want natsio.ErrTimeout before ctx is done, got %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	if n := received.Load(); n != 0 {
		t.Fatalf("handler side received %d requests, want 0", n)
	}
}

func TestEndpoint_DeadlineSubtractsOffset(t *testing.T) {
	url := startServer(t)
	type seenRequest struct {
		md       map[string]string
		deadline time.Time
	}
	seen := make(chan seenRequest, 1)
	startRuntime(t, testConfig(url), []mesh.Endpoint{{Target: echoTarget, Handler: func(ctx context.Context, m mesh.Message) (mesh.Message, error) {
		d, _ := ctx.Deadline()
		seen <- seenRequest{md: m.Metadata, deadline: d}
		return mesh.Message{}, nil
	}}}, nil)
	nc, err := natsio.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	cases := []struct {
		name   string
		offset string
		want   time.Duration
	}{
		{name: "no offset header", want: 2000 * time.Millisecond},
		{name: "offset", offset: "500", want: 1500 * time.Millisecond},
		{name: "offset that does not parse", offset: "soon", want: 2000 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := natsio.NewMsg("test.echo")
			msg.Header.Set(mesh.TimeoutKey, "2000")
			if tc.offset != "" {
				msg.Header.Set(mesh.DeadlineOffsetKey, tc.offset)
			}
			sent := time.Now()
			if _, err := nc.RequestMsg(msg, testWait); err != nil {
				t.Fatal(err)
			}
			got := <-seen
			deadline, err := time.Parse(timestampLayout, got.md[mesh.DeadlineKey])
			if err != nil {
				t.Fatalf("%s %q: %v", mesh.DeadlineKey, got.md[mesh.DeadlineKey], err)
			}
			if want := sent.Add(tc.want); deadline.Before(want.Add(-100*time.Millisecond)) || deadline.After(want.Add(100*time.Millisecond)) {
				t.Fatalf("%s %s, want about %s", mesh.DeadlineKey, deadline, want)
			}
			if !got.deadline.Equal(deadline) {
				t.Fatalf("context deadline %s, %s %s", got.deadline, mesh.DeadlineKey, deadline)
			}
		})
	}
}

func TestTimestamp_UTCWithNineDigits(t *testing.T) {
	at := time.Date(2026, 12, 3, 8, 4, 5, 120000000, time.FixedZone("UTC-7", -7*60*60))
	if got, want := timestamp(at), "2026-12-03T15:04:05.120000000Z"; got != want {
		t.Fatalf("timestamp %q, want %q", got, want)
	}
}

func TestRequest_MessageIDSetsNatsMsgID(t *testing.T) {
	url := startServer(t)
	nc, err := natsio.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	headers := make(chan natsio.Header, 1)
	if _, err := nc.Subscribe("test.echo", func(m *natsio.Msg) {
		headers <- m.Header
		_ = m.Respond(nil)
	}); err != nil {
		t.Fatal(err)
	}
	c := testClient(t, testConfig(url))

	msg := mesh.Message{Target: echoTarget, Metadata: map[string]string{mesh.MessageIDKey: "id-1"}}
	if _, err := c.Request(context.Background(), msg, nil); err != nil {
		t.Fatal(err)
	}
	if got := (<-headers).Get("Nats-Msg-Id"); got != "id-1" {
		t.Fatalf("Nats-Msg-Id %q, want id-1", got)
	}
}

func TestPublish_MessageIDSetsNatsMsgID(t *testing.T) {
	url := startServer(t)
	nc, err := natsio.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	sub, err := nc.SubscribeSync("test.event")
	if err != nil {
		t.Fatal(err)
	}
	c := testClient(t, testConfig(url))

	msg := mesh.Message{Target: eventTarget, Metadata: map[string]string{mesh.MessageIDKey: "id-1"}}
	if err := c.Publish(context.Background(), msg, nil); err != nil {
		t.Fatal(err)
	}
	m, err := sub.NextMsg(testWait)
	if err != nil {
		t.Fatal(err)
	}
	if got := m.Header.Get("Nats-Msg-Id"); got != "id-1" {
		t.Fatalf("Nats-Msg-Id %q, want id-1", got)
	}
}

func TestSubscriber_NatsMsgIDSetsMessageID(t *testing.T) {
	url := startServer(t)
	seen := make(chan map[string]string, 1)
	startRuntime(t, testConfig(url), nil, []mesh.Subscriber{{Target: eventTarget, Handler: func(ctx context.Context, m mesh.Message) error {
		seen <- m.Metadata
		return nil
	}}})
	nc, err := natsio.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)

	msg := natsio.NewMsg("test.event")
	msg.Header.Set("Nats-Msg-Id", "native-id")
	msg.Header.Set(mesh.MessageIDKey, "stale-id")
	if err := nc.PublishMsg(msg); err != nil {
		t.Fatal(err)
	}
	select {
	case md := <-seen:
		if md[mesh.MessageIDKey] != "native-id" {
			t.Fatalf("Mesh-Message-Id %q, want native-id", md[mesh.MessageIDKey])
		}
	case <-time.After(testWait):
		t.Fatal("subscriber did not receive the message")
	}
}

func TestPublish_MessageIDWinsOverNatsMsgID(t *testing.T) {
	url := startServer(t)
	seen := make(chan map[string]string, 1)
	startRuntime(t, testConfig(url), nil, []mesh.Subscriber{{Target: eventTarget, Handler: func(ctx context.Context, m mesh.Message) error {
		seen <- m.Metadata
		return nil
	}}})
	c := testClient(t, testConfig(url))

	msg := mesh.Message{Target: eventTarget, Metadata: map[string]string{
		mesh.MessageIDKey: "mesh-id",
		"Nats-Msg-Id":     "native-id",
	}}
	if err := c.Publish(context.Background(), msg, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case md := <-seen:
		if md[mesh.MessageIDKey] != "mesh-id" || md["Nats-Msg-Id"] != "mesh-id" {
			t.Fatalf("Mesh-Message-Id %q and Nats-Msg-Id %q, want mesh-id in both", md[mesh.MessageIDKey], md["Nats-Msg-Id"])
		}
	case <-time.After(testWait):
		t.Fatal("subscriber did not receive the message")
	}
}
