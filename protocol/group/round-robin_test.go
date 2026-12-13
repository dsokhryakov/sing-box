package group

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type roundRobinTestOutbound struct {
	outbound.Adapter
}

func newRoundRobinTestOutbound(tag string) *roundRobinTestOutbound {
	return &roundRobinTestOutbound{
		Adapter: outbound.NewAdapter("test", tag, []string{N.NetworkTCP, N.NetworkUDP}, nil),
	}
}

func (o *roundRobinTestOutbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	return nil, net.ErrClosed
}

func (o *roundRobinTestOutbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	return nil, net.ErrClosed
}

type roundRobinTestOutboundManager struct {
	outbounds map[string]adapter.Outbound
}

func (m *roundRobinTestOutboundManager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	return nil
}

func (m *roundRobinTestOutboundManager) Outbounds() []adapter.Outbound {
	outbounds := make([]adapter.Outbound, 0, len(m.outbounds))
	for _, detour := range m.outbounds {
		outbounds = append(outbounds, detour)
	}
	return outbounds
}

func (m *roundRobinTestOutboundManager) Outbound(tag string) (adapter.Outbound, bool) {
	detour, loaded := m.outbounds[tag]
	return detour, loaded
}

func (m *roundRobinTestOutboundManager) Default() adapter.Outbound {
	return nil
}

func (m *roundRobinTestOutboundManager) Create(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, outboundType string, options any) error {
	return nil
}

func newRoundRobinForTest(manager adapter.OutboundManager, tags ...string) *RoundRobin {
	return &RoundRobin{
		outbound:         manager,
		tags:             tags,
		outbounds:        make(map[string]adapter.Outbound),
		isSticky:         false,
		handshakeHistory: make(map[string][]time.Time),
	}
}

func TestRoundRobinPureRotationStartsAtFirst(t *testing.T) {
	first := newRoundRobinTestOutbound("vless1-out")
	second := newRoundRobinTestOutbound("vless2-out")
	third := newRoundRobinTestOutbound("vless3-out")
	manager := &roundRobinTestOutboundManager{
		outbounds: map[string]adapter.Outbound{
			"vless1-out": first,
			"vless2-out": second,
			"vless3-out": third,
		},
	}
	roundRobin := newRoundRobinForTest(manager, "vless1-out", "vless2-out", "vless3-out")

	expected := []adapter.Outbound{first, second, third, first}
	for i, want := range expected {
		got := roundRobin.getOutboundAntiDPI()
		if got != want {
			t.Fatalf("selection %d: got %q, want %q", i, got.Tag(), want.Tag())
		}
	}
}

func TestRoundRobinSelectedRotatesOutbound(t *testing.T) {
	first := newRoundRobinTestOutbound("vless1-out")
	second := newRoundRobinTestOutbound("vless2-out")
	third := newRoundRobinTestOutbound("vless3-out")
	manager := &roundRobinTestOutboundManager{
		outbounds: map[string]adapter.Outbound{
			"vless1-out": first,
			"vless2-out": second,
			"vless3-out": third,
		},
	}
	roundRobin := newRoundRobinForTest(manager, "vless1-out", "vless2-out", "vless3-out")

	expected := []adapter.Outbound{first, second, third, first}
	for i, want := range expected {
		got := roundRobin.Selected(N.NetworkTCP)
		if got != want {
			t.Fatalf("selection %d: got %q, want %q", i, got.Tag(), want.Tag())
		}
	}
}

func TestRoundRobinResolveBeforeStart(t *testing.T) {
	first := newRoundRobinTestOutbound("first")
	manager := &roundRobinTestOutboundManager{
		outbounds: map[string]adapter.Outbound{"first": first},
	}
	roundRobin := newRoundRobinForTest(manager, "first")

	resolved := roundRobin.resolve("first")
	if resolved != first {
		t.Fatal("resolve did not return the outbound available in the manager")
	}

	roundRobin.outboundsMu.RLock()
	cached := roundRobin.outbounds["first"]
	roundRobin.outboundsMu.RUnlock()
	if cached != first {
		t.Fatal("resolve did not cache the outbound")
	}
}

func TestRoundRobinMissingOutboundReturnsError(t *testing.T) {
	manager := &roundRobinTestOutboundManager{
		outbounds: make(map[string]adapter.Outbound),
	}
	roundRobin := newRoundRobinForTest(manager, "missing")

	conn, err := roundRobin.DialContext(context.Background(), N.NetworkTCP, M.Socksaddr{})
	if conn != nil {
		conn.Close()
		t.Fatal("DialContext returned a connection for a missing outbound")
	}
	if err == nil {
		t.Fatal("DialContext did not return an error for a missing outbound")
	}
}

func TestRoundRobinStartDoesNotPartiallyPopulateOutbounds(t *testing.T) {
	first := newRoundRobinTestOutbound("first")
	manager := &roundRobinTestOutboundManager{
		outbounds: map[string]adapter.Outbound{"first": first},
	}
	roundRobin := newRoundRobinForTest(manager, "first", "missing")

	err := roundRobin.Start(adapter.StartStateStart, nil)
	if err == nil {
		t.Fatal("Start unexpectedly succeeded with a missing outbound")
	}

	roundRobin.outboundsMu.RLock()
	cached := len(roundRobin.outbounds)
	roundRobin.outboundsMu.RUnlock()
	if cached != 0 {
		t.Fatalf("Start partially populated outbounds: got %d entries", cached)
	}
}

func TestRoundRobinStartAndResolveConcurrently(t *testing.T) {
	first := newRoundRobinTestOutbound("first")
	second := newRoundRobinTestOutbound("second")
	manager := &roundRobinTestOutboundManager{
		outbounds: map[string]adapter.Outbound{
			"first":  first,
			"second": second,
		},
	}
	roundRobin := newRoundRobinForTest(manager, "first", "second")

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = roundRobin.Start(adapter.StartStateStart, nil)
	}()

	for i := 0; i < 100; i++ {
		tag := []string{"first", "second"}[i%2]
		if roundRobin.resolve(tag) == nil {
			t.Fatalf("resolve returned nil for available outbound %q", tag)
		}
	}
	<-done
}
