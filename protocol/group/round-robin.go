package group

import (
	"context"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	tun "github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

func RegisterRoundRobin(registry *outbound.Registry) {
	outbound.Register[option.SelectorOutboundOptions](registry, "round-robin", NewRoundRobin)
}

var (
	_ adapter.OutboundGroup             = (*RoundRobin)(nil)
	_ adapter.ConnectionHandlerEx       = (*RoundRobin)(nil)
	_ adapter.PacketConnectionHandlerEx = (*RoundRobin)(nil)
)

type RoundRobin struct {
	outbound.Adapter
	ctx                          context.Context
	outbound                     adapter.OutboundManager
	connection                   adapter.ConnectionManager
	logger                       logger.ContextLogger
	tags                         []string
	defaultTag                   string
	outbounds                    map[string]adapter.Outbound
	selected                     common.TypedValue[adapter.Outbound]
	interruptGroup               *interrupt.Group
	interruptExternalConnections bool
	connectionIndex              uint64
	isSticky                     bool

	// Sliding window tracking for Anti-DPI logic
	mutex            sync.Mutex
	handshakeHistory map[string][]time.Time
	critDelay        time.Duration
}

func NewRoundRobin(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.SelectorOutboundOptions) (adapter.Outbound, error) {
	stickyMode := false
	defaultCritDelay := 450 * time.Millisecond

	// Parse custom configuration payload embedded inside standard Default string (e.g. "sticky:400")
	if options.Default != "" {
		if options.Default == "sticky" {
			stickyMode = true
		} else if strings.HasPrefix(options.Default, "sticky:") {
			stickyMode = true
			delayStr := strings.TrimPrefix(options.Default, "sticky:")
			if ms, err := strconv.Atoi(delayStr); err == nil && ms > 0 {
				defaultCritDelay = time.Duration(ms) * time.Millisecond
			}
		}
	}

	if stickyMode {
		logger.Info("Initializing Anti-DPI Stateful Round-Robin. Guard Interval: ", defaultCritDelay)
	} else {
		logger.Info("Initializing Pure L4 Round-Robin load balancer")
	}

	outbound := &RoundRobin{
		Adapter:                      outbound.NewAdapter("round-robin", tag, nil, options.Outbounds),
		ctx:                          ctx,
		outbound:                     service.FromContext[adapter.OutboundManager](ctx),
		connection:                   service.FromContext[adapter.ConnectionManager](ctx),
		logger:                       logger,
		tags:                         options.Outbounds,
		defaultTag:                   options.Default,
		outbounds:                    make(map[string]adapter.Outbound),
		interruptGroup:               interrupt.NewGroup(),
		interruptExternalConnections: options.InterruptExistConnections,
		connectionIndex:              0,
		isSticky:                     stickyMode,
		handshakeHistory:             make(map[string][]time.Time),
		critDelay:                    defaultCritDelay,
	}
	if len(outbound.tags) == 0 {
		return nil, E.New("missing tags")
	}
	return outbound, nil
}

func (s *RoundRobin) getOutboundAntiDPI() adapter.Outbound {
	if !s.isSticky {
		currentIdx := atomic.AddUint64(&s.connectionIndex, 1) % uint64(len(s.tags))
		return s.outbounds[s.tags[currentIdx]]
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	now := time.Now()
	window := 60 * time.Second
	numTags := uint64(len(s.tags))

	// Iterate through all outbounds to find a safe candidate
	for i := uint64(0); i < numTags; i++ {
		idx := (atomic.LoadUint64(&s.connectionIndex) + i) % numTags
		candidateTag := s.tags[idx]

		// 1. Evict stale logs older than 60 seconds for this tag
		history := s.handshakeHistory[candidateTag]
		var validHistory []time.Time
		for _, t := range history {
			if now.Sub(t) < window {
				validHistory = append(validHistory, t)
			}
		}

		// 2. Compute the ongoing chain of burst handshakes (< critDelay)
		fastBurstCount := 0
		if len(validHistory) > 0 {
			last := validHistory[len(validHistory)-1]
			if now.Sub(last) < s.critDelay {
				fastBurstCount++
				for j := len(validHistory) - 1; j > 0; j-- {
					if validHistory[j].Sub(validHistory[j-1]) < s.critDelay {
						fastBurstCount++
					} else {
						break
					}
				}
			}
		}

		// 3. DPI Trigger Guard: Skip if this connection would become the 4th rapid burst
		if fastBurstCount >= 3 {
			continue
		}

		// Tag is safe to use. Update timeline and rotate index
		validHistory = append(validHistory, now)
		s.handshakeHistory[candidateTag] = validHistory
		atomic.StoreUint64(&s.connectionIndex, (idx+1)%numTags)

		return s.outbounds[candidateTag]
	}

	// Fallback Strategy: All tags are saturated. 
	// Find the least recently used (coldest) tag to maintain high throughput.
	var fallbackTag string
	var oldestTime time.Time
	first := true

	for _, tag := range s.tags {
		history := s.handshakeHistory[tag]
		if len(history) == 0 {
			fallbackTag = tag
			break
		}
		last := history[len(history)-1]
		if first || last.Before(oldestTime) {
			oldestTime = last
			fallbackTag = tag
			first = false
		}
	}

	if fallbackTag == "" {
		fallbackTag = s.tags[0]
	}

	s.logger.Info("[ANTI-DPI-WARN] Outbound pool saturated under heavy load. Forcing oldest tag: " + fallbackTag + " (Consider adding more SNIs to config.json)")
	
	s.handshakeHistory[fallbackTag] = append(s.handshakeHistory[fallbackTag], now)
	return s.outbounds[fallbackTag]
}

func (s *RoundRobin) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	targetOutbound := s.getOutboundAntiDPI()
	conn, err := targetOutbound.DialContext(ctx, network, destination)
	if err != nil { return nil, err }
	return s.interruptGroup.NewConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}

func (s *RoundRobin) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	targetOutbound := s.getOutboundAntiDPI()
	conn, err := targetOutbound.ListenPacket(ctx, destination)
	if err != nil { return nil, err }
	return s.interruptGroup.NewPacketConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}

func (s *RoundRobin) NewConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	ctx = interrupt.ContextWithIsExternalConnection(ctx)
	selected := s.getOutboundAntiDPI()
	if outboundHandler, isHandler := selected.(adapter.ConnectionHandlerEx); isHandler {
		outboundHandler.NewConnectionEx(ctx, conn, metadata, onClose)
	} else {
		s.connection.NewConnection(ctx, selected, conn, metadata, onClose)
	}
}

func (s *RoundRobin) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	ctx = interrupt.ContextWithIsExternalConnection(ctx)
	selected := s.getOutboundAntiDPI()
	if outboundHandler, isHandler := selected.(adapter.PacketConnectionHandlerEx); isHandler {
		outboundHandler.NewPacketConnectionEx(ctx, conn, metadata, onClose)
	} else {
		s.connection.NewPacketConnection(ctx, selected, conn, metadata, onClose)
	}
}

func (s *RoundRobin) NewDirectRouteConnection(metadata adapter.InboundContext, routeContext tun.DirectRouteContext, timeout time.Duration) (tun.DirectRouteDestination, error) {
	selected := s.getOutboundAntiDPI()
	if !common.Contains(selected.Network(), metadata.Network) {
		return nil, E.New(metadata.Network, " is not supported by outbound: ", selected.Tag())
	}
	return selected.(adapter.DirectRouteOutbound).NewDirectRouteConnection(metadata, routeContext, timeout)
}

func (s *RoundRobin) Network() []string { return []string{N.NetworkTCP, N.NetworkUDP} }
func (s *RoundRobin) All() []string     { return s.tags }
func (s *RoundRobin) Now() string {
	idx := atomic.LoadUint64(&s.connectionIndex) % uint64(len(s.tags))
	return s.tags[idx]
}
func (s *RoundRobin) Start() error {
	for i, tag := range s.tags {
		detour, loaded := s.outbound.Outbound(tag)
		if !loaded { return E.New("outbound ", i, " not found: ", tag) }
		s.outbounds[tag] = detour
	}
	s.selected.Store(s.outbounds[s.tags[0]])
	return nil
}
func (s *RoundRobin) SelectOutbound(tag string) bool {
	detour, loaded := s.outbounds[tag]
	if !loaded { return false }
	if s.selected.Swap(detour) == detour { return true }
	s.interruptGroup.Interrupt(s.interruptExternalConnections)
	return true
}
