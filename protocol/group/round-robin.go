package group

import (
	"context"
	"io"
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
	_ adapter.OutboundGroup           = (*RoundRobin)(nil)
	_ adapter.ConnectionHandler       = (*RoundRobin)(nil)
	_ adapter.PacketConnectionHandler = (*RoundRobin)(nil)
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
	outboundsMu                  sync.RWMutex
	selected                     common.TypedValue[adapter.Outbound]
	interruptGroup               *interrupt.Group
	interruptExternalConnections bool
	connectionIndex              atomic.Uint64
	isSticky                     bool

	// Sliding window tracking for Anti-DPI logic
	mutex            sync.Mutex
	handshakeHistory map[string][]time.Time
	critDelay        time.Duration
}

func NewRoundRobin(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.SelectorOutboundOptions) (adapter.Outbound, error) {
	stickyMode := false
	defaultCritDelay := 450 * time.Millisecond

	outboundManager := service.FromContext[adapter.OutboundManager](ctx)
	if outboundManager == nil {
		return nil, E.New("round-robin: outbound manager not found in context")
	}
	connectionManager := service.FromContext[adapter.ConnectionManager](ctx)
	if connectionManager == nil {
		return nil, E.New("round-robin: connection manager not found in context")
	}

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
		outbound:                     outboundManager,
		connection:                   connectionManager,
		logger:                       logger,
		tags:                         options.Outbounds,
		defaultTag:                   options.Default,
		outbounds:                    make(map[string]adapter.Outbound),
		interruptGroup:               interrupt.NewGroup(),
		interruptExternalConnections: options.InterruptExistConnections,
		isSticky:                     stickyMode,
		handshakeHistory:             make(map[string][]time.Time),
		critDelay:                    defaultCritDelay,
	}
	if len(outbound.tags) == 0 {
		return nil, E.New("missing tags")
	}
	return outbound, nil
}

// resolve returns a ready outbound for tag. It may be called before Start.
func (s *RoundRobin) resolve(tag string) adapter.Outbound {
	s.outboundsMu.RLock()
	resolved := s.outbounds[tag]
	s.outboundsMu.RUnlock()
	if resolved != nil {
		return resolved
	}
	resolved, loaded := s.outbound.Outbound(tag)
	if !loaded || resolved == nil {
		return nil
	}
	s.outboundsMu.Lock()
	if s.outbounds[tag] == nil {
		s.outbounds[tag] = resolved
	} else {
		resolved = s.outbounds[tag]
	}
	s.outboundsMu.Unlock()
	return resolved
}

func (s *RoundRobin) getOutboundAntiDPI() adapter.Outbound {
	if !s.isSticky {
		idx := s.connectionIndex.Load()
		for {
			if s.connectionIndex.CompareAndSwap(idx, (idx+1)%uint64(len(s.tags))) {
				break
			}
			idx = s.connectionIndex.Load()
		}
		resolved := s.resolve(s.tags[idx])
		if resolved != nil {
			s.selected.Store(resolved)
		}
		return resolved
	}

	s.mutex.Lock()
	defer s.mutex.Unlock()

	now := time.Now()
	window := 60 * time.Second
	numTags := uint64(len(s.tags))

	// Iterate through all outbounds to find a safe candidate
	for i := uint64(0); i < numTags; i++ {
		idx := (s.connectionIndex.Load() + i) % numTags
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
		resolved := s.resolve(candidateTag)
		if resolved == nil {
			continue
		}
		validHistory = append(validHistory, now)
		s.handshakeHistory[candidateTag] = validHistory
		s.connectionIndex.Store((idx + 1) % numTags)
		s.selected.Store(resolved)

		return resolved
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
	resolved := s.resolve(fallbackTag)
	if resolved != nil {
		s.selected.Store(resolved)
	}
	return resolved
}

func (s *RoundRobin) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	targetOutbound := s.getOutboundAntiDPI()
	if targetOutbound == nil {
		return nil, E.New("round-robin: no ready outbound for ", destination)
	}
	conn, err := targetOutbound.DialContext(ctx, network, destination)
	if err != nil {
		return nil, err
	}
	return s.interruptGroup.NewConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}

func (s *RoundRobin) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	targetOutbound := s.getOutboundAntiDPI()
	if targetOutbound == nil {
		return nil, E.New("round-robin: no ready outbound for ", destination)
	}
	conn, err := targetOutbound.ListenPacket(ctx, destination)
	if err != nil {
		return nil, err
	}
	return s.interruptGroup.NewPacketConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}

func (s *RoundRobin) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	ctx = interrupt.ContextWithIsExternalConnection(ctx, interrupt.IsExternalConnectionFromContext(ctx))
	selected := s.getOutboundAntiDPI()
	if selected == nil {
		err := E.New("round-robin: no ready outbound")
		conn.Close()
		if onClose != nil {
			onClose(err)
		}
		return
	}
	if outboundHandler, isHandler := selected.(adapter.ConnectionHandler); isHandler {
		outboundHandler.NewConnection(ctx, conn, metadata, onClose)
	} else {
		s.connection.NewConnection(ctx, selected, conn, metadata, onClose)
	}
}

func (s *RoundRobin) NewPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	ctx = interrupt.ContextWithIsExternalConnection(ctx, interrupt.IsExternalConnectionFromContext(ctx))
	selected := s.getOutboundAntiDPI()
	if selected == nil {
		err := E.New("round-robin: no ready outbound")
		conn.Close()
		if onClose != nil {
			onClose(err)
		}
		return
	}
	if outboundHandler, isHandler := selected.(adapter.PacketConnectionHandler); isHandler {
		outboundHandler.NewPacketConnection(ctx, conn, metadata, onClose)
	} else {
		s.connection.NewPacketConnection(ctx, selected, conn, metadata, onClose)
	}
}

func (s *RoundRobin) Network() []string { return []string{N.NetworkTCP, N.NetworkUDP} }
func (s *RoundRobin) All() []string     { return s.tags }
func (s *RoundRobin) Selected(network string) adapter.Outbound {
	if len(s.tags) == 0 {
		return nil
	}
	return s.getOutboundAntiDPI()
}
func (s *RoundRobin) AttachConnection(closer io.Closer) func() {
	return s.interruptGroup.Add(closer, true)
}
func (s *RoundRobin) Now() string {
	if len(s.tags) == 0 {
		return ""
	}
	idx := s.connectionIndex.Load() % uint64(len(s.tags))
	return s.tags[idx]
}
func (s *RoundRobin) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	loadedOutbounds := make(map[string]adapter.Outbound, len(s.tags))
	for i, tag := range s.tags {
		detour, loaded := s.outbound.Outbound(tag)
		if !loaded {
			return E.New("outbound ", i, " not found: ", tag)
		}
		if detour == nil {
			return E.New("outbound ", i, " is nil: ", tag)
		}
		loadedOutbounds[tag] = detour
	}
	s.outboundsMu.Lock()
	for tag, detour := range loadedOutbounds {
		s.outbounds[tag] = detour
	}
	first := s.outbounds[s.tags[0]]
	s.outboundsMu.Unlock()
	s.selected.Store(first)
	return nil
}
func (s *RoundRobin) SelectOutbound(tag string) bool {
	s.outboundsMu.RLock()
	detour, loaded := s.outbounds[tag]
	s.outboundsMu.RUnlock()
	if !loaded || detour == nil {
		detour = s.resolve(tag)
	}
	if detour == nil {
		return false
	}
	if s.selected.Swap(detour) == detour {
		return true
	}
	s.interruptGroup.Interrupt(s.interruptExternalConnections)
	return true
}
