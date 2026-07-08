package group
import (
        "context"
        "net"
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
}
func NewRoundRobin(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.SelectorOutboundOptions) (adapter.Outbound, error) {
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
        }
        if len(outbound.tags) == 0 {
                return nil, E.New("missing tags")
        }
        return outbound, nil
}
func (s *RoundRobin) getNextRoundOutbound() adapter.Outbound {
        if len(s.tags) == 0 {
                return nil
        }
        currentIdx := atomic.AddUint64(&s.connectionIndex, 1) % uint64(len(s.tags))
        targetTag := s.tags[currentIdx]
        return s.outbounds[targetTag]
}
func (s *RoundRobin) Network() []string {
        return []string{N.NetworkTCP, N.NetworkUDP}
}
func (s *RoundRobin) Start() error {
        for i, tag := range s.tags {
                detour, loaded := s.outbound.Outbound(tag)
                if !loaded {
                        return E.New("outbound ", i, " not found: ", tag)
                }
                s.outbounds[tag] = detour
        }
        if s.defaultTag != "" {
                detour, loaded := s.outbounds[s.defaultTag]
                if !loaded {
                        return E.New("default outbound not found: ", s.defaultTag)
                }
                s.selected.Store(detour)
                return nil
        }
        s.selected.Store(s.outbounds[s.tags[0]])
        return nil
}
func (s *RoundRobin) Now() string {
        idx := atomic.LoadUint64(&s.connectionIndex) % uint64(len(s.tags))
        return s.tags[idx]
}
func (s *RoundRobin) All() []string {
        return s.tags
}
func (s *RoundRobin) SelectOutbound(tag string) bool {
        detour, loaded := s.outbounds[tag]
        if !loaded {
                return false
        }
        if s.selected.Swap(detour) == detour {
                return true
        }
        s.interruptGroup.Interrupt(s.interruptExternalConnections)
        return true
}
func (s *RoundRobin) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
        targetOutbound := s.getNextRoundOutbound()
        conn, err := targetOutbound.DialContext(ctx, network, destination)
        if err != nil {
                return nil, err
        }
        return s.interruptGroup.NewConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}
func (s *RoundRobin) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {        targetOutbound := s.getNextRoundOutbound()
        conn, err := targetOutbound.ListenPacket(ctx, destination)
        if err != nil {
                return nil, err
        }
        return s.interruptGroup.NewPacketConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}
func (s *RoundRobin) NewConnectionEx(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
        ctx = interrupt.ContextWithIsExternalConnection(ctx)
        selected := s.getNextRoundOutbound()
        if outboundHandler, isHandler := selected.(adapter.ConnectionHandlerEx); isHandler {
                outboundHandler.NewConnectionEx(ctx, conn, metadata, onClose)
        } else {
                s.connection.NewConnection(ctx, selected, conn, metadata, onClose)
        }
}
func (s *RoundRobin) NewPacketConnectionEx(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
        ctx = interrupt.ContextWithIsExternalConnection(ctx)
        selected := s.getNextRoundOutbound()
        if outboundHandler, isHandler := selected.(adapter.PacketConnectionHandlerEx); isHandler {
                outboundHandler.NewPacketConnectionEx(ctx, conn, metadata, onClose)
        } else {
                s.connection.NewPacketConnection(ctx, selected, conn, metadata, onClose)
        }
}
func (s *RoundRobin) NewDirectRouteConnection(metadata adapter.InboundContext, routeContext tun.DirectRouteContext, timeout time.Duration) (tun.DirectRouteDestination, error) {
        selected := s.getNextRoundOutbound()
        if !common.Contains(selected.Network(), metadata.Network) {
                return nil, E.New(metadata.Network, " is not supported by outbound: ", selected.Tag())
        }
        return selected.(adapter.DirectRouteOutbound).NewDirectRouteConnection(metadata, routeContext, timeout)
}