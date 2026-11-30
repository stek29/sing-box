package group

import (
	"context"
	"io"
	"net"
	"slices"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/service"
)

func RegisterSelector(registry *outbound.Registry) {
	outbound.Register[option.SelectorOutboundOptions](registry, C.TypeSelector, NewSelector)
}

var (
	_ adapter.OutboundGroup = (*Selector)(nil)
	_ adapter.Referrer      = (*Selector)(nil)
)

type Selector struct {
	outbound.Adapter
	ctx                          context.Context
	outbound                     adapter.OutboundManager
	logger                       logger.ContextLogger
	tags                         []string
	defaultTag                   string
	graph                        *outbound.Graph
	history                      *urltest.HistoryStorage
	interruptGroup               *interrupt.Group
	interruptExternalConnections bool
}

func NewSelector(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.SelectorOutboundOptions) (adapter.Outbound, error) {
	s := &Selector{
		Adapter:                      outbound.NewAdapter(C.TypeSelector, tag, nil, nil),
		ctx:                          ctx,
		outbound:                     service.FromContext[adapter.OutboundManager](ctx),
		logger:                       logger,
		tags:                         slices.Clone(options.Outbounds),
		defaultTag:                   options.Default,
		history:                      service.PtrFromContext[urltest.HistoryStorage](ctx),
		interruptGroup:               interrupt.NewGroup(),
		interruptExternalConnections: options.InterruptExistConnections,
	}
	if manager, ok := s.outbound.(interface{ SelectorGraph() *outbound.Graph }); ok {
		s.graph = manager.SelectorGraph()
	} else {
		s.graph = new(outbound.Graph)
	}
	if len(s.tags) == 0 {
		return nil, E.New("missing tags")
	}
	for i, tag := range s.tags {
		if slices.Contains(s.tags[:i], tag) {
			return nil, E.New("duplicate tag: ", tag)
		}
	}
	return s, nil
}

func (s *Selector) Network() []string {
	selected := s.Selected("")
	if selected == nil {
		return []string{N.NetworkTCP, N.NetworkUDP}
	}
	return selected.Network()
}

func (s *Selector) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	view, err := s.BuildSelectorView(s.tags, s.outbound.Outbound, "")
	if err != nil {
		return err
	}
	return s.graph.StartSelector(s.Tag(), view)
}

func (s *Selector) BuildSelectorView(tags []string, lookup func(string) (adapter.Outbound, bool), previous string) (*outbound.SelectorView, error) {
	var cached string
	if s.Tag() != "" {
		if cache := service.FromContext[adapter.CacheFile](s.ctx); cache != nil {
			cached = cache.LoadSelected(s.Tag())
		}
	}
	return outbound.NewSelectorView(tags, lookup, previous, cached, s.defaultTag)
}

func (s *Selector) All() []string {
	if view := s.graph.Selector(s.Tag()); view != nil {
		return view.Tags()
	}
	return slices.Clone(s.tags)
}

func (s *Selector) Dependencies() []string { return s.All() }

func (s *Selector) Selected(network string) adapter.Outbound {
	if view := s.graph.Selector(s.Tag()); view != nil {
		return view.Selected()
	}
	return nil
}

func (s *Selector) AttachConnection(closer io.Closer) func() {
	return s.interruptGroup.Add(closer, true)
}

func (s *Selector) References() ([]string, []string) {
	selected := s.Selected("")
	if selected == nil {
		return slices.Clone(s.tags[:1]), nil
	}
	return []string{selected.Tag()}, nil
}

func (s *Selector) SelectOutbound(tag string) bool {
	return s.graph.Select(s.Tag(), tag, s.DetachForInterrupt, s.SelectionChanged)
}

func (s *Selector) DetachForInterrupt() (unlock, closeDetached func()) {
	return s.interruptGroup.DetachForInterrupt(s.interruptExternalConnections)
}

func (s *Selector) SelectionChanged(tag string) {
	if s.Tag() != "" {
		cacheFile := service.FromContext[adapter.CacheFile](s.ctx)
		if cacheFile != nil {
			err := cacheFile.StoreSelected(s.Tag(), tag)
			if err != nil {
				s.logger.Error("store selected: ", err)
			}
		}
	}
	if s.history != nil {
		s.history.NotifyUpdated()
	}
}

func (s *Selector) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	conn, err := s.Selected("").DialContext(ctx, network, destination)
	if err != nil {
		return nil, err
	}
	return s.interruptGroup.NewConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}

func (s *Selector) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	conn, err := s.Selected("").ListenPacket(ctx, destination)
	if err != nil {
		return nil, err
	}
	return s.interruptGroup.NewPacketConn(conn, interrupt.IsExternalConnectionFromContext(ctx)), nil
}

func RealTag(detour adapter.Outbound, network string) string {
	for {
		group, isGroup := detour.(adapter.OutboundGroup)
		if !isGroup {
			return detour.Tag()
		}
		detour = group.Selected(network)
		if detour == nil {
			return ""
		}
	}
}
