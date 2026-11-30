package box

import (
	"context"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/option"
)

type OutboundDelta = outbound.OutboundDelta
type PreparedUpdate = outbound.PreparedUpdate
type RetiredLeaves = outbound.RetiredLeaves

// PrepareOutboundUpdate stages a classifier-approved delta on a running box.
// Abort a discarded transaction; after Publish, close the retired scopes once
// the embedder's drain period ends. Plain established streams can outlive them.
func (s *Box) PrepareOutboundUpdate(ctx context.Context, delta OutboundDelta) (*PreparedUpdate, error) {
	return s.outbound.PrepareUpdate(ctx, delta, func(lifetime context.Context, opt option.Outbound) (adapter.Outbound, error) {
		lifetime = adapter.WithContext(lifetime, &adapter.InboundContext{Outbound: opt.Tag})
		logger := s.logFactory.NewLogger("outbound/" + opt.Type + "[" + opt.Tag + "]")
		return s.outboundRegistry.CreateOutbound(lifetime, s.router, logger, opt.Tag, opt.Type, opt.Options)
	})
}
