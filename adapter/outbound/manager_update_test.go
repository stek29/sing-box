package outbound

import (
	"context"
	"net"
	"os"
	"slices"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/endpoint"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
)

type orderedLeaf struct {
	Adapter
	events *[]string
	closed int
}

func (l *orderedLeaf) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	*l.events = append(*l.events, l.Tag())
	if stage == adapter.StartStateInitialize {
		scope.Add(func() error { l.closed++; return nil })
	}
	return nil
}

func (*orderedLeaf) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, os.ErrInvalid
}

func (*orderedLeaf) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

func TestUpdateableLeavesUseDependencyOrderAtEveryStage(t *testing.T) {
	var events []string
	dependency := &orderedLeaf{Adapter: NewAdapter(C.TypeVLESS, "dependency", nil, nil), events: &events}
	dependent := &orderedLeaf{Adapter: NewAdapter(C.TypeVLESS, "dependent", nil, []string{"dependency"}), events: &events}
	m := NewManager(nil, endpoint.NewManager(nil), "dependent")
	m.outbounds = []adapter.Outbound{dependent, dependency}
	m.outboundByTag = map[string]adapter.Outbound{"dependent": dependent, "dependency": dependency}
	m.defaultOutbound = dependent
	m.OwnUpdateableLeaves(nil)
	if err := m.Initialize(nil); err != nil {
		t.Fatal(err)
	}
	scope := adapter.NewScope(context.Background(), log.NewNOPFactory().Logger())
	for _, stage := range adapter.ListStartStages {
		events = nil
		if err := m.Start(stage, scope); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(events, []string{"dependency", "dependent"}) {
			t.Fatalf("stage %v lifecycle order: %v", stage, events)
		}
	}
	if m.sortedOutbounds != nil {
		t.Fatal("startup order retains leaves after startup")
	}
	if len(m.owners) != 2 {
		t.Fatal("mutable leaves lost their independent ownership")
	}
	if err := m.CloseWith(scope); err != nil {
		t.Fatal(err)
	}
	if dependency.closed != 1 || dependent.closed != 1 {
		t.Fatalf("unexpected cleanup counts: %d, %d", dependency.closed, dependent.closed)
	}
}

func TestInitializeRejectsMissingDependencyBeforeStart(t *testing.T) {
	var events []string
	leaf := &orderedLeaf{Adapter: NewAdapter(C.TypeVLESS, "leaf", nil, []string{"missing"}), events: &events}
	m := NewManager(nil, endpoint.NewManager(nil), "leaf")
	m.outbounds = []adapter.Outbound{leaf}
	m.outboundByTag = map[string]adapter.Outbound{"leaf": leaf}
	m.defaultOutbound = leaf
	if err := m.Initialize(nil); err == nil {
		t.Fatal("missing dependency accepted during construction")
	}
	if len(events) != 0 {
		t.Fatal("validation started a leaf")
	}
}
