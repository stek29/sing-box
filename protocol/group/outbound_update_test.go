package group

import (
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/endpoint"
	"github.com/sagernet/sing-box/adapter/outbound"
	"github.com/sagernet/sing-box/common/interrupt"
	"github.com/sagernet/sing-box/common/urltest"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"
)

type syntheticLeaf struct {
	outbound.Adapter
	fail   int
	closed atomic.Int32
	stages []adapter.StartStage
}

func makeLeaf(tag string, fail int) *syntheticLeaf {
	return &syntheticLeaf{Adapter: outbound.NewAdapter(C.TypeVLESS, tag, []string{"tcp", "udp"}, nil), fail: fail}
}

func (l *syntheticLeaf) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	l.stages = append(l.stages, stage)
	if stage == adapter.StartStateInitialize {
		scope.Add(func() error { l.closed.Add(1); return nil })
	}
	if int(stage) == l.fail {
		return os.ErrInvalid
	}
	return nil
}

func (l *syntheticLeaf) DialContext(context.Context, string, M.Socksaddr) (net.Conn, error) {
	return nil, os.ErrInvalid
}
func (l *syntheticLeaf) ListenPacket(context.Context, M.Socksaddr) (net.PacketConn, error) {
	return nil, os.ErrInvalid
}

type updateFixture struct {
	manager  *outbound.Manager
	scope    *adapter.Scope
	a, b     *Selector
	original *syntheticLeaf
}

func newUpdateFixture(t *testing.T) *updateFixture {
	t.Helper()
	reg := outbound.NewRegistry()
	RegisterSelector(reg)
	outbound.Register(reg, C.TypeVLESS, func(_ context.Context, _ adapter.Router, _ log.ContextLogger, tag string, _ struct{}) (adapter.Outbound, error) {
		return makeLeaf(tag, -1), nil
	})
	manager := outbound.NewManager(reg, endpoint.NewManager(nil), "a")
	ctx := service.ContextWith[adapter.OutboundManager](context.Background(), manager)
	logger := log.NewNOPFactory().Logger()
	scope := adapter.NewScope(ctx, logger)
	manager.OwnUpdateableLeaves(nil)
	create := func(tag, kind string, opts any) {
		t.Helper()
		if err := manager.Create(ctx, nil, logger, tag, kind, opts); err != nil {
			t.Fatal(err)
		}
	}
	for _, tag := range []string{"a", "b"} {
		create(tag, C.TypeSelector, &option.SelectorOutboundOptions{Outbounds: []string{"shared", "spare"}})
	}
	for _, tag := range []string{"shared", "spare"} {
		create(tag, C.TypeVLESS, nil)
	}
	for _, stage := range adapter.ListStartStages {
		if err := manager.Start(stage, scope); err != nil {
			t.Fatal(err)
		}
	}
	manager.EnableUpdates()
	t.Cleanup(func() {
		if err := manager.CloseWith(scope); err != nil {
			t.Error(err)
		}
	})
	a, _ := manager.Outbound("a")
	b, _ := manager.Outbound("b")
	l, _ := manager.Outbound("shared")
	return &updateFixture{manager, scope, a.(*Selector), b.(*Selector), l.(*syntheticLeaf)}
}

func replacementDelta() outbound.OutboundDelta {
	return outbound.OutboundDelta{Put: []option.Outbound{{Type: C.TypeVLESS, Tag: "shared"}}, Order: []string{"a", "b", "shared", "spare"}, Members: map[string][]string{"a": {"shared", "spare"}, "b": {"shared", "spare"}}}
}

func (f *updateFixture) stage(ctx context.Context, d outbound.OutboundDelta, fail int) (*outbound.PreparedUpdate, *syntheticLeaf, error) {
	var leaf *syntheticLeaf
	u, err := f.manager.PrepareUpdate(ctx, d, func(ctx context.Context, o option.Outbound) (adapter.Outbound, error) {
		leaf = makeLeaf(o.Tag, fail)
		return leaf, nil
	})
	return u, leaf, err
}

func TestUpdateRebindAndDrain(t *testing.T) {
	f := newUpdateFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	oldView := f.manager.SelectorGraph().Selector("a")
	oldOrder := f.manager.Outbounds()
	u, fresh, err := f.stage(ctx, replacementDelta(), -1)
	if err != nil {
		t.Fatal(err)
	}
	staged := u.StagedOutbounds()
	staged[0] = nil
	if u.StagedOutbounds()[0] != fresh || !slices.Equal(fresh.stages, adapter.ListStartStages) {
		t.Fatal("incomplete staging")
	}
	if f.a.Selected("") != f.original || f.b.Selected("") != f.original {
		t.Fatal("staging became visible")
	}
	retired, err := u.Publish()
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	current, _ := f.manager.Outbound("shared")
	if current != fresh || f.a.Selected("") != fresh || f.b.Selected("") != fresh || oldView.Selected() != f.original || oldOrder[2] != f.original {
		t.Fatal("incoherent publication")
	}
	if f.original.closed.Load() != 0 {
		t.Fatal("retired prematurely")
	}
	if err := u.Abort(); err != nil {
		t.Fatal(err)
	}
	if err := retired.Close(); err != nil {
		t.Fatal(err)
	}
	if err := retired.Close(); err != nil {
		t.Fatal(err)
	}
	if fresh.closed.Load() != 0 || f.original.closed.Load() != 1 {
		t.Fatal("wrong ownership after drain")
	}

	d := replacementDelta()
	d.Remove = []string{"shared"}
	d.Put[0].Tag = "new"
	d.Order[2] = "new"
	d.Members["a"] = []string{"spare", "new"}
	d.Members["b"] = []string{"new"}
	u, added, err := f.stage(context.Background(), d, -1)
	if err != nil {
		t.Fatal(err)
	}
	retired, err = u.Publish()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := f.manager.Outbound("shared"); ok || f.b.Selected("") != added || f.a.Selected("").Tag() != "spare" || !slices.Equal(f.a.Dependencies(), d.Members["a"]) {
		t.Fatal("remove/add graph incomplete")
	}
	d.Members["a"][0] = "bad"
	if f.a.All()[0] != "spare" {
		t.Fatal("caller mutated published membership")
	}
	if err := f.manager.CloseWith(f.scope); err != nil {
		t.Fatal(err)
	}
	if err := retired.Close(); err != nil {
		t.Fatal(err)
	}
	if added.closed.Load() != 1 || fresh.closed.Load() != 1 {
		t.Fatal("shutdown lost or double-released a leaf")
	}
}

func TestUpdateRejectAndAbort(t *testing.T) {
	f := newUpdateFixture(t)
	for _, stage := range adapter.ListStartStages {
		_, leaf, err := f.stage(context.Background(), replacementDelta(), int(stage))
		if err == nil || leaf.closed.Load() != 1 || f.a.Selected("") != f.original {
			t.Fatalf("stage %v did not roll back", stage)
		}
	}
	for _, change := range []func(*outbound.OutboundDelta){
		func(d *outbound.OutboundDelta) { delete(d.Members, "b") },
		func(d *outbound.OutboundDelta) { d.Members["b"] = []string{"absent"} },
		func(d *outbound.OutboundDelta) { d.Members["b"] = []string{"shared", "shared"} },
		func(d *outbound.OutboundDelta) { d.Members["a"] = []string{"b"}; d.Members["b"] = []string{"a"} },
		func(d *outbound.OutboundDelta) { d.Order = d.Order[:3] },
	} {
		d := replacementDelta()
		change(&d)
		_, leaf, err := f.stage(context.Background(), d, -1)
		if err == nil || leaf.closed.Load() != 1 || f.a.Selected("") != f.original {
			t.Fatal("accepted invalid delta")
		}
	}
	for _, mode := range []string{"manual", "cancel", "stale", "close"} {
		ctx, cancel := context.WithCancel(context.Background())
		u, leaf, err := f.stage(ctx, replacementDelta(), -1)
		if err != nil {
			t.Fatal(err)
		}
		switch mode {
		case "manual":
			if !f.a.SelectOutbound("spare") {
				t.Fatal("selection failed")
			}
		case "cancel":
			cancel()
		case "stale":
			other, _, err := f.stage(context.Background(), replacementDelta(), -1)
			if err != nil {
				t.Fatal(err)
			}
			retired, err := other.Publish()
			if err != nil {
				t.Fatal(err)
			}
			if err = retired.Close(); err != nil {
				t.Fatal(err)
			}
		case "close":
			if err := f.manager.CloseWith(f.scope); err != nil {
				t.Fatal(err)
			}
		}
		_, err = u.Publish()
		cancel()
		if err == nil || mode == "cancel" && !errors.Is(err, context.Canceled) {
			t.Fatalf("expected %s rejection: %v", mode, err)
		}
		if err := u.Abort(); err != nil {
			t.Fatal(err)
		}
		if err := u.Abort(); err != nil || leaf.closed.Load() != 1 {
			t.Fatal("abort cleanup", err)
		}
	}
}

func TestURLTestConcurrentSelection(t *testing.T) {
	a, b := makeLeaf("a", -1), makeLeaf("b", -1)
	history := urltest.NewHistoryStorage()
	g := &URLTestGroup{outbounds: []adapter.Outbound{a, b}, history: history, interruptGroup: interrupt.NewGroup()}
	u := &URLTest{group: g, logger: log.NewNOPFactory().Logger()}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 200 {
			history.StoreURLTestHistory("a", &adapter.URLTestHistory{Delay: uint16(1 + (i%2)*100)})
			history.StoreURLTestHistory("b", &adapter.URLTestHistory{Delay: 20})
			u.PerformUpdateCheck()
		}
	})
	for range 3 {
		wg.Go(func() {
			for range 200 {
				u.Selected("tcp")
				u.References()
				g.Select("udp")
				_, _ = u.DialContext(context.Background(), "tcp", M.Socksaddr{})
				_, _ = u.ListenPacket(context.Background(), M.Socksaddr{})
			}
		})
	}
	wg.Wait()
}

type blockedLeaf struct {
	*syntheticLeaf
	started chan struct{}
}

func (l *blockedLeaf) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage == adapter.StartStateStart {
		close(l.started)
		<-scope.Context().Done()
		return scope.Context().Err()
	}
	return l.syntheticLeaf.Start(stage, scope)
}

func TestCloseCancelsBlockedUpdate(t *testing.T) {
	f := newUpdateFixture(t)
	leaf := &blockedLeaf{makeLeaf("shared", -1), make(chan struct{})}
	prepared := make(chan error, 1)
	go func() {
		_, err := f.manager.PrepareUpdate(context.Background(), replacementDelta(), func(context.Context, option.Outbound) (adapter.Outbound, error) { return leaf, nil })
		prepared <- err
	}()
	<-leaf.started
	done := make(chan error, 1)
	go func() { done <- f.manager.CloseWith(f.scope) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		f.scope.Cancel()
		t.Fatal("shutdown waited for staging before canceling its lifetime")
	}
	if err := <-prepared; !errors.Is(err, context.Canceled) || leaf.closed.Load() != 1 {
		t.Fatal("blocked staging cleanup", err)
	}
}

func TestUpdateReadersSeeSingleGeneration(t *testing.T) {
	f := newUpdateFixture(t)
	done := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				first := f.a.Selected("tcp")
				second := f.b.Selected("udp")
				indexed, _ := f.manager.Outbound("shared")
				// Each put creates a fresh object, so equal bookends rule
				// out a publication between these three independent loads.
				if first == f.a.Selected("tcp") && (second != first || indexed != first) {
					t.Error("selector/index generations diverged")
					return
				}
				f.a.All()
				f.a.Network()
				f.b.Dependencies()
				f.b.References()
				_, _ = f.a.DialContext(context.Background(), "tcp", M.Socksaddr{})
				_, _ = f.b.ListenPacket(context.Background(), M.Socksaddr{})
			}
		})
	}
	defer func() { close(done); readers.Wait() }()
	for range 80 {
		u, _, err := f.stage(context.Background(), replacementDelta(), -1)
		if err != nil {
			t.Fatal(err)
		}
		old, err := u.Publish()
		if err != nil {
			t.Fatal(err)
		}
		if err := old.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSelectorColdCachePrecedence(t *testing.T) {
	f := newUpdateFixture(t)
	lookup := f.manager.Outbound
	members := []string{"shared", "spare"}
	v, err := outbound.NewSelectorView(members, lookup, "", "spare", "obsolete")
	if err != nil || v.Selected().Tag() != "spare" {
		t.Fatal("cold cache selection", err)
	}
	if _, err := outbound.NewSelectorView(members, lookup, "shared", "spare", "obsolete"); err == nil {
		t.Fatal("hot update accepted missing default")
	}
}
