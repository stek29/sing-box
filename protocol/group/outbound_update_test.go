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
	if err := manager.Initialize(nil); err != nil {
		t.Fatal(err)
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
	var interrupted atomic.Bool
	f.a.interruptExternalConnections = true
	defer f.a.AttachConnection(interruptRecorder{&interrupted})()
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
	if interrupted.Load() {
		t.Fatal("same-tag replacement interrupted an existing connection")
	}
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

func TestURLTestCloseBeforeFirstTouch(t *testing.T) {
	g := &URLTestGroup{close: make(chan struct{})}
	g.started.Store(true)
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-g.close:
	default:
		t.Fatal("closing an idle group did not notify its workers")
	}
	g.Touch()
	if g.ticker != nil {
		t.Fatal("closed group restarted its ticker")
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestURLTestFallbackPublishesPairedSelection(t *testing.T) {
	a, b := makeLeaf("a", -1), makeLeaf("b", -1)
	g := &URLTestGroup{outbounds: []adapter.Outbound{a, b}, history: urltest.NewHistoryStorage(), interruptGroup: interrupt.NewGroup()}
	g.selection.Store(urlSelection{tcp: b, udp: b})
	if !g.performUpdateCheck() {
		t.Fatal("missing history did not select the fallback")
	}
	selection := g.selection.Load()
	if selection.tcp != a || selection.udp != a {
		t.Fatal("fallback did not publish both network selections")
	}
	u := &URLTest{group: g}
	references, idle := u.References()
	if !slices.Equal(references, []string{"a"}) || len(idle) != 0 {
		t.Fatalf("unexpected fallback references: %v, %v", references, idle)
	}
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

type blockingSelectionCache struct {
	adapter.CacheFile
	entered, proceed chan struct{}
}

func (*blockingSelectionCache) LoadSelected(string) string { return "" }

func (c *blockingSelectionCache) StoreSelected(group, _ string) error {
	if group == "a" {
		close(c.entered)
		<-c.proceed
	}
	return nil
}

type interruptRecorder struct{ interrupted *atomic.Bool }

func (r interruptRecorder) Close() error {
	r.interrupted.Store(true)
	return nil
}

func TestSelectionDoesNotInterruptNewConnections(t *testing.T) {
	for _, hot := range []bool{false, true} {
		name := "manual"
		if hot {
			name = "hot"
		}
		t.Run(name, func(t *testing.T) {
			f := newUpdateFixture(t)
			cache := &blockingSelectionCache{entered: make(chan struct{}), proceed: make(chan struct{})}
			f.a.ctx = service.ContextWith[adapter.CacheFile](service.ExtendContext(f.a.ctx), cache)
			f.a.interruptExternalConnections = true
			var oldInterrupted, newInterrupted atomic.Bool
			defer f.a.AttachConnection(interruptRecorder{&oldInterrupted})()
			var selectOutbound func() error
			var expected adapter.Outbound
			if hot {
				u, fresh, err := f.stage(context.Background(), outbound.OutboundDelta{
					Put: []option.Outbound{{Type: C.TypeVLESS, Tag: "fresh"}}, Remove: []string{"shared"},
					Order:   []string{"a", "b", "fresh", "spare"},
					Members: map[string][]string{"a": {"fresh", "spare"}, "b": {"spare"}},
				}, -1)
				if err != nil {
					t.Fatal(err)
				}
				defer u.Abort()
				expected = fresh
				selectOutbound = func() error {
					retired, err := u.Publish()
					if err != nil {
						return err
					}
					return retired.Close()
				}
			} else {
				expected, _ = f.manager.Outbound("spare")
				selectOutbound = func() error {
					if !f.a.SelectOutbound("spare") {
						return errors.New("manual selection rejected")
					}
					return nil
				}
			}
			done := make(chan error, 1)
			go func() { done <- selectOutbound() }()
			select {
			case <-cache.entered:
			case err := <-done:
				close(cache.proceed)
				t.Fatal("selection finished before writing the cache", err)
			case <-time.After(2 * time.Second):
				close(cache.proceed)
				t.Fatal("selection did not reach the cache write")
			}
			selected := f.a.Selected("tcp")
			defer f.a.AttachConnection(interruptRecorder{&newInterrupted})()
			close(cache.proceed)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if selected != expected {
				t.Fatal("cache write started before the new selection was visible")
			}
			if !oldInterrupted.Load() || newInterrupted.Load() {
				t.Fatal("selection must interrupt old connections and preserve new ones")
			}
		})
	}
}

type blockingInterruptCloser struct{ entered, proceed chan struct{} }

func (c blockingInterruptCloser) Close() error {
	close(c.entered)
	<-c.proceed
	return nil
}

func TestHotSelectionPublishesAndUnlocksBeforeClosing(t *testing.T) {
	f := newUpdateFixture(t)
	f.a.interruptExternalConnections = true
	blocker := blockingInterruptCloser{entered: make(chan struct{}), proceed: make(chan struct{})}
	release := sync.OnceFunc(func() { close(blocker.proceed) })
	defer f.a.AttachConnection(blocker)()
	var externalInterrupted, internalInterrupted atomic.Bool
	defer f.b.AttachConnection(interruptRecorder{&externalInterrupted})()
	defer f.b.interruptGroup.Add(interruptRecorder{&internalInterrupted}, false)()
	u, fresh, err := f.stage(context.Background(), outbound.OutboundDelta{
		Put: []option.Outbound{{Type: C.TypeVLESS, Tag: "fresh"}}, Remove: []string{"shared"},
		Order:   []string{"a", "b", "fresh", "spare"},
		Members: map[string][]string{"a": {"fresh", "spare"}, "b": {"spare"}},
	}, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Abort()
	defer release()
	done := make(chan error, 1)
	go func() {
		retired, err := u.Publish()
		if err == nil {
			err = retired.Close()
		}
		done <- err
	}()
	select {
	case <-blocker.entered:
	case err := <-done:
		t.Fatal("publication finished without interrupting the old connection", err)
	case <-time.After(2 * time.Second):
		t.Fatal("publication did not reach the blocked close")
	}
	spare, _ := f.manager.Outbound("spare")
	if f.a.Selected("tcp") != fresh || f.b.Selected("tcp") != spare {
		t.Fatal("old connection started closing before both new selections were visible")
	}
	var newInterrupted atomic.Bool
	attached := make(chan func(), 1)
	go func() {
		removeA := f.a.AttachConnection(interruptRecorder{&newInterrupted})
		removeB := f.b.interruptGroup.Add(interruptRecorder{&newInterrupted}, false)
		attached <- func() { removeA(); removeB() }
	}()
	select {
	case remove := <-attached:
		defer remove()
	case <-time.After(2 * time.Second):
		t.Fatal("a selector held its registration lock while closing an old connection")
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if newInterrupted.Load() || externalInterrupted.Load() || !internalInterrupted.Load() {
		t.Fatal("interruption closed a new or exempt connection or missed an eligible old connection")
	}
}

func TestManualSelectionPublishesBeforeClosing(t *testing.T) {
	f := newUpdateFixture(t)
	f.a.interruptExternalConnections = true
	blocker := blockingInterruptCloser{entered: make(chan struct{}), proceed: make(chan struct{})}
	defer f.a.AttachConnection(blocker)()
	done := make(chan bool, 1)
	go func() { done <- f.a.SelectOutbound("spare") }()
	select {
	case <-blocker.entered:
	case <-time.After(2 * time.Second):
		close(blocker.proceed)
		t.Fatal("selection did not reach the blocked close")
	}
	chosen := f.a.Selected("tcp").Tag()
	close(blocker.proceed)
	if !<-done || chosen != "spare" {
		t.Fatal("manual selection did not publish before closing the old connection")
	}
}
