package outbound

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"sync"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
)

// OutboundDelta describes a previously validated full-config difference.
// The embedder checks external references, provider ownership and routing.
type OutboundDelta struct {
	Put     []option.Outbound
	Remove  []string
	Order   []string
	Members map[string][]string
}

type leafScope struct {
	scope *adapter.Scope
	close func() error
}

func (m *Manager) ownLeaf() *leafScope {
	scope, closeLeaf := m.scope.Own()
	return &leafScope{scope, closeLeaf}
}

func mutableLeaf(kind string) bool {
	switch kind {
	case C.TypeVLESS, C.TypeVMess, C.TypeTrojan, C.TypeShadowsocks, C.TypeHysteria2:
		return true
	}
	return false
}

func (m *Manager) startOutbound(scope *adapter.Scope, o adapter.Outbound, name string, lifecycle adapter.Lifecycle, stage adapter.StartStage) error {
	if m.ownLeaves && mutableLeaf(o.Type()) {
		owner := m.owners[o.Tag()]
		if owner == nil {
			owner = m.ownLeaf()
			m.owners[o.Tag()] = owner
		}
		scope = owner.scope
	}
	return scope.Start(name, lifecycle, stage)
}

// OwnUpdateableLeaves opts in during construction, before starting the manager.
func (m *Manager) OwnUpdateableLeaves(notify func()) {
	m.ownLeaves = true
	m.notify = notify
}

func (m *Manager) EnableUpdates() {
	m.updates.Lock()
	defer m.updates.Unlock()
	m.ready = m.ownLeaves
}

func (m *Manager) CloseWith(scope *adapter.Scope) error {
	// A staged constructor or start may be waiting on its box-derived context.
	scope.Cancel()
	m.updates.Lock()
	defer m.updates.Unlock()
	m.ready = false
	m.graph.write.Lock()
	m.graph.closed = true
	m.graph.write.Unlock()
	return scope.Close()
}

type mutableSelector interface {
	adapter.Outbound
	BuildSelectorView([]string, func(string) (adapter.Outbound, bool), string) (*SelectorView, error)
	DetachForInterrupt() (unlock, closeDetached func())
	SelectionChanged(string)
}

type PreparedUpdate struct {
	manager    *Manager
	request    context.Context
	base, next *generation
	staged     []adapter.Outbound
	owners     map[string]*leafScope
	changed    map[string]bool
	retired    []*leafScope
	finished   bool
}

type RetiredLeaves struct {
	close func() error
}

func (r *RetiredLeaves) Close() error { return r.close() }

func closeOwners(owners []*leafScope) error {
	var err error
	for _, owner := range slices.Backward(owners) {
		err = errors.Join(err, owner.close())
	}
	return err
}

func (u *PreparedUpdate) StagedOutbounds() []adapter.Outbound { return slices.Clone(u.staged) }

func (u *PreparedUpdate) Abort() error {
	u.manager.updates.Lock()
	defer u.manager.updates.Unlock()
	if u.finished {
		return nil
	}
	u.finished = true
	return u.closeStaged()
}

func (u *PreparedUpdate) closeStaged() error {
	var err error
	for _, o := range slices.Backward(u.staged) {
		err = errors.Join(err, u.owners[o.Tag()].close())
	}
	return err
}

func (m *Manager) PrepareUpdate(ctx context.Context, d OutboundDelta, build func(context.Context, option.Outbound) (adapter.Outbound, error)) (_ *PreparedUpdate, err error) {
	m.updates.Lock()
	defer m.updates.Unlock()
	if !m.ready || m.scope.Context().Err() != nil {
		return nil, os.ErrClosed
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	base := m.graph.current.Load()
	next := &generation{index: maps.Clone(base.index), selectors: maps.Clone(base.selectors)}
	u := &PreparedUpdate{manager: m, request: ctx, base: base, next: next, owners: map[string]*leafScope{}, changed: map[string]bool{}}
	defer func() {
		if err != nil {
			err = errors.Join(err, u.closeStaged())
		}
	}()
	checkTag := func(tag string) error {
		old := base.index[tag]
		_, endpoint := m.endpoint.Get(tag)
		if tag == "" || u.changed[tag] || endpoint || tag == m.Default().Tag() || old != nil && (!mutableLeaf(old.Type()) || m.owners[tag] == nil) {
			return E.New("ineligible or repeated leaf: ", tag)
		}
		u.changed[tag] = true
		return nil
	}
	for _, tag := range d.Remove {
		if err := checkTag(tag); err != nil {
			return nil, err
		}
		if base.index[tag] == nil {
			return nil, E.New("unknown removed leaf: ", tag)
		}
		delete(next.index, tag)
	}
	for _, opt := range d.Put {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := checkTag(opt.Tag); err != nil {
			return nil, err
		}
		if !mutableLeaf(opt.Type) {
			return nil, E.New("ineligible outbound type: ", opt.Type)
		}
		owner := m.ownLeaf()
		stop := context.AfterFunc(ctx, owner.scope.Cancel)
		defer stop()
		o, err := build(owner.scope.Context(), opt)
		if err != nil {
			return nil, errors.Join(err, owner.close())
		}
		if o == nil || o.Tag() != opt.Tag || o.Type() != opt.Type {
			return nil, errors.Join(os.ErrInvalid, owner.close())
		}
		u.staged = append(u.staged, o)
		u.owners[opt.Tag] = owner
		next.index[opt.Tag] = o
		// Initialize immediately so constructor resources have registered their
		// cleanup even if a later constructor or graph validation fails.
		if err := u.start(o, adapter.StartStateInitialize); err != nil {
			return nil, err
		}
	}
	for _, o := range base.order {
		if u.changed[o.Tag()] {
			u.retired = append(u.retired, m.owners[o.Tag()])
		}
	}
	if len(d.Order) != len(next.index) {
		return nil, E.New("incomplete outbound order")
	}
	seen := map[string]bool{}
	for _, tag := range d.Order {
		if seen[tag] || next.index[tag] == nil {
			return nil, E.New("invalid outbound order: ", tag)
		}
		seen[tag] = true
		next.order = append(next.order, next.index[tag])
	}
	if m.defaultTag == "" && (len(next.order) == 0 || next.order[0] != m.Default()) {
		return nil, E.New("implicit default would change")
	}
	lookup := func(tag string) (adapter.Outbound, bool) {
		if o := next.index[tag]; o != nil {
			return o, true
		}
		return m.endpoint.Get(tag)
	}
	for tag, tags := range d.Members {
		selector, ok := next.index[tag].(mutableSelector)
		previous := base.selectors[tag]
		if !ok || selector.Type() != C.TypeSelector || previous == nil {
			return nil, E.New("unavailable selector: ", tag)
		}
		view, err := selector.BuildSelectorView(tags, lookup, previous.selected.Tag())
		if err != nil {
			return nil, err
		}
		next.selectors[tag] = view
	}
	if err := m.validateGraph(u, d); err != nil {
		return nil, err
	}
	for _, stage := range adapter.ListStartStages[1:] {
		for _, o := range u.staged {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := u.start(o, stage); err != nil {
				return nil, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := m.scope.Context().Err(); err != nil {
		return nil, err
	}
	return u, nil
}

func (u *PreparedUpdate) start(o adapter.Outbound, stage adapter.StartStage) error {
	lifecycle, ok := o.(adapter.Lifecycle)
	if !ok {
		return E.New("leaf has no managed lifecycle: ", o.Tag())
	}
	// Initialize even if the request was canceled inside the constructor: the
	// allowed protocols register the constructor resources during this stage.
	scope := u.owners[o.Tag()].scope
	if stage != adapter.StartStateInitialize && scope.Context().Err() != nil {
		return scope.Context().Err()
	}
	if err := lifecycle.Start(stage, scope); err != nil {
		return E.Cause(err, stage, " staged outbound ", o.Tag())
	}
	return nil
}

// Changing a referenced object requires every direct consumer to rebind.
// Stable endpoints may be selector members or depend on a stable selector.
func (m *Manager) validateGraph(u *PreparedUpdate, d OutboundDelta) error {
	deps := map[string][]string{}
	add := func(o adapter.Outbound) error {
		tags := o.Dependencies()
		if view := u.next.selectors[o.Tag()]; view != nil {
			tags = view.tags
		}
		_, rebound := d.Members[o.Tag()]
		for _, tag := range tags {
			if u.changed[tag] && !rebound {
				return E.New("cached leaf reference in ", o.Tag())
			}
		}
		deps[o.Tag()] = tags
		return nil
	}
	for _, o := range u.next.order {
		if err := add(o); err != nil {
			return err
		}
	}
	for _, o := range m.endpoint.Endpoints() {
		if err := add(o); err != nil {
			return err
		}
	}
	visiting := map[string]bool{}
	done := map[string]bool{}
	var visit func(string) bool
	visit = func(tag string) bool {
		if done[tag] {
			return true
		}
		edges, found := deps[tag]
		if !found || visiting[tag] {
			return false
		}
		visiting[tag] = true
		for _, dep := range edges {
			if !visit(dep) {
				return false
			}
		}
		done[tag] = true
		return true
	}
	for tag := range deps {
		if !visit(tag) {
			return E.New("invalid outbound dependency graph at ", tag)
		}
	}
	return nil
}

func (u *PreparedUpdate) Publish() (*RetiredLeaves, error) {
	m := u.manager
	m.updates.Lock()
	defer m.updates.Unlock()
	m.graph.write.Lock()
	defer m.graph.write.Unlock()
	if u.finished || m.graph.closed || !m.ready || m.scope.Context().Err() != nil {
		return nil, os.ErrClosed
	}
	if err := u.request.Err(); err != nil {
		return nil, err
	}
	if m.graph.current.Load() != u.base {
		return nil, E.New("stale outbound update")
	}
	for tag := range u.changed {
		delete(m.owners, tag)
	}
	maps.Copy(m.owners, u.owners)
	type selectionChange struct {
		selector              mutableSelector
		member                string
		unlock, closeDetached func()
	}
	var changes []selectionChange
	// Hold every affected registration lock until the new selection is visible.
	for tag, view := range u.next.selectors {
		if view.selected.Tag() != u.base.selectors[tag].selected.Tag() {
			selector := u.next.index[tag].(mutableSelector)
			unlock, closeDetached := selector.DetachForInterrupt()
			changes = append(changes, selectionChange{selector, view.selected.Tag(), unlock, closeDetached})
		}
	}
	m.graph.current.Store(u.next)
	u.finished = true
	for _, change := range changes {
		change.unlock()
	}
	for _, change := range changes {
		change.closeDetached()
		change.selector.SelectionChanged(change.member)
	}
	if m.notify != nil {
		m.notify()
	}
	retired := u.retired
	return &RetiredLeaves{close: sync.OnceValue(func() error {
		m.updates.Lock()
		defer m.updates.Unlock()
		return closeOwners(retired)
	})}, nil
}
