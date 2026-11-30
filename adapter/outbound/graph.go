package outbound

import (
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/sagernet/sing-box/adapter"
	E "github.com/sagernet/sing/common/exceptions"
)

// Graph publishes the outbound index and selector decisions at one boundary.
type Graph struct {
	write   sync.Mutex
	current atomic.Pointer[generation]
	closed  bool
}

type generation struct {
	index     map[string]adapter.Outbound
	order     []adapter.Outbound
	selectors map[string]*SelectorView
}

func (m *Manager) SelectorGraph() *Graph { return &m.graph }

func (g *Graph) install(view *generation) {
	g.write.Lock()
	defer g.write.Unlock()
	g.current.Store(view)
}

func (g *Graph) appendOutbound(o adapter.Outbound) error {
	g.write.Lock()
	defer g.write.Unlock()
	if g.closed {
		return os.ErrClosed
	}
	next := *g.current.Load()
	if next.index[o.Tag()] != nil {
		return E.New("duplicate outbound tag: ", o.Tag())
	}
	next.index = maps.Clone(next.index)
	next.index[o.Tag()] = o
	next.order = append(slices.Clone(next.order), o)
	g.current.Store(&next)
	return nil
}

// SelectorView is immutable after construction. A reader can retain it across
// publication without observing a new choice paired with old membership.
type SelectorView struct {
	tags     []string
	members  map[string]adapter.Outbound
	selected adapter.Outbound
}

func (v *SelectorView) Tags() []string             { return slices.Clone(v.tags) }
func (v *SelectorView) Selected() adapter.Outbound { return v.selected }

func NewSelectorView(tags []string, lookup func(string) (adapter.Outbound, bool), previous, cached, fallback string) (*SelectorView, error) {
	if len(tags) == 0 {
		return nil, E.New("missing selector members")
	}
	view := &SelectorView{tags: slices.Clone(tags), members: make(map[string]adapter.Outbound, len(tags))}
	for _, tag := range tags {
		o, ok := lookup(tag)
		if !ok || o == nil || tag == "" || view.members[tag] != nil {
			return nil, E.New("invalid or duplicate selector member: ", tag)
		}
		view.members[tag] = o
	}
	// Cold startup has always preferred a valid cached choice over even a
	// stale configured default. A hot update must validate the whole list.
	if fallback != "" && view.members[fallback] == nil && (previous != "" || view.members[cached] == nil) {
		return nil, E.New("default outbound not found: ", fallback)
	}
	for _, tag := range []string{previous, cached, fallback, tags[0]} {
		if o := view.members[tag]; o != nil {
			view.selected = o
			break
		}
	}
	return view, nil
}

func (g *Graph) Selector(tag string) *SelectorView {
	if view := g.current.Load(); view != nil {
		return view.selectors[tag]
	}
	return nil
}

func (g *Graph) StartSelector(tag string, selector *SelectorView) error {
	g.write.Lock()
	defer g.write.Unlock()
	if g.closed {
		return os.ErrClosed
	}
	var next generation
	if old := g.current.Load(); old != nil {
		next = *old
	}
	next.selectors = maps.Clone(next.selectors)
	if next.selectors == nil {
		next.selectors = make(map[string]*SelectorView)
	}
	next.selectors[tag] = selector
	g.current.Store(&next)
	return nil
}

func (g *Graph) Select(tag, member string, detach func() (unlock, closeDetached func()), changed func(string)) bool {
	g.write.Lock()
	defer g.write.Unlock()
	old := g.current.Load()
	if g.closed || old == nil || old.selectors[tag] == nil {
		return false
	}
	selector := *old.selectors[tag]
	choice := selector.members[member]
	if choice == nil {
		return false
	}
	if choice == selector.selected {
		return true
	}
	selector.selected = choice
	next := *old
	next.selectors = maps.Clone(old.selectors)
	next.selectors[tag] = &selector
	unlock, closeDetached := detach()
	g.current.Store(&next)
	unlock()
	closeDetached()
	changed(member)
	return true
}
