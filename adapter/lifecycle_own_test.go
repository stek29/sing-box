package adapter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sagernet/sing-box/log"
)

func TestOwnedScopesDetach(t *testing.T) {
	parent := NewScope(context.Background(), log.NewNOPFactory().Logger())
	var closed atomic.Int32
	for range 100 {
		child, release := parent.Own()
		child.Add(func() error { closed.Add(1); return nil })
		if err := release(); err != nil {
			t.Fatal(err)
		}
		if parent.cleanups.Len() != 0 || child.Context().Err() == nil {
			t.Fatal("released child still owned or active")
		}
	}
	child, release := parent.Own()
	child.Add(func() error { closed.Add(1); return nil })
	var wg sync.WaitGroup
	wg.Go(func() { _ = release() })
	wg.Go(func() { _ = parent.Close() })
	wg.Wait()
	if closed.Load() != 101 {
		t.Fatal("unexpected cleanup count", closed.Load())
	}
}
