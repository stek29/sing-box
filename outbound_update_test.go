package box_test

import (
	"context"
	"testing"

	box "github.com/sagernet/sing-box"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/include"
	"github.com/sagernet/sing-box/option"
)

func TestBoxUpdateOptIn(t *testing.T) {
	leaf := func(port uint16) option.Outbound {
		return option.Outbound{Tag: "proxy", Type: "vless", Options: &option.VLESSOutboundOptions{
			UUID:          "00000000-0000-4000-8000-000000000001",
			ServerOptions: option.ServerOptions{Server: "127.0.0.1", ServerPort: port},
		}}
	}
	for _, enabled := range []bool{false, true} {
		config := option.Options{Log: &option.LogOptions{Disabled: true}, Outbounds: []option.Outbound{
			{Tag: "policy", Type: "selector", Options: &option.SelectorOutboundOptions{Outbounds: []string{"proxy"}}},
			leaf(1),
		}}
		instance, err := box.New(box.Options{Context: include.Context(context.Background()), Options: config, EnableOutboundUpdates: enabled})
		if err != nil {
			t.Fatal(err)
		}
		if err := instance.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = instance.Close() })
		old, _ := instance.Outbound().Outbound("proxy")
		u, err := instance.PrepareOutboundUpdate(context.Background(), box.OutboundDelta{
			Put: []option.Outbound{leaf(2)}, Order: []string{"policy", "proxy"}, Members: map[string][]string{"policy": {"proxy"}},
		})
		if !enabled {
			if err == nil {
				t.Fatal("ordinary box accepted update")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		fresh := u.StagedOutbounds()[0]
		retired, err := u.Publish()
		if err != nil {
			t.Fatal(err)
		}
		actual, _ := instance.Outbound().Outbound("proxy")
		group, _ := instance.Outbound().Outbound("policy")
		if actual == old || actual != fresh || group.(adapter.OutboundGroup).Selected("tcp") != fresh {
			t.Fatal("box did not rebind real outbound")
		}
		if err := retired.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
