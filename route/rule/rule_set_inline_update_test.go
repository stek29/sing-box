package rule

import (
	"context"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
	"go4.org/netipx"
)

func inlineDomainRule(domain string) option.HeadlessRule {
	return option.HeadlessRule{DefaultOptions: option.DefaultHeadlessRule{Domain: []string{domain}}}
}

func newInlineRuleSetForUpdateTest(t *testing.T, ctx context.Context, tag string, rules ...option.HeadlessRule) *LocalRuleSet {
	t.Helper()
	set, err := NewLocalRuleSet(ctx, log.NewNOPFactory().Logger(), tag, option.RuleSet{
		Type:          C.RuleSetTypeInline,
		InlineOptions: option.PlainRuleSet{Rules: rules},
	})
	require.NoError(t, err)
	return set
}

func TestPrepareInlineRulesPublishesOnce(t *testing.T) {
	t.Parallel()
	set := newInlineRuleSetForUpdateTest(t, context.Background(), "inline", inlineDomainRule("old.example"))
	oldMetadata := &adapter.InboundContext{Domain: "old.example"}
	newMetadata := &adapter.InboundContext{Domain: "new.example"}
	var callbackCount int
	var element *list.Element[adapter.RuleSetUpdateCallback]
	element = set.RegisterCallback(func(updated adapter.RuleSet) {
		callbackCount++
		require.Same(t, set, updated)
		require.False(t, updated.Match(oldMetadata))
		require.True(t, updated.Match(newMetadata))
		updated.UnregisterCallback(element)
	})

	publish, err := set.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("new.example")})
	require.NoError(t, err)
	require.True(t, set.Match(oldMetadata))
	require.False(t, set.Match(newMetadata))
	require.Zero(t, callbackCount)
	require.NoError(t, publish())
	require.ErrorContains(t, publish(), "already used")
	require.Equal(t, 1, callbackCount)

	publish, err = set.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("old.example")})
	require.NoError(t, err)
	require.NoError(t, publish())
	require.True(t, set.Match(oldMetadata))
	require.Equal(t, 1, callbackCount)
}

func TestPrepareInlineRulesRejectsBeforePublishingEitherSet(t *testing.T) {
	t.Parallel()
	ctx := service.ContextWith[adapter.DNSRuleSetUpdateValidator](context.Background(), &fakeDNSRuleSetUpdateValidator{
		validate: func(tag string, metadata adapter.RuleSetMetadata) error {
			if tag == "second" && metadata.ContainsDNSQueryTypeRule {
				return E.New("DNS metadata conflict")
			}
			return nil
		},
	})
	first := newInlineRuleSetForUpdateTest(t, ctx, "first", inlineDomainRule("first.example"))
	second := newInlineRuleSetForUpdateTest(t, ctx, "second", inlineDomainRule("second.example"))
	var callbackCount int
	for _, set := range []*LocalRuleSet{first, second} {
		set.RegisterCallback(func(adapter.RuleSet) { callbackCount++ })
	}
	publishFirst, err := first.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("new-first.example")})
	require.NoError(t, err)
	for _, invalid := range []struct {
		rules   []option.HeadlessRule
		message string
	}{
		{nil, "empty inline rule-set"},
		{[]option.HeadlessRule{inlineDomainRule("new-second.example"), {}}, "missing conditions"},
		{[]option.HeadlessRule{{DefaultOptions: option.DefaultHeadlessRule{QueryType: []option.DNSQueryType{1}}}}, "DNS metadata conflict"},
		{[]option.HeadlessRule{{DefaultOptions: option.DefaultHeadlessRule{IPCIDR: []string{"192.0.2.0/24"}}}}, "metadata changed"},
		{[]option.HeadlessRule{{DefaultOptions: option.DefaultHeadlessRule{ProcessName: []string{"test"}}}}, "metadata changed"},
		{[]option.HeadlessRule{{DefaultOptions: option.DefaultHeadlessRule{WIFISSID: []string{"test"}}}}, "metadata changed"},
	} {
		publish, err := second.PrepareInlineRules(invalid.rules)
		require.ErrorContains(t, err, invalid.message)
		require.Nil(t, publish)
	}
	require.Zero(t, callbackCount)
	require.True(t, first.Match(&adapter.InboundContext{Domain: "first.example"}))
	require.True(t, second.Match(&adapter.InboundContext{Domain: "second.example"}))
	require.False(t, second.Metadata().ContainsDNSQueryTypeRule)

	publishSecond, err := second.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("new-second.example")})
	require.NoError(t, err)
	require.NoError(t, publishFirst())
	require.NoError(t, publishSecond())
	require.Equal(t, 2, callbackCount)
	require.True(t, first.Match(&adapter.InboundContext{Domain: "new-first.example"}))
	require.True(t, second.Match(&adapter.InboundContext{Domain: "new-second.example"}))
}

func TestPrepareInlineRulesOwnsNestedKeywordOptions(t *testing.T) {
	t.Parallel()
	set := newInlineRuleSetForUpdateTest(t, context.Background(), "inline", inlineDomainRule("old.example"))
	keywords := []string{"prepared"}
	children := []option.HeadlessRule{{DefaultOptions: option.DefaultHeadlessRule{DomainKeyword: keywords}}}
	publish, err := set.PrepareInlineRules([]option.HeadlessRule{{
		Type:           C.RuleTypeLogical,
		LogicalOptions: option.LogicalHeadlessRule{Mode: C.LogicalTypeOr, Rules: children},
	}})
	require.NoError(t, err)
	keywords[0] = "before"
	children[0] = inlineDomainRule("before.example")
	require.NoError(t, publish())
	keywords[0] = "after"
	require.True(t, set.Match(&adapter.InboundContext{Domain: "prepared.example"}))
	require.False(t, set.Match(&adapter.InboundContext{Domain: "before.example"}))
	require.False(t, set.Match(&adapter.InboundContext{Domain: "after.example"}))
}

func TestPrepareInlineRulesUpdatesCIDRAndPortValues(t *testing.T) {
	t.Parallel()
	oldRule := option.HeadlessRule{DefaultOptions: option.DefaultHeadlessRule{
		IPCIDR: []string{"192.0.2.0/24"}, Port: []uint16{443}, Network: []string{"tcp"},
	}}
	set := newInlineRuleSetForUpdateTest(t, context.Background(), "inline", oldRule)
	metadata := set.Metadata()
	match := func(addr string, port uint16) bool {
		return set.Match(&adapter.InboundContext{
			Network:     "tcp",
			Destination: M.SocksaddrFromNetIP(netip.AddrPortFrom(netip.MustParseAddr(addr), port)),
		})
	}
	var builder netipx.IPSetBuilder
	builder.AddPrefix(netip.MustParsePrefix("198.51.100.0/24"))
	ipSet, err := builder.IPSet()
	require.NoError(t, err)
	publish, err := set.PrepareInlineRules([]option.HeadlessRule{{DefaultOptions: option.DefaultHeadlessRule{
		IPSet: ipSet, Port: []uint16{8443}, Network: []string{"tcp"},
	}}})
	require.NoError(t, err)
	require.True(t, match("192.0.2.10", 443))
	require.False(t, match("198.51.100.10", 8443))
	*ipSet = netipx.IPSet{}
	require.NoError(t, publish())
	require.Equal(t, metadata, set.Metadata())
	require.False(t, match("192.0.2.10", 443))
	require.False(t, match("198.51.100.10", 443))
	require.True(t, match("198.51.100.10", 8443))

	publish, err = set.PrepareInlineRules([]option.HeadlessRule{{DefaultOptions: option.DefaultHeadlessRule{
		IPCIDR: []string{"198.51.100.0/24"},
	}}})
	require.ErrorContains(t, err, "metadata changed")
	require.Nil(t, publish)
	require.True(t, match("198.51.100.10", 8443))
}

func TestPrepareInlineRulesLifecycle(t *testing.T) {
	t.Parallel()
	t.Run("local file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "rules.json")
		require.NoError(t, os.WriteFile(path, []byte(`{"version":4,"rules":[{"domain":"file.example"}]}`), 0o600))
		set, err := NewLocalRuleSet(context.Background(), log.NewNOPFactory().Logger(), "file", option.RuleSet{
			Type:         C.RuleSetTypeLocal,
			Format:       C.RuleSetFormatSource,
			LocalOptions: option.LocalRuleSet{Path: path},
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, set.Close()) })
		publish, err := set.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("new.example")})
		require.ErrorContains(t, err, "not inline")
		require.Nil(t, publish)
		require.True(t, set.Match(&adapter.InboundContext{Domain: "file.example"}))
	})
	t.Run("stale", func(t *testing.T) {
		set := newInlineRuleSetForUpdateTest(t, context.Background(), "inline", inlineDomainRule("old.example"))
		stale, err := set.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("stale.example")})
		require.NoError(t, err)
		current, err := set.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("current.example")})
		require.NoError(t, err)
		var callbackCount int
		set.RegisterCallback(func(adapter.RuleSet) { callbackCount++ })
		require.NoError(t, current())
		require.ErrorContains(t, stale(), "stale")
		require.ErrorContains(t, stale(), "already used")
		require.Equal(t, 1, callbackCount)
		require.True(t, set.Match(&adapter.InboundContext{Domain: "current.example"}))
		require.False(t, set.Match(&adapter.InboundContext{Domain: "stale.example"}))
	})
	t.Run("cleanup", func(t *testing.T) {
		set := newInlineRuleSetForUpdateTest(t, context.Background(), "inline", inlineDomainRule("old.example"))
		publish, err := set.PrepareInlineRules([]option.HeadlessRule{inlineDomainRule("new.example")})
		require.NoError(t, err)
		set.Cleanup()
		require.ErrorContains(t, publish(), "stale")
		require.False(t, set.Match(&adapter.InboundContext{Domain: "new.example"}))
	})
	t.Run("closed", func(t *testing.T) {
		set := newInlineRuleSetForUpdateTest(t, context.Background(), "inline", inlineDomainRule("old.example"))
		set.RegisterCallback(func(adapter.RuleSet) { t.Error("closed rule-set was published") })
		newRules := []option.HeadlessRule{inlineDomainRule("new.example")}
		publish, err := set.PrepareInlineRules(newRules)
		require.NoError(t, err)
		require.NoError(t, set.Close())
		require.ErrorContains(t, publish(), "closed")
		publish, err = set.PrepareInlineRules(newRules)
		require.ErrorContains(t, err, "closed")
		require.Nil(t, publish)
		require.False(t, set.Match(&adapter.InboundContext{Domain: "old.example"}))
		require.False(t, set.Match(&adapter.InboundContext{Domain: "new.example"}))
	})
}
