package rule

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/sagernet/fswatch"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/srs"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badjson"
	"github.com/sagernet/sing/common/json/badoption"
	"github.com/sagernet/sing/common/logger"
	"github.com/sagernet/sing/common/x/list"
	"github.com/sagernet/sing/service/filemanager"

	"go4.org/netipx"
)

var _ adapter.RuleSet = (*LocalRuleSet)(nil)

type LocalRuleSet struct {
	ctx             context.Context
	logger          logger.Logger
	tag             string
	inline          bool
	content         atomic.Pointer[ruleSetContent]
	requireNonempty bool
	fileFormat      string
	watcher         *fswatch.Watcher
	access          sync.Mutex
	closed          bool
	generation      uint64
	callbacks       list.List[adapter.RuleSetUpdateCallback]
	refs            atomic.Int32
}

func NewLocalRuleSet(ctx context.Context, logger logger.Logger, tag string, options option.RuleSet) (*LocalRuleSet, error) {
	ruleSet := &LocalRuleSet{
		ctx:             ctx,
		logger:          logger,
		tag:             tag,
		inline:          options.Type == C.RuleSetTypeInline,
		fileFormat:      options.Format,
		requireNonempty: options.RequireNonempty,
	}
	if ruleSet.inline {
		if len(options.InlineOptions.Rules) == 0 {
			return nil, E.New("empty inline rule-set")
		}
		err := ruleSet.reloadRules(options.InlineOptions.Rules)
		if err != nil {
			return nil, err
		}
	} else {
		filePath := filemanager.BasePath(ctx, strings.ReplaceAll(options.LocalOptions.Path, C.RuleSetTagPlaceholder, tag))
		filePath, _ = filepath.Abs(filePath)
		err := ruleSet.reloadFile(filePath)
		if err != nil {
			return nil, err
		}
		watcher, err := fswatch.NewWatcher(fswatch.Options{
			Path: []string{filePath},
			Callback: func(path string) {
				uErr := ruleSet.reloadFile(path)
				if uErr != nil {
					logger.Error(E.Cause(uErr, "reload rule-set ", tag))
				}
			},
		})
		if err != nil {
			return nil, err
		}
		ruleSet.watcher = watcher
	}
	return ruleSet, nil
}

func (s *LocalRuleSet) Name() string {
	return s.tag
}

func (s *LocalRuleSet) String() string {
	return s.content.Load().String()
}

func (s *LocalRuleSet) StartContext(ctx context.Context, startContext *adapter.HTTPStartContext) error {
	if s.watcher != nil {
		err := s.watcher.Start()
		if err != nil {
			s.logger.Error(E.Cause(err, "watch rule-set file"))
		}
	}
	return nil
}

func (s *LocalRuleSet) reloadFile(path string) error {
	var ruleSet option.PlainRuleSetCompat
	switch s.fileFormat {
	case C.RuleSetFormatSource, "":
		content, err := filemanager.ReadFile(s.ctx, path)
		if err != nil {
			return err
		}
		ruleSet, err = json.UnmarshalExtended[option.PlainRuleSetCompat](content)
		if err != nil {
			return err
		}

	case C.RuleSetFormatBinary:
		setFile, err := filemanager.Open(s.ctx, path)
		if err != nil {
			return err
		}
		defer setFile.Close()
		ruleSet, err = srs.Read(setFile, false)
		if err != nil {
			return err
		}
	default:
		return E.New("unknown rule-set format: ", s.fileFormat)
	}
	plainRuleSet, err := ruleSet.Upgrade()
	if err != nil {
		return err
	}
	return s.reloadRules(plainRuleSet.Rules)
}

func (s *LocalRuleSet) reloadRules(headlessRules []option.HeadlessRule) error {
	content, err := s.buildRules(headlessRules)
	if err != nil {
		return err
	}
	return s.publishRules(content, nil)
}

// PrepareInlineRules validates a replacement for an inline rule-set without
// changing its current content. Replacements must preserve rule-set metadata
// because DNS validation can depend on multiple rule-sets and observers are
// configured at startup. The returned function publishes at most once.
// It returns an error if the rule-set has changed or closed or if the function
// has already been called. Callers coordinating updates with other rule-sets
// or external state must serialize updates and closure.
func (s *LocalRuleSet) PrepareInlineRules(headlessRules []option.HeadlessRule) (func() error, error) {
	if !s.inline {
		return nil, E.New("rule-set is not inline")
	}
	if len(headlessRules) == 0 {
		return nil, E.New("empty inline rule-set")
	}
	s.access.Lock()
	closed, generation := s.closed, s.generation
	currentMetadata := s.Metadata()
	s.access.Unlock()
	if closed {
		return nil, E.New("inline rule-set is closed")
	}
	content, err := s.buildRules(cloneInlineRules(headlessRules))
	if err != nil {
		return nil, err
	}
	if content.metadata != currentMetadata {
		return nil, E.New("inline rule-set metadata changed; a restart is required")
	}
	var prepared atomic.Pointer[ruleSetContent]
	prepared.Store(content)
	return func() error {
		replacement := prepared.Swap(nil)
		if replacement == nil {
			return E.New("inline rule-set replacement already used")
		}
		return s.publishRules(replacement, &generation)
	}, nil
}

func cloneInlineRules(rules []option.HeadlessRule) []option.HeadlessRule {
	cloned := slices.Clone(rules)
	for i := range cloned {
		rule := &cloned[i]
		switch rule.Type {
		case C.RuleTypeLogical:
			rule.LogicalOptions.Rules = cloneInlineRules(rule.LogicalOptions.Rules)
		case "", C.RuleTypeDefault:
			cloneInlineRuleOptions(&rule.DefaultOptions)
		}
	}
	return cloned
}

func cloneInlineRuleOptions(options *option.DefaultHeadlessRule) {
	options.QueryType = slices.Clone(options.QueryType)
	options.Network = slices.Clone(options.Network)
	options.Domain = slices.Clone(options.Domain)
	options.DomainSuffix = slices.Clone(options.DomainSuffix)
	options.DomainKeyword = slices.Clone(options.DomainKeyword)
	options.DomainRegex = slices.Clone(options.DomainRegex)
	options.SourceIPCIDR = slices.Clone(options.SourceIPCIDR)
	options.IPCIDR = slices.Clone(options.IPCIDR)
	options.SourcePort = slices.Clone(options.SourcePort)
	options.SourcePortRange = slices.Clone(options.SourcePortRange)
	options.Port = slices.Clone(options.Port)
	options.PortRange = slices.Clone(options.PortRange)
	options.ProcessName = slices.Clone(options.ProcessName)
	options.ProcessPath = slices.Clone(options.ProcessPath)
	options.ProcessPathRegex = slices.Clone(options.ProcessPathRegex)
	options.PackageName = slices.Clone(options.PackageName)
	options.PackageNameRegex = slices.Clone(options.PackageNameRegex)
	options.NetworkType = slices.Clone(options.NetworkType)
	options.WIFISSID = slices.Clone(options.WIFISSID)
	options.WIFIBSSID = slices.Clone(options.WIFIBSSID)
	options.DefaultInterfaceAddress = cloneInlinePrefixes(options.DefaultInterfaceAddress)
	if addresses := options.NetworkInterfaceAddress; addresses != nil {
		cloned := new(badjson.TypedMap[option.InterfaceType, badoption.Listable[*badoption.Prefixable]])
		for _, entry := range addresses.Entries() {
			cloned.Put(entry.Key, cloneInlinePrefixes(entry.Value))
		}
		options.NetworkInterfaceAddress = cloned
	}
	// Raw matchers and IP sets have immutable internals. Copy their value so a
	// caller can replace the original without affecting the prepared matcher.
	options.DomainMatcher = cloneRuleOption(options.DomainMatcher)
	options.SourceIPSet = cloneRuleOption(options.SourceIPSet)
	options.IPSet = cloneRuleOption(options.IPSet)
	options.AdGuardDomain = slices.Clone(options.AdGuardDomain)
	options.AdGuardDomainMatcher = cloneRuleOption(options.AdGuardDomainMatcher)
}

func cloneInlinePrefixes(prefixes badoption.Listable[*badoption.Prefixable]) badoption.Listable[*badoption.Prefixable] {
	cloned := slices.Clone(prefixes)
	for i, prefix := range cloned {
		cloned[i] = cloneRuleOption(prefix)
	}
	return cloned
}

func cloneRuleOption[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return common.Ptr(*value)
}

func (s *LocalRuleSet) buildRules(headlessRules []option.HeadlessRule) (*ruleSetContent, error) {
	if s.requireNonempty && len(headlessRules) == 0 {
		return nil, E.New("required rule-set is empty")
	}
	rules := make([]adapter.HeadlessRule, len(headlessRules))
	for i, ruleOptions := range headlessRules {
		rule, err := NewHeadlessRule(s.ctx, ruleOptions)
		if err != nil {
			return nil, E.Cause(err, "parse rule_set.rules.[", i, "]")
		}
		rules[i] = rule
	}
	metadata := buildRuleSetMetadata(headlessRules)
	err := validateRuleSetMetadataUpdate(s.ctx, s.tag, metadata)
	if err != nil {
		return nil, err
	}
	return &ruleSetContent{rules: rules, metadata: metadata}, nil
}

func (s *LocalRuleSet) publishRules(content *ruleSetContent, expectedGeneration *uint64) error {
	s.access.Lock()
	if s.closed {
		s.access.Unlock()
		return E.New("rule-set is closed")
	}
	if expectedGeneration != nil && s.generation != *expectedGeneration {
		s.access.Unlock()
		return E.New("inline rule-set replacement is stale")
	}
	s.generation++
	s.content.Store(content)
	callbacks := s.callbacks.Array()
	s.access.Unlock()
	for _, callback := range callbacks {
		callback(s)
	}
	return nil
}

func (s *LocalRuleSet) Metadata() adapter.RuleSetMetadata {
	return s.content.Load().metadata
}

func (s *LocalRuleSet) ExtractIPSet() []*netipx.IPSet {
	return common.FlatMap(s.content.Load().rules, extractIPSetFromRule)
}

func (s *LocalRuleSet) IncRef() {
	s.refs.Add(1)
}

func (s *LocalRuleSet) DecRef() {
	if s.refs.Add(-1) < 0 {
		panic("rule-set: negative refs")
	}
}

func (s *LocalRuleSet) Cleanup() {
	s.access.Lock()
	defer s.access.Unlock()
	if s.refs.Load() == 0 {
		s.generation++
		s.content.Store(&ruleSetContent{})
	}
}

func (s *LocalRuleSet) RegisterCallback(callback adapter.RuleSetUpdateCallback) *list.Element[adapter.RuleSetUpdateCallback] {
	s.access.Lock()
	defer s.access.Unlock()
	return s.callbacks.PushBack(callback)
}

func (s *LocalRuleSet) UnregisterCallback(element *list.Element[adapter.RuleSetUpdateCallback]) {
	s.access.Lock()
	defer s.access.Unlock()
	s.callbacks.Remove(element)
}

func (s *LocalRuleSet) Close() error {
	s.access.Lock()
	s.closed = true
	s.content.Store(&ruleSetContent{})
	s.access.Unlock()
	return common.Close(common.PtrOrNil(s.watcher))
}

func (s *LocalRuleSet) Match(metadata *adapter.InboundContext) bool {
	return s.content.Load().Match(metadata)
}

func (s *LocalRuleSet) loadContent() *ruleSetContent {
	return s.content.Load()
}
