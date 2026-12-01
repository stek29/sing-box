package rule

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/srs"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/logger"
	"github.com/sagernet/sing/service"

	"github.com/stretchr/testify/require"
)

const goodPolicy = `{"version":4,"rules":[{"domain":"protected.test"}]}`
const emptyPolicy = `{"version":4,"rules":[]}`

type readinessHTTP struct {
	adapter.HTTPClientManager
	roundTrip func(*http.Request) (*http.Response, error)
}

func (h *readinessHTTP) DefaultTransport() adapter.HTTPTransport           { return h }
func (h *readinessHTTP) RoundTrip(r *http.Request) (*http.Response, error) { return h.roundTrip(r) }
func (*readinessHTTP) Reset()                                              {}
func (*readinessHTTP) CloseIdleConnections()                               {}

type readinessCache struct {
	adapter.CacheFile
	saved *adapter.SavedBinary
}

func (c *readinessCache) LoadRuleSet(string) *adapter.SavedBinary { return c.saved }
func (c *readinessCache) SaveRuleSet(_ string, data *adapter.SavedBinary) error {
	c.saved = data
	return nil
}

func TestRemoteRuleSetReadiness(t *testing.T) {
	for _, test := range []struct {
		name, cache, seed, download string
		status                      int
		wantFetch, wantReady        bool
	}{
		{"first-304", "", "", "", 304, true, false},
		{"bad-cache-304", "bad", "", "", 304, true, false},
		{"empty-cache-304", emptyPolicy, "", "", 304, true, false},
		{"empty-seed-304", "", emptyPolicy, "", 304, true, false},
		{"empty-download", "", "", emptyPolicy, 200, true, false},
		{"offline-miss", "", "", "", 503, true, false},
		{"offline-cache", goodPolicy, "", "", 503, false, true},
		{"offline-seed", "", goodPolicy, "", 503, false, true},
		{"empty-cache-good-seed", emptyPolicy, goodPolicy, "", 503, false, true},
		{"bad-seed-good-download", "", "bad", goodPolicy, 200, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fetched := false
			transport := &readinessHTTP{roundTrip: func(req *http.Request) (*http.Response, error) {
				fetched = true
				require.Empty(t, req.Header.Get("If-None-Match"))
				return &http.Response{StatusCode: test.status, Body: io.NopCloser(strings.NewReader(test.download))}, nil
			}}
			ctx := service.ContextWith[adapter.HTTPClientManager](context.Background(), transport)
			cache := new(readinessCache)
			if test.cache != "" {
				cache.saved = &adapter.SavedBinary{Content: []byte(test.cache), LastUpdated: time.Unix(1, 0), LastEtag: `"old"`}
			}
			ctx = service.ContextWith[adapter.CacheFile](ctx, cache)
			opts := option.RuleSet{RequireNonempty: true, Format: C.RuleSetFormatSource, RemoteOptions: option.RemoteRuleSet{URL: "https://list.test/policy"}}
			if test.seed != "" {
				opts.RemoteOptions.InitialPath = filepath.Join(t.TempDir(), "seed.json")
				require.NoError(t, os.WriteFile(opts.RemoteOptions.InitialPath, []byte(test.seed), 0600))
			}
			s, err := NewRemoteRuleSet(ctx, logger.NOP(), "fixture", opts)
			require.NoError(t, err)
			defer s.Close()
			start := adapter.NewHTTPStartContext()
			defer start.Close()
			err = s.StartContext(ctx, start)
			if test.wantReady {
				require.NoError(t, err)
				require.True(t, s.Match(&adapter.InboundContext{Domain: "protected.test"}))
			} else {
				require.Error(t, err)
				require.Zero(t, s.lastUpdated)
				if cache.saved != nil {
					require.Equal(t, time.Unix(1, 0), cache.saved.LastUpdated)
				}
			}
			require.Equal(t, test.wantFetch, fetched)
		})
	}
}

func TestRemoteRuleSetLastGood(t *testing.T) {
	cache := new(readinessCache)
	status, body, etag, conditional := 200, goodPolicy, `"v1"`, ""
	httpClient := &readinessHTTP{roundTrip: func(r *http.Request) (*http.Response, error) {
		require.Equal(t, conditional, r.Header.Get("If-None-Match"))
		return &http.Response{StatusCode: status, Header: http.Header{"Etag": {etag}}, Body: io.NopCloser(strings.NewReader(body))}, nil
	}}
	ctx := service.ContextWith[adapter.HTTPClientManager](context.Background(), httpClient)
	ctx = service.ContextWith[adapter.CacheFile](ctx, cache)
	s, err := NewRemoteRuleSet(ctx, logger.NOP(), "fixture", option.RuleSet{RequireNonempty: true, Format: C.RuleSetFormatSource, RemoteOptions: option.RemoteRuleSet{URL: "https://list.test/policy"}})
	require.NoError(t, err)
	defer s.Close()
	start := adapter.NewHTTPStartContext()
	defer start.Close()
	require.NoError(t, s.StartContext(ctx, start))
	lastUpdated := s.lastUpdated
	conditional = etag
	etag = `"bad"`
	for _, body = range []string{emptyPolicy, "bad"} {
		require.Error(t, s.fetch(ctx, false))
		require.True(t, s.Match(&adapter.InboundContext{Domain: "protected.test"}))
		require.Equal(t, lastUpdated, s.lastUpdated)
		require.Equal(t, conditional, s.lastEtag)
		require.Equal(t, goodPolicy, string(cache.saved.Content))
		require.Equal(t, lastUpdated, cache.saved.LastUpdated)
	}
	status = 304
	require.NoError(t, s.fetch(ctx, false))
	require.True(t, s.Match(&adapter.InboundContext{Domain: "protected.test"}))
	status, body, etag = 200, goodPolicy, ""
	require.NoError(t, s.fetch(ctx, false))
	require.Empty(t, cache.saved.LastEtag)
	status, conditional = 304, ""
	require.Error(t, s.fetch(ctx, false))
}

func TestLocalRuleSetReadiness(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list.json")
	opts := option.RuleSet{RequireNonempty: true, Type: C.RuleSetTypeLocal, Format: C.RuleSetFormatSource, LocalOptions: option.LocalRuleSet{Path: path}}
	write := func(content string) {
		t.Helper()
		require.NoError(t, os.WriteFile(path, []byte(content), 0600))
	}
	for _, data := range []string{"", "bad", emptyPolicy} {
		if data != "" {
			write(data)
		}
		_, err := NewLocalRuleSet(context.Background(), logger.NOP(), "fixture", opts)
		require.Errorf(t, err, "input %q", data)
	}
	write(goodPolicy)
	s, err := NewLocalRuleSet(context.Background(), logger.NOP(), "fixture", opts)
	require.NoError(t, err)
	defer s.Close()
	for _, data := range []string{emptyPolicy, "bad"} {
		write(data)
		require.Error(t, s.reloadFile(path))
		require.True(t, s.Match(&adapter.InboundContext{Domain: "protected.test"}))
	}
}

func TestEmptyBinaryRuleSetOptIn(t *testing.T) {
	var encoded bytes.Buffer
	require.NoError(t, srs.Write(&encoded, option.PlainRuleSet{}, C.RuleSetVersion4))
	path := filepath.Join(t.TempDir(), "list.srs")
	require.NoError(t, os.WriteFile(path, encoded.Bytes(), 0600))
	for _, required := range []bool{false, true} {
		opts := option.RuleSet{Type: C.RuleSetTypeLocal, RequireNonempty: required, Format: C.RuleSetFormatBinary, LocalOptions: option.LocalRuleSet{Path: path}}
		local, err := NewLocalRuleSet(context.Background(), logger.NOP(), "fixture", opts)
		if required {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.NoError(t, local.Close())
		}
		opts.Type = C.RuleSetTypeRemote
		remote, err := NewRemoteRuleSet(context.Background(), logger.NOP(), "fixture", opts)
		require.NoError(t, err)
		err = remote.loadBytes(encoded.Bytes())
		if required {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.NoError(t, remote.Close())
	}
}
