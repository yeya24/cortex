package tsdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/alicebob/miniredis/v2"
	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/thanos/pkg/cacheutil"
	storecache "github.com/thanos-io/thanos/pkg/store/cache"
)

func Test_MultiIndexCacheInstantiation(t *testing.T) {
	multiLevelCfg := MultiLevelIndexCacheConfig{
		MaxAsyncBufferSize:  1,
		MaxAsyncConcurrency: 1,
		MaxBackfillItems:    1,
	}
	s, err := miniredis.Run()
	if err != nil {
		testutil.Ok(t, err)
	}
	defer s.Close()

	testCases := map[string]struct {
		cfg                     IndexCacheConfig
		expectedType            storecache.IndexCache
		expectedValidationError error
	}{
		"instantiate single backends": {
			cfg: IndexCacheConfig{
				Backend: "inmemory",
			},
			expectedType: &InMemoryIndexCache{},
		},
		"instantiate multiples backends - inmemory/redis": {
			cfg: IndexCacheConfig{
				Backend: "inmemory,redis",
				Redis: RedisIndexCacheConfig{
					ClientConfig: RedisClientConfig{
						Addresses: s.Addr(),
					},
				},
				MultiLevel: multiLevelCfg,
			},
			expectedType: &multiLevelCache{},
		},
		"instantiate multiples backends - inmemory/memcached": {
			cfg: IndexCacheConfig{
				Backend: "inmemory,memcached",
				Memcached: MemcachedIndexCacheConfig{
					ClientConfig: MemcachedClientConfig{
						Addresses:           s.Addr(),
						MaxAsyncConcurrency: 1000,
					},
				},
				MultiLevel: multiLevelCfg,
			},
			expectedType: &multiLevelCache{},
		},
		"should not allow duplicate backends": {
			cfg: IndexCacheConfig{
				Backend:    "inmemory,inmemory",
				MultiLevel: multiLevelCfg,
			},
			expectedType:            &storecache.InMemoryIndexCache{},
			expectedValidationError: errDuplicatedIndexCacheBackend,
		},
		"validate multilevel cache max MaxAsyncBufferSize": {
			cfg: IndexCacheConfig{
				Backend: "inmemory,memcached",
				MultiLevel: MultiLevelIndexCacheConfig{
					MaxAsyncBufferSize:  0,
					MaxAsyncConcurrency: 1,
					MaxBackfillItems:    1,
				},
			},
			expectedType:            &storecache.InMemoryIndexCache{},
			expectedValidationError: errInvalidMaxAsyncBufferSize,
		},
		"validate multilevel cache max MaxAsyncConcurrency": {
			cfg: IndexCacheConfig{
				Backend: "inmemory,memcached",
				MultiLevel: MultiLevelIndexCacheConfig{
					MaxAsyncBufferSize:  1,
					MaxAsyncConcurrency: 0,
					MaxBackfillItems:    1,
				},
			},
			expectedType:            &storecache.InMemoryIndexCache{},
			expectedValidationError: errInvalidMaxAsyncConcurrency,
		},
		"validate multilevel cache max MaxBackfillItems": {
			cfg: IndexCacheConfig{
				Backend: "inmemory,memcached",
				MultiLevel: MultiLevelIndexCacheConfig{
					MaxAsyncBufferSize:  1,
					MaxAsyncConcurrency: 1,
					MaxBackfillItems:    0,
				},
			},
			expectedType:            &storecache.InMemoryIndexCache{},
			expectedValidationError: errInvalidMaxBackfillItems,
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			if tc.expectedValidationError == nil {
				require.NoError(t, tc.cfg.Validate())
				c, err := NewIndexCache(tc.cfg, log.NewNopLogger(), reg)
				require.NoError(t, err)
				require.IsType(t, tc.expectedType, c)
				// Make sure we don't have any conflict with the metrics names
				_, err = cacheutil.NewMemcachedClientWithConfig(log.NewNopLogger(), "test", cacheutil.MemcachedClientConfig{MaxAsyncConcurrency: 2, Addresses: []string{s.Addr()}, DNSProviderUpdateInterval: 1}, reg)
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, tc.cfg.Validate(), tc.expectedValidationError)
			}
		})
	}
}

func Test_MultiLevelCache(t *testing.T) {
	cfg := MultiLevelIndexCacheConfig{
		MaxAsyncConcurrency: 10,
		MaxAsyncBufferSize:  100000,
		MaxBackfillItems:    10000,
	}
	bID, _ := ulid.Parse("01D78XZ44G0000000000000000")
	ctx := context.Background()
	l1 := labels.Label{
		Name:  "test",
		Value: "test",
	}

	l2 := labels.Label{
		Name:  "test2",
		Value: "test2",
	}

	l3 := labels.Label{
		Name:  "test3",
		Value: "test3",
	}

	matcher, err := labels.NewMatcher(labels.MatchEqual, "name", "value")
	require.NoError(t, err)

	v := make([]byte, 100)
	v2 := make([]byte, 200)

	testCases := map[string]struct {
		m1ExpectedCalls map[string][][]any
		m2ExpectedCalls map[string][][]any
		m1MockedCalls   map[string][]any
		m2MockedCalls   map[string][]any
		enabledItems    [][]string
		call            func(storecache.IndexCache)
	}{
		"[StorePostings] Should store on all caches": {
			m1ExpectedCalls: map[string][][]any{
				"StorePostings": {{bID, l1, v}},
			},
			m2ExpectedCalls: map[string][][]any{
				"StorePostings": {{bID, l1, v}},
			},
			call: func(cache storecache.IndexCache) {
				cache.StorePostings(bID, l1, v, "")
			},
		},
		"[StorePostings] Should store on m2 only": {
			m1ExpectedCalls: map[string][][]any{},
			m2ExpectedCalls: map[string][][]any{
				"StorePostings": {{bID, l1, v}},
			},
			enabledItems: [][]string{
				{storecache.CacheTypeSeries},
				{},
			},
			call: func(cache storecache.IndexCache) {
				cache.StorePostings(bID, l1, v, "")
			},
		},
		"[StoreSeries] Should store on all caches": {
			m1ExpectedCalls: map[string][][]any{
				"StoreSeries": {{bID, storage.SeriesRef(1), v}},
			},
			m2ExpectedCalls: map[string][][]any{
				"StoreSeries": {{bID, storage.SeriesRef(1), v}},
			},
			call: func(cache storecache.IndexCache) {
				cache.StoreSeries(bID, 1, v, "")
			},
		},
		"[StoreSeries] Should store on m2 only": {
			m1ExpectedCalls: map[string][][]any{},
			m2ExpectedCalls: map[string][][]any{
				"StoreSeries": {{bID, storage.SeriesRef(1), v}},
			},
			enabledItems: [][]string{
				{storecache.CacheTypePostings},
				{},
			},
			call: func(cache storecache.IndexCache) {
				cache.StoreSeries(bID, 1, v, "")
			},
		},
		"[StoreExpandedPostings] Should store on all caches": {
			m1ExpectedCalls: map[string][][]any{
				"StoreExpandedPostings": {{bID, []*labels.Matcher{matcher}, v}},
			},
			m2ExpectedCalls: map[string][][]any{
				"StoreExpandedPostings": {{bID, []*labels.Matcher{matcher}, v}},
			},
			call: func(cache storecache.IndexCache) {
				cache.StoreExpandedPostings(bID, []*labels.Matcher{matcher}, v, "")
			},
		},
		"[StoreExpandedPostings] Should store on m2 only": {
			m1ExpectedCalls: map[string][][]any{},
			m2ExpectedCalls: map[string][][]any{
				"StoreExpandedPostings": {{bID, []*labels.Matcher{matcher}, v}},
			},
			enabledItems: [][]string{
				{storecache.CacheTypePostings},
				{},
			},
			call: func(cache storecache.IndexCache) {
				cache.StoreExpandedPostings(bID, []*labels.Matcher{matcher}, v, "")
			},
		},
		"[FetchMultiPostings] Should fallback when all misses": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l1, l2}}},
			},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l1, l2}}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiPostings(ctx, bID, []labels.Label{l1, l2}, "")
			},
		},
		"[FetchMultiPostings] should fallback and backfill only the missing keys on l1": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l1, l2}}},
				"StorePostings":      {{bID, l2, v}},
			},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l2}}},
			},
			m1MockedCalls: map[string][]any{
				"FetchMultiPostings": {map[labels.Label][]byte{l1: make([]byte, 1)}, []labels.Label{l2}},
			},
			m2MockedCalls: map[string][]any{
				"FetchMultiPostings": {map[labels.Label][]byte{l2: v}, []labels.Label{}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiPostings(ctx, bID, []labels.Label{l1, l2}, "")
			},
		},
		"[FetchMultiPostings] should fallback and backfill only the missing keys on l1, multiple items": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l1, l2, l3}}},
				"StorePostings":      {{bID, l2, v}, {bID, l3, v2}},
			},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l2, l3}}},
			},
			m1MockedCalls: map[string][]any{
				"FetchMultiPostings": {map[labels.Label][]byte{l1: make([]byte, 1)}, []labels.Label{l2, l3}},
			},
			m2MockedCalls: map[string][]any{
				"FetchMultiPostings": {map[labels.Label][]byte{l2: v, l3: v2}, []labels.Label{}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiPostings(ctx, bID, []labels.Label{l1, l2, l3}, "")
			},
		},
		"[FetchMultiPostings] m1 doesn't enable postings": {
			m1ExpectedCalls: map[string][][]any{},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l1, l2, l3}}},
			},
			m1MockedCalls: map[string][]any{},
			m2MockedCalls: map[string][]any{
				"FetchMultiPostings": {map[labels.Label][]byte{l1: v, l2: v, l3: v2}, []labels.Label{}},
			},
			enabledItems: [][]string{
				{storecache.CacheTypeSeries},
				{},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiPostings(ctx, bID, []labels.Label{l1, l2, l3}, "")
			},
		},
		"[FetchMultiPostings] should not fallback when all hit on l1": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiPostings": {{bID, []labels.Label{l1, l2}}},
			},
			m2ExpectedCalls: map[string][][]any{},
			m1MockedCalls: map[string][]any{
				"FetchMultiPostings": {map[labels.Label][]byte{l1: make([]byte, 1), l2: make([]byte, 1)}, []labels.Label{}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiPostings(ctx, bID, []labels.Label{l1, l2}, "")
			},
		},
		"[FetchMultiSeries] Should fallback when all misses": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{1, 2}}},
			},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{1, 2}}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiSeries(ctx, bID, []storage.SeriesRef{1, 2}, "")
			},
		},
		"[FetchMultiSeries] should fallback and backfill only the missing keys on l1": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{1, 2}}},
				"StoreSeries":      {{bID, storage.SeriesRef(2), v}},
			},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{2}}},
			},
			m1MockedCalls: map[string][]any{
				"FetchMultiSeries": {map[storage.SeriesRef][]byte{1: v}, []storage.SeriesRef{2}},
			},
			m2MockedCalls: map[string][]any{
				"FetchMultiSeries": {map[storage.SeriesRef][]byte{2: v}, []storage.SeriesRef{}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiSeries(ctx, bID, []storage.SeriesRef{1, 2}, "")
			},
		},
		"[FetchMultiSeries] should fallback and backfill only the missing keys on l1, multiple items": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{1, 2, 3}}},
				"StoreSeries": {
					{bID, storage.SeriesRef(2), v},
					{bID, storage.SeriesRef(3), v2},
				},
			},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{2, 3}}},
			},
			m1MockedCalls: map[string][]any{
				"FetchMultiSeries": {map[storage.SeriesRef][]byte{1: v}, []storage.SeriesRef{2, 3}},
			},
			m2MockedCalls: map[string][]any{
				"FetchMultiSeries": {map[storage.SeriesRef][]byte{2: v, 3: v2}, []storage.SeriesRef{}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiSeries(ctx, bID, []storage.SeriesRef{1, 2, 3}, "")
			},
		},
		"[FetchMultiPostings] m1 doesn't enable series": {
			m1ExpectedCalls: map[string][][]any{},
			m2ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{1, 2, 3}}},
			},
			m1MockedCalls: map[string][]any{},
			m2MockedCalls: map[string][]any{
				"FetchMultiSeries": {map[storage.SeriesRef][]byte{1: v, 2: v, 3: v2}, []storage.SeriesRef{}},
			},
			enabledItems: [][]string{
				{storecache.CacheTypePostings},
				{},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiSeries(ctx, bID, []storage.SeriesRef{1, 2, 3}, "")
			},
		},
		"[FetchMultiSeries] should not fallback when all hit on l1": {
			m1ExpectedCalls: map[string][][]any{
				"FetchMultiSeries": {{bID, []storage.SeriesRef{1, 2}}},
			},
			m2ExpectedCalls: map[string][][]any{},
			m1MockedCalls: map[string][]any{
				"FetchMultiSeries": {map[storage.SeriesRef][]byte{1: make([]byte, 1), 2: make([]byte, 1)}, []storage.SeriesRef{}},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchMultiSeries(ctx, bID, []storage.SeriesRef{1, 2}, "")
			},
		},
		"[FetchExpandedPostings] Should fallback and backfill when miss": {
			m1ExpectedCalls: map[string][][]any{
				"StoreExpandedPostings": {{bID, []*labels.Matcher{matcher}, v}},
				"FetchExpandedPostings": {{bID, []*labels.Matcher{matcher}}},
			},
			m2ExpectedCalls: map[string][][]any{
				"FetchExpandedPostings": {{bID, []*labels.Matcher{matcher}}},
			},
			m2MockedCalls: map[string][]any{
				"FetchExpandedPostings": {v, true},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchExpandedPostings(ctx, bID, []*labels.Matcher{matcher}, "")
			},
		},
		"[FetchExpandedPostings] should not fallback when all hit on l1": {
			m1ExpectedCalls: map[string][][]any{
				"FetchExpandedPostings": {{bID, []*labels.Matcher{matcher}}},
			},
			m2ExpectedCalls: map[string][][]any{},
			m1MockedCalls: map[string][]any{
				"FetchExpandedPostings": {[]byte{}, true},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchExpandedPostings(ctx, bID, []*labels.Matcher{matcher}, "")
			},
		},
		"[FetchExpandedPostings] m1 doesn't enable expanded postings": {
			m1ExpectedCalls: map[string][][]any{},
			m2ExpectedCalls: map[string][][]any{
				"FetchExpandedPostings": {{bID, []*labels.Matcher{matcher}}},
			},
			m1MockedCalls: map[string][]any{},
			m2MockedCalls: map[string][]any{
				"FetchExpandedPostings": {[]byte{}, true},
			},
			enabledItems: [][]string{
				{storecache.CacheTypePostings},
				{},
			},
			call: func(cache storecache.IndexCache) {
				cache.FetchExpandedPostings(ctx, bID, []*labels.Matcher{matcher}, "")
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if tc.enabledItems == nil {
				tc.enabledItems = [][]string{{}, {}}
			}
			m1 := newMockIndexCache(tc.m1MockedCalls)
			m2 := newMockIndexCache(tc.m2MockedCalls)
			reg := prometheus.NewRegistry()
			c := newMultiLevelCache(reg, cfg, tc.enabledItems, m1, m2)
			tc.call(c)
			mlc := c.(*multiLevelCache)
			// Wait until async operation finishes.
			mlc.backfillProcessor.Stop()
			// Sort call parameters to make test deterministic.
			for k := range m1.calls {
				switch k {
				case "StorePostings":
					sort.Slice(m1.calls[k], func(i, j int) bool {
						lbl1 := m1.calls[k][i][1].(labels.Label)
						lbl2 := m1.calls[k][j][1].(labels.Label)
						return lbl1.Name < lbl2.Name
					})
				case "StoreSeries":
					sort.Slice(m1.calls[k], func(i, j int) bool {
						seriesRef1 := m1.calls[k][i][1].(storage.SeriesRef)
						seriesRef2 := m1.calls[k][j][1].(storage.SeriesRef)
						return seriesRef1 < seriesRef2
					})
				}
			}
			require.Equal(t, tc.m1ExpectedCalls, m1.calls)
			require.Equal(t, tc.m2ExpectedCalls, m2.calls)
		})
	}
}

func newMockIndexCache(mockedCalls map[string][]any) *mockIndexCache {
	return &mockIndexCache{
		calls:       map[string][][]any{},
		mockedCalls: mockedCalls,
	}
}

type mockIndexCache struct {
	mtx         sync.Mutex
	calls       map[string][][]any
	mockedCalls map[string][]any
}

func (m *mockIndexCache) StorePostings(blockID ulid.ULID, l labels.Label, v []byte, tenant string) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.calls["StorePostings"] = append(m.calls["StorePostings"], []any{blockID, l, v})
}

func (m *mockIndexCache) FetchMultiPostings(_ context.Context, blockID ulid.ULID, keys []labels.Label, tenant string) (hits map[labels.Label][]byte, misses []labels.Label) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.calls["FetchMultiPostings"] = append(m.calls["FetchMultiPostings"], []any{blockID, keys})
	if m, ok := m.mockedCalls["FetchMultiPostings"]; ok {
		return m[0].(map[labels.Label][]byte), m[1].([]labels.Label)
	}

	return map[labels.Label][]byte{}, keys
}

func (m *mockIndexCache) StoreExpandedPostings(blockID ulid.ULID, matchers []*labels.Matcher, v []byte, tenant string) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.calls["StoreExpandedPostings"] = append(m.calls["StoreExpandedPostings"], []any{blockID, matchers, v})
}

func (m *mockIndexCache) FetchExpandedPostings(_ context.Context, blockID ulid.ULID, matchers []*labels.Matcher, tenant string) ([]byte, bool) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.calls["FetchExpandedPostings"] = append(m.calls["FetchExpandedPostings"], []any{blockID, matchers})
	if m, ok := m.mockedCalls["FetchExpandedPostings"]; ok {
		return m[0].([]byte), m[1].(bool)
	}

	return []byte{}, false
}

func (m *mockIndexCache) StoreSeries(blockID ulid.ULID, id storage.SeriesRef, v []byte, tenant string) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.calls["StoreSeries"] = append(m.calls["StoreSeries"], []any{blockID, id, v})
}

func (m *mockIndexCache) FetchMultiSeries(_ context.Context, blockID ulid.ULID, ids []storage.SeriesRef, tenant string) (hits map[storage.SeriesRef][]byte, misses []storage.SeriesRef) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.calls["FetchMultiSeries"] = append(m.calls["FetchMultiSeries"], []any{blockID, ids})
	if m, ok := m.mockedCalls["FetchMultiSeries"]; ok {
		return m[0].(map[storage.SeriesRef][]byte), m[1].([]storage.SeriesRef)
	}

	return map[storage.SeriesRef][]byte{}, ids
}

const (
	unmappedKeyTestLabelName  = "job"
	unmappedKeyTestLabelValue = "unmapped-key-test-value"
	unmappedKeyTestTenant     = "user-1"
	unmappedKeyTestTimeout    = 30 * time.Second
)

// Test_MultiLevelCache_PostingsKeyOutlivesMapping verifies that the multi-level
// cache does not read a postings key after the caller returns. A postings key
// can point into the memory-mapped index-header of a block, which is unmapped
// once the block is closed, while the multi-level cache stores entries on the
// backfill goroutines later on.
func Test_MultiLevelCache_PostingsKeyOutlivesMapping(t *testing.T) {
	ctx := context.Background()
	blockID := ulid.MustNew(1, nil)
	postings := []byte("postings")

	testCases := map[string]struct {
		// call runs the operation under test with a key that aliases the mapping.
		// l1 is the second level of the cache.
		call func(c storecache.IndexCache, key labels.Label, l1 *mmapKeyRecordingCache)
	}{
		"StorePostings": {
			call: func(c storecache.IndexCache, key labels.Label, _ *mmapKeyRecordingCache) {
				c.StorePostings(blockID, key, postings, unmappedKeyTestTenant)
			},
		},
		"FetchMultiPostings backfill": {
			call: func(c storecache.IndexCache, key labels.Label, l1 *mmapKeyRecordingCache) {
				l1.hit = postings
				hits, misses := c.FetchMultiPostings(ctx, blockID, []labels.Label{key}, unmappedKeyTestTenant)
				require.Len(t, hits, 1)
				require.Empty(t, misses)
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			key, unmap := mmappedLabel(t, unmappedKeyTestLabelName, unmappedKeyTestLabelValue)

			l0, l1 := &mmapKeyRecordingCache{}, &mmapKeyRecordingCache{}
			cfg := MultiLevelIndexCacheConfig{MaxAsyncConcurrency: 1, MaxAsyncBufferSize: 10, MaxBackfillItems: 10}
			c := newMultiLevelCache(prometheus.NewRegistry(), cfg, [][]string{{}, {}}, l0, l1)
			mlc := c.(*multiLevelCache)

			// Occupy the only backfill worker, so that the stores enqueued by the
			// operation under test run only after the mapping is gone.
			started, release := make(chan struct{}), make(chan struct{})
			require.NoError(t, mlc.backfillProcessor.EnqueueAsync(func() {
				close(started)
				<-release
			}))
			<-started

			tc.call(c, key, l1)

			// The caller is done with the key: close the block, unmapping the key.
			unmap()
			close(release)

			stopped := make(chan struct{})
			go func() {
				mlc.backfillProcessor.Stop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-time.After(unmappedKeyTestTimeout):
				t.Fatalf("backfill operations did not finish within %s", unmappedKeyTestTimeout)
			}

			storedCount := 0
			for _, rc := range []*mmapKeyRecordingCache{l0, l1} {
				require.Empty(t, rc.faults, "a postings key was read after its memory was unmapped")
				for _, l := range rc.stored {
					require.Equal(t, labels.Label{Name: unmappedKeyTestLabelName, Value: unmappedKeyTestLabelValue}, l)
				}
				storedCount += len(rc.stored)
			}
			require.Positive(t, storedCount, "no postings were stored")
		})
	}
}

// mmappedLabel returns a label whose Name and Value point into a memory-mapped
// file, as postings keys built from index-header label values do, and a function
// unmapping the file.
func mmappedLabel(t *testing.T, name, value string) (labels.Label, func()) {
	path := filepath.Join(t.TempDir(), "index-header")
	require.NoError(t, os.WriteFile(path, []byte(name+value), 0o600))
	f, err := fileutil.OpenMmapFile(path)
	require.NoError(t, err)

	b := f.Bytes()
	l := labels.Label{
		Name:  unsafe.String(&b[0], len(name)),
		Value: unsafe.String(&b[len(name)], len(value)),
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			require.NoError(t, f.Close())
		}
	})
	return l, func() {
		closed = true
		require.NoError(t, f.Close())
	}
}

// mmapKeyRecordingCache records the postings keys it is asked to store. Reading a
// key whose memory has been unmapped is recorded as a fault instead of crashing
// the test binary.
type mmapKeyRecordingCache struct {
	storecache.IndexCache

	// hit, if set, is returned for every key passed to FetchMultiPostings.
	hit []byte

	mtx    sync.Mutex
	stored []labels.Label
	faults []string
}

func (c *mmapKeyRecordingCache) StorePostings(_ ulid.ULID, l labels.Label, _ []byte, _ string) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if r := recover(); r != nil {
			c.mtx.Lock()
			defer c.mtx.Unlock()
			fault := fmt.Sprint(r)
			if e, ok := r.(interface{ Addr() uintptr }); ok {
				fault = fmt.Sprintf("%s (fault address %#x)", fault, e.Addr())
			}
			c.faults = append(c.faults, fault)
		}
	}()
	copied := labels.Label{Name: strings.Clone(l.Name), Value: strings.Clone(l.Value)}

	c.mtx.Lock()
	defer c.mtx.Unlock()
	c.stored = append(c.stored, copied)
}

func (c *mmapKeyRecordingCache) FetchMultiPostings(_ context.Context, _ ulid.ULID, keys []labels.Label, _ string) (map[labels.Label][]byte, []labels.Label) {
	if c.hit == nil {
		return map[labels.Label][]byte{}, keys
	}
	hits := make(map[labels.Label][]byte, len(keys))
	for _, k := range keys {
		hits[k] = c.hit
	}
	return hits, nil
}

func Test_copyPostingsKey(t *testing.T) {
	for _, l := range []labels.Label{
		{Name: "job", Value: "api"},
		{Name: "job", Value: ""},
		{Name: "", Value: "api"},
		{Name: "", Value: ""},
	} {
		c := copyPostingsKey(l)
		require.Equal(t, l, c)
		for _, s := range []string{c.Name, c.Value} {
			if len(s) == 0 {
				continue
			}
			p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
			for _, orig := range []string{l.Name, l.Value} {
				if len(orig) == 0 {
					continue
				}
				o := uintptr(unsafe.Pointer(unsafe.StringData(orig)))
				require.False(t, p >= o && p < o+uintptr(len(orig)), "copy of %v shares memory with the original", l)
			}
		}
	}
}

func Test_MultiLevelCache_FetchMultiPostingsBackfillLimit(t *testing.T) {
	const (
		maxBackfillItems = 2
		numHits          = 5
	)
	ctx := context.Background()
	blockID := ulid.MustNew(1, nil)

	keys := make([]labels.Label, 0, numHits)
	for i := 0; i < numHits; i++ {
		keys = append(keys, labels.Label{Name: unmappedKeyTestLabelName, Value: fmt.Sprintf("value-%d", i)})
	}
	l0, l1 := &mmapKeyRecordingCache{}, &mmapKeyRecordingCache{hit: []byte("postings")}
	reg := prometheus.NewRegistry()
	cfg := MultiLevelIndexCacheConfig{MaxAsyncConcurrency: 1, MaxAsyncBufferSize: 10, MaxBackfillItems: maxBackfillItems}
	c := newMultiLevelCache(reg, cfg, [][]string{{}, {}}, l0, l1)

	hits, misses := c.FetchMultiPostings(ctx, blockID, keys, unmappedKeyTestTenant)
	require.Len(t, hits, numHits)
	require.Empty(t, misses)
	c.(*multiLevelCache).backfillProcessor.Stop()

	require.Len(t, l0.stored, maxBackfillItems)
	for _, l := range l0.stored {
		require.Contains(t, keys, l)
	}
	require.Equal(t, float64(numHits-maxBackfillItems), promtestutil.ToFloat64(c.(*multiLevelCache).backfillDroppedItems[storecache.CacheTypePostings]))
}
