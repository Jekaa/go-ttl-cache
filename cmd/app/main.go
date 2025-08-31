package main

import (
	"container/heap"
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"sync/atomic"
	"time"
)

// Cache интерфейс для кеша
type Cache[V any] interface {
	Get(ctx context.Context, key string) (V, bool)
	Set(ctx context.Context, key string, value V, ttl time.Duration)
	Delete(ctx context.Context, key string)
	Stats() CacheStats
	Stop()
}

// CacheStats статистика кеша
type CacheStats struct {
	Hits       uint64
	Misses     uint64
	ShardStats []ShardStats
}

// ShardStats статистика шарда
type ShardStats struct {
	ItemsCount int
	QueueSize  int
}

// Item представляет элемент кэша
type Item[V any] struct {
	key        string
	value      V
	expiration int64
	index      int
}

// ExpirationQueue реализует кучу для приоритетной очереди истечения TTL
type ExpirationQueue[V any] []*Item[V]

func (eq ExpirationQueue[V]) Len() int { return len(eq) }

func (eq ExpirationQueue[V]) Less(i, j int) bool {
	return eq[i].expiration < eq[j].expiration
}

func (eq ExpirationQueue[V]) Swap(i, j int) {
	eq[i], eq[j] = eq[j], eq[i]
	eq[i].index = i
	eq[j].index = j
}

func (eq *ExpirationQueue[V]) Push(x interface{}) {
	n := len(*eq)
	item := x.(*Item[V])
	item.index = n
	*eq = append(*eq, item)
}

func (eq *ExpirationQueue[V]) Pop() interface{} {
	old := *eq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*eq = old[0 : n-1]
	return item
}

// Shard представляет один шард кэша
type Shard[V any] struct {
	items     map[string]*Item[V]
	queue     ExpirationQueue[V]
	mu        sync.RWMutex
	stopChan  chan struct{}
	wg        sync.WaitGroup
	hits      uint64
	misses    uint64
	itemPool  sync.Pool
}

// NewShard создает новый шард
func NewShard[V any]() *Shard[V] {
	s := &Shard[V]{
		items:    make(map[string]*Item[V]),
		queue:    make(ExpirationQueue[V], 0),
		stopChan: make(chan struct{}),
		itemPool: sync.Pool{
			New: func() interface{} { return new(Item[V]) },
		},
	}
	heap.Init(&s.queue)

	s.wg.Add(1)
	go s.cleanupExpired()

	return s
}

// Set добавляет элемент в шард
func (s *Shard[V]) Set(key string, value V, ttl time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	expiration := time.Now().Add(ttl).UnixNano()

	if existing, exists := s.items[key]; exists {
		// Обновляем существующий элемент
		existing.value = value
		existing.expiration = expiration
		heap.Fix(&s.queue, existing.index)
	} else {
		// Создаем новый элемент из пула
		item := s.itemPool.Get().(*Item[V])
		item.key = key
		item.value = value
		item.expiration = expiration

		s.items[key] = item
		heap.Push(&s.queue, item)
	}
}

// Get получает элемент из шарда
func (s *Shard[V]) Get(key string) (V, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var zero V
	item, exists := s.items[key]
	if !exists {
		atomic.AddUint64(&s.misses, 1)
		return zero, false
	}

	now := time.Now().UnixNano()
	if item.expiration <= now {
		atomic.AddUint64(&s.misses, 1)
		return zero, false
	}

	atomic.AddUint64(&s.hits, 1)
	return item.value, true
}

// Delete удаляет элемент из шарда
func (s *Shard[V]) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if item, exists := s.items[key]; exists {
		heap.Remove(&s.queue, item.index)
		delete(s.items, key)
		// Возвращаем в пул
		s.itemPool.Put(item)
	}
}

// cleanupExpired периодически удаляет истекшие элементы
func (s *Shard[V]) cleanupExpired() {
	defer s.wg.Done()

	ticker := time.NewTicker(500 * time.Millisecond) // Более частый интервал
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.removeExpired()
		case <-s.stopChan:
			s.removeAllExpired() // Очищаем все при остановке
			return
		}
	}
}

// removeExpired удаляет все истекшие элементы
func (s *Shard[V]) removeExpired() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UnixNano()
	for s.queue.Len() > 0 && s.queue[0].expiration <= now {
		item := heap.Pop(&s.queue).(*Item[V])
		delete(s.items, item.key)
		s.itemPool.Put(item)
	}
}

// removeAllExpired удаляет все элементы при остановке
func (s *Shard[V]) removeAllExpired() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for s.queue.Len() > 0 {
		item := heap.Pop(&s.queue).(*Item[V])
		delete(s.items, item.key)
		s.itemPool.Put(item)
	}
}

// Stop останавливает cleanup горутину
func (s *Shard[V]) Stop() {
	close(s.stopChan)
	s.wg.Wait()
}

// Stats возвращает статистику шарда
func (s *Shard[V]) Stats() ShardStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return ShardStats{
		ItemsCount: len(s.items),
		QueueSize:  s.queue.Len(),
	}
}

// GetStats возвращает полную статистику шарда
func (s *Shard[V]) GetStats() (ShardStats, uint64, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return ShardStats{
			ItemsCount: len(s.items),
			QueueSize:  s.queue.Len(),
		},
		atomic.LoadUint64(&s.hits),
		atomic.LoadUint64(&s.misses)
}

// ShardedCache представляет шардированный кэш
type ShardedCache[V any] struct {
	shards []*Shard[V]
	count  uint32
}

// NewShardedCache создает новый шардированный кэш
func NewShardedCache[V any](shardCount uint32) *ShardedCache[V] {
	if shardCount == 0 {
		shardCount = 32
	}

	cache := &ShardedCache[V]{
		shards: make([]*Shard[V], shardCount),
		count:  shardCount,
	}

	for i := uint32(0); i < shardCount; i++ {
		cache.shards[i] = NewShard[V]()
	}

	return cache
}

// getShardIndex возвращает индекс шарда для ключа
func (sc *ShardedCache[V]) getShardIndex(key string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(key))
	return h.Sum32() % sc.count
}

// Set добавляет элемент в кэш
func (sc *ShardedCache[V]) Set(ctx context.Context, key string, value V, ttl time.Duration) {
	select {
	case <-ctx.Done():
		return
	default:
		shardIndex := sc.getShardIndex(key)
		sc.shards[shardIndex].Set(key, value, ttl)
	}
}

// Get получает элемент из кэша
func (sc *ShardedCache[V]) Get(ctx context.Context, key string) (V, bool) {
	select {
	case <-ctx.Done():
		var zero V
		return zero, false
	default:
		shardIndex := sc.getShardIndex(key)
		return sc.shards[shardIndex].Get(key)
	}
}

// Delete удаляет элемент из кэша
func (sc *ShardedCache[V]) Delete(ctx context.Context, key string) {
	select {
	case <-ctx.Done():
		return
	default:
		shardIndex := sc.getShardIndex(key)
		sc.shards[shardIndex].Delete(key)
	}
}

// Stop останавливает все шарды
func (sc *ShardedCache[V]) Stop() {
	for _, shard := range sc.shards {
		shard.Stop()
	}
}

// Stats возвращает статистику по кэшу
func (sc *ShardedCache[V]) Stats() CacheStats {
	stats := CacheStats{
		ShardStats: make([]ShardStats, len(sc.shards)),
	}

	var totalHits, totalMisses uint64

	for i, shard := range sc.shards {
		shardStats, hits, misses := shard.GetStats()
		stats.ShardStats[i] = shardStats
		totalHits += hits
		totalMisses += misses
	}

	stats.Hits = totalHits
	stats.Misses = totalMisses

	return stats
}

// SimpleCache простая нешардированная реализация для сравнения
type SimpleCache[V any] struct {
	shard *Shard[V]
}

// NewSimpleCache создает простой кэш
func NewSimpleCache[V any]() *SimpleCache[V] {
	return &SimpleCache[V]{
		shard: NewShard[V](),
	}
}

func (sc *SimpleCache[V]) Set(ctx context.Context, key string, value V, ttl time.Duration) {
	select {
	case <-ctx.Done():
		return
	default:
		sc.shard.Set(key, value, ttl)
	}
}

func (sc *SimpleCache[V]) Get(ctx context.Context, key string) (V, bool) {
	select {
	case <-ctx.Done():
		var zero V
		return zero, false
	default:
		return sc.shard.Get(key)
	}
}

func (sc *SimpleCache[V]) Delete(ctx context.Context, key string) {
	select {
	case <-ctx.Done():
		return
	default:
		sc.shard.Delete(key)
	}
}

func (sc *SimpleCache[V]) Stop() {
	sc.shard.Stop()
}

func (sc *SimpleCache[V]) Stats() CacheStats {
	shardStats, hits, misses := sc.shard.GetStats()
	return CacheStats{
		Hits:   hits,
		Misses: misses,
		ShardStats: []ShardStats{shardStats},
	}
}

// Пример использования
func main() {
	// Создаем кэш с 16 шардами
	cache := NewShardedCache[string](16)
	defer cache.Stop()

	ctx := context.Background()

	// Добавляем элементы
	cache.Set(ctx, "key1", "value1", 5*time.Second)
	cache.Set(ctx, "key2", "value2", 10*time.Second)
	cache.Set(ctx, "key3", "value3", time.Minute)

	// Получаем элементы
	if val, found := cache.Get(ctx, "key1"); found {
		fmt.Printf("Found key1: %v\n", val)
	}

	// Удаляем элемент
	cache.Delete(ctx, "key2")

	// Выводим статистику
	stats := cache.Stats()
	fmt.Printf("Cache statistics:\n")
	fmt.Printf("Hits: %d, Misses: %d, Hit Ratio: %.2f%%\n",
		stats.Hits, stats.Misses,
		float64(stats.Hits)/float64(stats.Hits+stats.Misses)*100)

	for i, shardStat := range stats.ShardStats {
		fmt.Printf("Shard %d: %d items, %d in queue\n",
			i, shardStat.ItemsCount, shardStat.QueueSize)
	}

	// Ждем немного и проверяем истечение TTL
	time.Sleep(6 * time.Second)
	if _, found := cache.Get(ctx, "key1"); !found {
		fmt.Println("key1 expired as expected")
	}

	// Пример с простым кэшем
	simpleCache := NewSimpleCache[int]()
	defer simpleCache.Stop()

	simpleCache.Set(ctx, "test", 42, time.Second)
	if val, found := simpleCache.Get(ctx, "test"); found {
		fmt.Printf("Simple cache value: %d\n", val)
	}
}