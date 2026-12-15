package spine

import "container/list"

// cacheKey names one block of one run.
type cacheKey struct {
	run uint64
	blk uint32
}

// cacheFreeSlots is how many evicted block buffers the cache keeps to hand
// back to the next read. It is counted by Options.Footprint.
//
// Without it a point lookup allocates a block for every miss. A lookup
// misses nearly always once the spine is much larger than the cache (1.6%
// hit rate over a 2 GiB spine behind a 32 MiB cache), so three hundred
// thousand lookups allocated and freed about 13 GiB of blocks. The
// collector reclaims that, but the scavenger returns the spans to the
// operating system slowly and on purpose, so tens of megabytes of
// already-freed blocks sat in the resident set and put peak memory over
// the budget. A handful of slots is enough: a lookup has one or two blocks
// in hand at a time.
const cacheFreeSlots = 8

// blockCache holds decoded blocks up to a byte budget, newest use first. A
// budget in bytes rather than in blocks is what the plan asks for: the
// resident set must be bounded by memory, not by a count of objects whose
// size varies.
//
// A block the cache hands out is read and copied from before the call that
// read it returns, and never held past it: runReader.lookup copies the rows
// it keeps. That is what lets an evicted buffer be handed to the next read
// instead of being left to the collector.
type blockCache struct {
	budget int64
	used   int64
	// pinned is the bytes of run filters held against the budget. Blocks
	// get what the filters leave.
	pinned int64
	ll     *list.List
	m      map[cacheKey]*list.Element
	free   [][]byte
	hits   int64
	misses int64
}

type cacheItem struct {
	key cacheKey
	buf []byte
}

func newBlockCache(budget int64) *blockCache {
	return &blockCache{budget: budget, ll: list.New(), m: map[cacheKey]*list.Element{}}
}

func (c *blockCache) get(k cacheKey) ([]byte, bool) {
	if c == nil || c.budget <= 0 {
		return nil, false
	}
	el, ok := c.m[k]
	if !ok {
		c.misses++
		return nil, false
	}
	c.hits++
	c.ll.MoveToFront(el)
	return el.Value.(*cacheItem).buf, true
}

func (c *blockCache) put(k cacheKey, buf []byte) {
	if c == nil || c.budget <= 0 || int64(len(buf)) > c.budget-c.pinned {
		return
	}
	if el, ok := c.m[k]; ok {
		c.ll.MoveToFront(el)
		return
	}
	el := c.ll.PushFront(&cacheItem{key: k, buf: buf})
	c.m[k] = el
	c.used += int64(len(buf))
	c.evict()
}

// filterShare is the part of the cache budget run filters may hold: half.
// A filter byte saves more reads than a block byte, since a filter speaks
// for every key of its run, but a cache left with no blocks would send
// every probe that does pass a filter to the disk.
const filterShare = 2

// pin holds bytes of a run filter against the budget, evicting blocks to
// make room. It refuses once filters would hold more than their share, and
// the run is then read without its filter.
func (cache *blockCache) pin(bytes int64) bool {
	if cache == nil || cache.pinned+bytes > cache.budget/filterShare {
		return false
	}
	cache.reserve(bytes)
	return true
}

// reserve holds bytes for the filter a run writer is building, evicting
// blocks to make room. Unlike pin it never refuses: a run is written with
// its filter whatever the cache holds, so that its bytes depend on its keys
// alone. Only when filters outgrow the whole budget does the spine hold
// more than Footprint.
func (cache *blockCache) reserve(bytes int64) {
	if cache == nil {
		return
	}
	cache.pinned += bytes
	cache.evict()
}

// unpin gives back what pin or reserve held.
func (cache *blockCache) unpin(bytes int64) {
	if cache != nil {
		cache.pinned -= bytes
	}
}

// evict drops the least recently used blocks until blocks and filters fit
// the budget together.
func (cache *blockCache) evict() {
	for cache.used+cache.pinned > cache.budget {
		back := cache.ll.Back()
		if back == nil {
			return
		}
		item := back.Value.(*cacheItem)
		cache.ll.Remove(back)
		delete(cache.m, item.key)
		cache.used -= int64(len(item.buf))
		cache.recycle(item.buf)
	}
}

// take returns a buffer of n bytes, reusing one the cache has evicted when
// it can. The bytes are not zeroed: every caller fills the whole buffer
// from the file before reading it.
func (c *blockCache) take(n int) []byte {
	if c != nil {
		for i := len(c.free) - 1; i >= 0; i-- {
			if cap(c.free[i]) >= n {
				buf := c.free[i]
				c.free[i] = c.free[len(c.free)-1]
				c.free = c.free[:len(c.free)-1]
				return buf[:n]
			}
		}
	}
	return make([]byte, n)
}

// recycle keeps an evicted buffer for the next read, up to a few slots.
func (c *blockCache) recycle(buf []byte) {
	if c == nil || len(c.free) >= cacheFreeSlots {
		return
	}
	c.free = append(c.free, buf)
}

// drop forgets every block of one run, so its file can be deleted and its
// memory released.
func (c *blockCache) drop(run uint64) {
	if c == nil {
		return
	}
	for el := c.ll.Front(); el != nil; {
		next := el.Next()
		if it := el.Value.(*cacheItem); it.key.run == run {
			c.ll.Remove(el)
			delete(c.m, it.key)
			c.used -= int64(len(it.buf))
			c.recycle(it.buf)
		}
		el = next
	}
}

// clear empties the cache, for a cold measurement. The buffers go to the
// free slots, so emptying the cache before every lookup measures a cold
// cache and not the allocator.
func (c *blockCache) clear() {
	if c == nil {
		return
	}
	for el := c.ll.Front(); el != nil; el = el.Next() {
		c.recycle(el.Value.(*cacheItem).buf)
	}
	c.ll.Init()
	clear(c.m)
	c.used = 0
}
