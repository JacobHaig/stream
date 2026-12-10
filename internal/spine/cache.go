package spine

import "container/list"

// cacheKey names one block of one run.
type cacheKey struct {
	run uint64
	blk uint32
}

// blockCache holds decoded blocks up to a byte budget, newest use first. A
// budget in bytes rather than in blocks is what the plan asks for: the
// resident set must be bounded by memory, not by a count of objects whose
// size varies.
//
// A block handed out stays valid after it is evicted, because the caller's
// strings keep its bytes alive. Eviction frees only the cache's own
// reference.
type blockCache struct {
	budget int64
	used   int64
	ll     *list.List
	m      map[cacheKey]*list.Element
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
	if c == nil || c.budget <= 0 || int64(len(buf)) > c.budget {
		return
	}
	if el, ok := c.m[k]; ok {
		c.ll.MoveToFront(el)
		return
	}
	el := c.ll.PushFront(&cacheItem{key: k, buf: buf})
	c.m[k] = el
	c.used += int64(len(buf))
	for c.used > c.budget {
		back := c.ll.Back()
		if back == nil {
			return
		}
		it := back.Value.(*cacheItem)
		c.ll.Remove(back)
		delete(c.m, it.key)
		c.used -= int64(len(it.buf))
	}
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
		}
		el = next
	}
}

// clear empties the cache, for a cold measurement.
func (c *blockCache) clear() {
	if c == nil {
		return
	}
	c.ll.Init()
	clear(c.m)
	c.used = 0
}
