package spine

import "math/bits"

// A run carries a Bloom filter over the (key group, key) pairs it holds, so
// a lookup skips a run that cannot hold its key instead of searching the
// run's index and decoding a block to find nothing.
//
// # Sizing
//
// The filter spends at least bloomBitsPerKey bits on each distinct key and
// sets bloomProbes bits per key. Ten bits and seven probes give a
// false-positive rate of 0.82%, the classic optimum (1-e^(-7/10))^7. The
// rate is chosen against what a false positive costs: one wasted probe of
// the run, the probe every run cost before the filter. A lookup across R
// runs that do not hold the key then makes 0.0082 R wasted probes instead
// of R. Going to 0.1% would take fifteen bits a key, half as much memory
// again, to save under one wasted probe in a hundred lookups across ten
// runs, while the probe of the run that does hold the key is unchanged.
//
// The filter's length is a power of two, so the real spend is between ten
// and twenty bits a key and the rate between 0.82% and about 0.02%. A
// power of two is what lets a writer size the filter before it knows the
// key count: it sizes for an upper bound, then folds the filter in half,
// by OR-ing the top half into the bottom half, until it is the size the
// real count asks for. A bit position is a hash masked to the length, so
// a folded filter is bit for bit the filter that would have been built at
// the smaller size. The bytes of a run's filter are therefore a function
// of the keys it holds and nothing else: not of the bound, not of how the
// runs were split, not of the core count.
const (
	bloomBitsPerKey = 10
	bloomProbes     = 7
	// bloomMinBytes keeps a run of one key from having a filter of one
	// byte, which every key would pass.
	bloomMinBytes = 8
)

// bloomFilter is a filter's bits, little-endian within each byte. Its
// length is a power of two and at least bloomMinBytes.
type bloomFilter []byte

// newBloomFilter returns an empty filter for up to keys distinct keys.
func newBloomFilter(keys int64) bloomFilter { return make(bloomFilter, bloomBytes(keys)) }

// bloomBytes is the length of the filter for keys distinct keys.
func bloomBytes(keys int64) int {
	want := (max(keys, 1)*bloomBitsPerKey + 7) / 8
	return max(bloomMinBytes, 1<<bits.Len64(uint64(want-1)))
}

// filterHash is the filter's hash of a key: FNV-1a 64 over the key group's
// two bytes and the key, then the murmur3 finalizer. FNV-1a alone would do
// for a hash table, but GroupOf already takes its low bits from the same
// FNV-1a of the key, and a run holds a narrow range of key groups, so
// without the finalizer those bits would hardly vary within a run. It is
// specified here, not taken from hash/maphash, because a filter is written
// to disk and must hash the same in every process.
func filterHash(group uint16, key string) uint64 {
	const (
		fnvOffset = 14695981039346656037
		fnvPrime  = 1099511628211
	)
	hash := uint64(fnvOffset)
	hash = (hash ^ uint64(group&0xFF)) * fnvPrime
	hash = (hash ^ uint64(group>>8)) * fnvPrime
	for index := 0; index < len(key); index++ {
		hash = (hash ^ uint64(key[index])) * fnvPrime
	}
	hash ^= hash >> 33
	hash *= 0xff51afd7ed558ccd
	hash ^= hash >> 33
	hash *= 0xc4ceb9fe1a85ec53
	hash ^= hash >> 33
	return hash
}

// bloomStep is the stride between a key's probes, by double hashing
// (Kirsch and Mitzenmacher): probe i is hash + i*step. The step is the
// hash rotated by half, made odd so that its multiples reach every bit of
// a power-of-two filter.
func bloomStep(hash uint64) uint64 { return bits.RotateLeft64(hash, 32) | 1 }

func (filter bloomFilter) add(hash uint64) {
	mask := uint64(len(filter))*8 - 1
	step := bloomStep(hash)
	for probe := 0; probe < bloomProbes; probe++ {
		position := hash & mask
		filter[position>>3] |= 1 << (position & 7)
		hash += step
	}
}

// mayContain reports whether the key with this hash may be in the filter.
// False means it is not. probes is the count the run was written with.
func (filter bloomFilter) mayContain(hash uint64, probes int) bool {
	mask := uint64(len(filter))*8 - 1
	step := bloomStep(hash)
	for probe := 0; probe < probes; probe++ {
		position := hash & mask
		if filter[position>>3]&(1<<(position&7)) == 0 {
			return false
		}
		hash += step
	}
	return true
}

// foldTo halves the filter until it is the size keys distinct keys ask
// for, and returns it. It never grows a filter.
func (filter bloomFilter) foldTo(keys int64) bloomFilter {
	want := bloomBytes(keys)
	for len(filter) > want {
		half := len(filter) / 2
		for index := range half {
			filter[index] |= filter[half+index]
		}
		filter = filter[:half]
	}
	return filter
}
