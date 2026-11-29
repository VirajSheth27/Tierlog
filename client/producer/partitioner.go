package producer

import "sync/atomic"

// Murmur2 is Kafka's murmur2 hash, so keys map to the same partitions as in
// Kafka's default partitioner.
func Murmur2(data []byte) int32 {
	const (
		seed uint32 = 0x9747b28c
		m    uint32 = 0x5bd1e995
		r           = 24
	)
	length := len(data)
	h := seed ^ uint32(length)
	n4 := length / 4
	for i := 0; i < n4; i++ {
		i4 := i * 4
		k := uint32(data[i4]) | uint32(data[i4+1])<<8 | uint32(data[i4+2])<<16 | uint32(data[i4+3])<<24
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}
	tail := length &^ 3
	switch length % 4 {
	case 3:
		h ^= uint32(data[tail+2]) << 16
		fallthrough
	case 2:
		h ^= uint32(data[tail+1]) << 8
		fallthrough
	case 1:
		h ^= uint32(data[tail])
		h *= m
	}
	h ^= h >> 13
	h *= m
	h ^= h >> 15
	return int32(h)
}

// Partitioner picks a partition for a record.
type Partitioner interface {
	Partition(key []byte, numPartitions int) int32
}

// DefaultPartitioner hashes keyed records with murmur2 and spreads unkeyed
// records round-robin.
type DefaultPartitioner struct {
	counter atomic.Uint32
}

// Partition implements Partitioner.
func (d *DefaultPartitioner) Partition(key []byte, n int) int32 {
	if n <= 0 {
		return 0
	}
	if key == nil {
		return int32((d.counter.Add(1) - 1) % uint32(n))
	}
	return (Murmur2(key) & 0x7fffffff) % int32(n)
}
