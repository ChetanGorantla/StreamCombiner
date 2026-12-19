package main

// murmur2 is Kafka's murmur2 (org.apache.kafka.common.utils.Utils.murmur2),
// the hash behind the Java client's default partitioner.
func murmur2(data []byte) int32 {
	const (
		seed uint32 = 0x9747b28c
		m    uint32 = 0x5bd1e995
		r           = 24
	)
	length := len(data)
	h := seed ^ uint32(length)
	n4 := length / 4
	for i := 0; i < n4; i++ {
		j := i * 4
		k := uint32(data[j]) | uint32(data[j+1])<<8 | uint32(data[j+2])<<16 | uint32(data[j+3])<<24
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}
	tail := n4 * 4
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

// partitionFor is the one shared partitioning function (HANDOFF.md 3.2):
// murmur2(id) % N, with Kafka's toPositive (mask the sign bit) so the result
// matches the Java client's default partitioner for the same key bytes.
func partitionFor(id []byte, numPartitions int) int32 {
	return int32((uint32(murmur2(id)) & 0x7fffffff) % uint32(numPartitions))
}
