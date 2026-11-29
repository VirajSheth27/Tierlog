// Package tiered implements the object-storage side of tiered storage: object
// key naming, segment upload, the remote segment reader and its chunk cache.
package tiered

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
)

// Object suffixes; a segment is stored as two objects sharing a key prefix.
const (
	LogSuffix   = ".log"
	IndexSuffix = ".index"
)

// SegmentKey builds the key prefix for one upload attempt:
//
//	{topic}/{partition}/{base:020}-{end:020}-e{leaderEpoch}-{uuid}
//
// The random suffix makes every attempt write fresh objects, so a
// half-finished earlier attempt can never be mistaken for a complete one.
// Unreferenced attempts are removed by the controller's orphan cleanup.
func SegmentKey(topic string, partition int32, base, end int64, epoch int32) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s/%d/%020d-%020d-e%d-%s", topic, partition, base, end, epoch, hex.EncodeToString(b[:]))
}

// PartitionPrefix is the key prefix of every object of a partition.
func PartitionPrefix(topic string, partition int32) string {
	return fmt.Sprintf("%s/%d/", topic, partition)
}

// KeyPrefixOf strips the .log/.index suffix from an object key ("" if the
// key is not a segment object).
func KeyPrefixOf(objectKey string) string {
	for _, s := range []string{LogSuffix, IndexSuffix} {
		if strings.HasSuffix(objectKey, s) {
			return strings.TrimSuffix(objectKey, s)
		}
	}
	return ""
}
