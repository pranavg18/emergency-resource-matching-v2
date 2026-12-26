// Package contract holds the rules of the storage layer's HTTP contract that
// the coordinator and the storage node both apply: the key format, the shard
// hash, the content hash, the timestamp format and the integer range.
//
// Each rule is defined in the contract document exactly enough to be
// reimplemented in any language; the worked examples there are checked by
// this package's tests.
package contract

import (
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"math/big"
	"regexp"
	"time"
)

// ShardCount is the number of shards. Fixed by the assignment.
const ShardCount = 3

// MaxInteger is the largest integer accepted anywhere: the range of a SQLite
// INTEGER column.
const MaxInteger = math.MaxInt64

// Go's `$` matches only at the very end of the text, unlike Python's, which
// also matches before a trailing newline.
var keyPattern = regexp.MustCompile(
	`^(request|resource):[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// GenerationHeader carries the coordinator's generation on every call to a
// storage node.
const GenerationHeader = "X-Coordinator-Generation"

// StoreHeader names the database a call to a storage node is meant for. A node
// can lose its disk and be back at the same address at once, before anyone
// knows. What it answered then would be wrong, so it refuses such a call.
const StoreHeader = "X-Store-ID"

// WritesHeader comes with StoreHeader and says how many changes that database
// has counted at least. One that has counted fewer is an older copy of it, such
// as a backup that was put back.
const WritesHeader = "X-Store-Writes"

// ScanPrefixes are the only prefixes a scan accepts.
var ScanPrefixes = []string{"request:", "resource:"}

// ValidKey reports whether key is `request:<uuid>` or `resource:<uuid>`.
func ValidKey(key string) bool {
	return keyPattern.MatchString(key)
}

// ValidPrefix reports whether prefix is one of ScanPrefixes.
func ValidPrefix(prefix string) bool {
	for _, p := range ScanPrefixes {
		if prefix == p {
			return true
		}
	}
	return false
}

// ShardFor returns the shard that owns key: the MD5 digest of the key's UTF-8
// bytes, read as an unsigned big-endian 128-bit integer, modulo shards.
func ShardFor(key string, shards int) int {
	sum := md5.Sum([]byte(key))
	n := new(big.Int).SetBytes(sum[:])
	return int(n.Mod(n, big.NewInt(int64(shards))).Int64())
}

// ContentHash is the SHA-256 of the value's UTF-8 bytes as 64 lowercase hex
// characters. Go strings are bytes, so this hashes exactly what was stored.
func ContentHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// The trailing Z is a literal: the time is always formatted in UTC.
const timestampLayout = "2006-01-02T15:04:05.000Z"

var timestampPattern = regexp.MustCompile(
	`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z$`)

// FormatTime renders t as RFC 3339 in UTC with exactly three fractional
// digits. Sub-millisecond time is truncated, as Python's isoformat does.
func FormatTime(t time.Time) string {
	return t.UTC().Format(timestampLayout)
}

// Now is the current time in the contract's format.
func Now() string {
	return FormatTime(time.Now())
}

// ValidTimestamp reports whether s has the contract's timestamp format.
func ValidTimestamp(s string) bool {
	return timestampPattern.MatchString(s)
}
