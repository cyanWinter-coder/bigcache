package bigcache

import (
	"testing"
	"time"
)

func TestEncodeDecode(t *testing.T) {
	// given
	now := uint64(time.Now().Unix())
	hash := uint64(42)
	key := "key"
	data := []byte("data")
	buffer := make([]byte, 100)

	// when
	wrapped := wrapEntry(now, hash, key, data, &buffer)

	// then
	parsed, err := parseEntry(wrapped)
	noError(t, err)
	assertEqual(t, key, parsed.key)
	assertEqual(t, hash, parsed.hash)
	assertEqual(t, now, parsed.timestamp)
	assertEqual(t, data, parsed.value)
	assertEqual(t, entryVersionV1, wrapped[versionOffset])
	assertEqual(t, 100, len(buffer))
}

func TestAllocateBiggerBuffer(t *testing.T) {
	//given
	now := uint64(time.Now().Unix())
	hash := uint64(42)
	key := "1"
	data := []byte("2")
	buffer := make([]byte, 1)

	// when
	wrapped := wrapEntry(now, hash, key, data, &buffer)

	// then
	parsed, err := parseEntry(wrapped)
	noError(t, err)
	assertEqual(t, key, parsed.key)
	assertEqual(t, hash, parsed.hash)
	assertEqual(t, now, parsed.timestamp)
	assertEqual(t, data, parsed.value)
	assertEqual(t, headersSizeInBytes+2, len(buffer))
}
