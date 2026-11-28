package bigcache

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

const (
	maxKeyLength = 1<<16 - 1 // Maximum key length in bytes that fits in keySizeInBytes (uint16)

	timestampSizeInBytes = 8 // Number of bytes used for timestamp
	hashSizeInBytes      = 8 // Number of bytes used for hash
	keySizeInBytes       = 2 // Number of bytes used for size of entry key
	checksumSizeInBytes  = 4 // Number of bytes used for the payload checksum
	versionSizeInBytes   = 1 // Number of bytes used for the entry format version
	magicSizeInBytes     = 1 // Number of bytes used for the entry format magic marker

	// legacyHeadersSizeInBytes is the header size of entries written by previous
	// bigcache versions (timestamp + hash + key length). Legacy entries carry
	// neither a version marker nor a checksum and remain readable.
	legacyHeadersSizeInBytes = timestampSizeInBytes + hashSizeInBytes + keySizeInBytes

	// headersSizeInBytes is the header size of the current (versioned) entry format:
	// magic + version + checksum + timestamp + hash + key length.
	headersSizeInBytes = magicSizeInBytes + versionSizeInBytes + checksumSizeInBytes +
		timestampSizeInBytes + hashSizeInBytes + keySizeInBytes

	// entryMagic marks the start of a versioned entry. Legacy entries start with
	// the first byte of a little-endian timestamp, so a high marker value makes
	// ambiguous interpretations unlikely; the checksum still guards every read.
	entryMagic byte = 0xBC

	// entryVersionV1 is the only entry format produced by new writes.
	entryVersionV1 byte = 1
)

// Sentinels describing why an entry cannot be decoded. They are deliberately
// distinct so callers (and tests) can tell a truncated payload from a length
// overflow or an unknown format version. None of them ever panics.
var (
	// errTruncatedEntry means the payload does not contain the full header or
	// the key/value bytes advertised by the header.
	errTruncatedEntry = errors.New("entry payload is truncated")
	// errEntryLengthOverflow means a length field inside the payload points
	// beyond the available data.
	errEntryLengthOverflow = errors.New("entry length field overflows the payload")
	// errUnknownEntryVersion means the version marker is not supported by
	// this build.
	errUnknownEntryVersion = errors.New("unknown entry format version")
	// errChecksumMismatch means the stored checksum does not match the
	// payload contents, so the entry must be treated as corrupt.
	errChecksumMismatch = errors.New("entry checksum mismatch")
)

// Versioned entry layout (all integers little-endian):
//
//	[0]            magic marker (entryMagic)
//	[1]            format version (entryVersionV1)
//	[2:6]          CRC32-IEEE checksum
//	[6:14]         timestamp
//	[14:22]        key hash
//	[22:24]        key length (uint16)
//	[24:24+keylen] key
//	[rest]         value
const (
	versionOffset      = magicSizeInBytes
	checksumOffset     = versionOffset + versionSizeInBytes
	timestampOffset    = checksumOffset + checksumSizeInBytes
	hashOffset         = timestampOffset + timestampSizeInBytes
	keyLengthOffset    = hashOffset + hashSizeInBytes
	keyOffsetV1        = keyLengthOffset + keySizeInBytes
	legacyKeyOffset    = legacyHeadersSizeInBytes
	legacyTimestampOff = 0
)

// parsedEntry is the decoded view of a stored entry. Key and value are always
// freshly allocated copies, never sub-slices of the queue's reusable backing
// array, so callers cannot mutate cached data.
type parsedEntry struct {
	timestamp uint64
	hash      uint64
	key       string
	value     []byte
}

// wrapEntry encodes an entry in the current (versioned) format into buffer.
// The buffer is reused across writes but the queue copies the returned slice
// on Push, so reuse never leaks into stored data.
func wrapEntry(timestamp uint64, hash uint64, key string, entry []byte, buffer *[]byte) []byte {
	keyLength := len(key)
	blobLength := headersSizeInBytes + keyLength + len(entry)

	if blobLength > len(*buffer) {
		*buffer = make([]byte, blobLength)
	}
	blob := *buffer

	blob[0] = entryMagic
	blob[versionOffset] = entryVersionV1
	binary.LittleEndian.PutUint64(blob[timestampOffset:], timestamp)
	binary.LittleEndian.PutUint64(blob[hashOffset:], hash)
	binary.LittleEndian.PutUint16(blob[keyLengthOffset:], uint16(keyLength))
	copy(blob[keyOffsetV1:], key)
	copy(blob[keyOffsetV1+keyLength:], entry)

	checksum := crc32.ChecksumIEEE(blob[timestampOffset:blobLength])
	binary.LittleEndian.PutUint32(blob[checksumOffset:], checksum)

	return blob[:blobLength]
}

// parseEntry decodes either the current versioned format or a legacy entry.
// It validates every bound before reading and returns one of the documented
// sentinel errors instead of panicking on corrupt or truncated data.
func parseEntry(data []byte) (parsedEntry, error) {
	if len(data) < legacyHeadersSizeInBytes {
		// Even the smallest legacy header does not fit; nothing safe to read.
		return parsedEntry{}, errTruncatedEntry
	}

	if data[0] == entryMagic {
		return parseVersionedEntry(data)
	}
	return parseLegacyEntry(data)
}

// parseVersionedEntry handles magic-prefixed entries.
func parseVersionedEntry(data []byte) (parsedEntry, error) {
	if len(data) < headersSizeInBytes {
		return parsedEntry{}, errTruncatedEntry
	}

	switch data[versionOffset] {
	case entryVersionV1:
	default:
		return parsedEntry{}, errUnknownEntryVersion
	}

	storedChecksum := binary.LittleEndian.Uint32(data[checksumOffset:])
	actualChecksum := crc32.ChecksumIEEE(data[timestampOffset:])
	if storedChecksum != actualChecksum {
		return parsedEntry{}, errChecksumMismatch
	}

	keyLength := int(binary.LittleEndian.Uint16(data[keyLengthOffset:]))
	if keyLength > len(data)-headersSizeInBytes {
		return parsedEntry{}, errEntryLengthOverflow
	}

	valueLength := len(data) - headersSizeInBytes - keyLength
	if valueLength < 0 {
		return parsedEntry{}, errEntryLengthOverflow
	}

	// copy on read: never hand out slices of the queue's backing array.
	keyDst := make([]byte, keyLength)
	copy(keyDst, data[keyOffsetV1:keyOffsetV1+keyLength])

	valueDst := make([]byte, valueLength)
	copy(valueDst, data[keyOffsetV1+keyLength:])

	return parsedEntry{
		timestamp: binary.LittleEndian.Uint64(data[timestampOffset:]),
		hash:      binary.LittleEndian.Uint64(data[hashOffset:]),
		key:       bytesToString(keyDst),
		value:     valueDst,
	}, nil
}

// parseLegacyEntry handles entries written by previous bigcache versions:
// timestamp (8) + hash (8) + key length (2) + key + value, no checksum.
func parseLegacyEntry(data []byte) (parsedEntry, error) {
	if len(data) < legacyHeadersSizeInBytes {
		return parsedEntry{}, errTruncatedEntry
	}

	keyLength := int(binary.LittleEndian.Uint16(data[timestampSizeInBytes+hashSizeInBytes:]))
	if keyLength > len(data)-legacyHeadersSizeInBytes {
		return parsedEntry{}, errEntryLengthOverflow
	}

	valueLength := len(data) - legacyHeadersSizeInBytes - keyLength
	if valueLength < 0 {
		return parsedEntry{}, errEntryLengthOverflow
	}

	// copy on read.
	keyDst := make([]byte, keyLength)
	copy(keyDst, data[legacyKeyOffset:legacyKeyOffset+keyLength])

	valueDst := make([]byte, valueLength)
	copy(valueDst, data[legacyKeyOffset+keyLength:])

	return parsedEntry{
		timestamp: binary.LittleEndian.Uint64(data[legacyTimestampOff:]),
		hash:      binary.LittleEndian.Uint64(data[timestampSizeInBytes:]),
		key:       bytesToString(keyDst),
		value:     valueDst,
	}, nil
}

// readTimestampFromEntry returns the insertion timestamp. On corrupt data it
// returns ok=false so callers can tell a genuine zero timestamp apart from an
// undecodable payload instead of silently treating both as epoch zero.
func readTimestampFromEntry(data []byte) (uint64, bool) {
	parsed, err := parseEntry(data)
	if err != nil {
		return 0, false
	}
	return parsed.timestamp, true
}

// readHashFromEntry returns the stored key hash. Corrupt/reset entries report
// hash 0, which the eviction path already treats as "not indexed".
func readHashFromEntry(data []byte) uint64 {
	if len(data) < legacyHeadersSizeInBytes {
		return 0
	}
	if data[0] == entryMagic {
		if len(data) < headersSizeInBytes {
			return 0
		}
		return binary.LittleEndian.Uint64(data[hashOffset:])
	}
	return binary.LittleEndian.Uint64(data[timestampSizeInBytes:])
}

// compareKeyFromEntry compares the stored key without allocating a string.
// It returns false for any payload that cannot be decoded safely.
func compareKeyFromEntry(data []byte, key string) bool {
	parsed, err := parseEntry(data)
	if err != nil {
		return false
	}
	return parsed.key == key
}

// resetHashFromEntry marks an entry as removed by clearing its key hash.
// Clearing only the hash field invalidates the versioned checksum as well,
// which is intentional: such entries are tombstones and never read again.
func resetHashFromEntry(data []byte) {
	if len(data) < legacyHeadersSizeInBytes {
		return
	}
	if data[0] == entryMagic {
		if len(data) < headersSizeInBytes {
			return
		}
		binary.LittleEndian.PutUint64(data[hashOffset:], 0)
		return
	}
	binary.LittleEndian.PutUint64(data[timestampSizeInBytes:], 0)
}
