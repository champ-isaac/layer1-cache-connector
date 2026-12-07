package inmemory

const (
	// entryStructBytes is what one entry costs on the heap. unsafe.Sizeof(entry{})
	// is 128 bytes, which is exactly the allocator's 128 byte size class. It was
	// 120 before entry.bucket was added, and that field used the 8 bytes the class
	// had to spare. There is none left: a test fails when the struct outgrows
	// this, because the next size class is 144 bytes. Raise it, and entryOverhead
	// with it, when that happens.
	entryStructBytes = 128

	// entryOverhead is the bytes counted for a key on top of len(key)+len(value),
	// an estimate and not an exact size. It was derived on Go 1.26, 64-bit, from:
	//   entryStructBytes  the entry. The lists of a local policy run through
	//                     entry.prev and entry.next, so a key has no list element
	//                     of its own.
	//   44                its slot in Client.data, a map[string]*entry. A slot is
	//                     25 bytes when full (a 16 byte key header, an 8 byte
	//                     pointer, a control byte). A probe measured 35 to 56
	//                     bytes per key as the map grew, 44 on average.
	//   8                 its pointer in limiter.all.
	// Not counted: the pointer in limiter.volatile (8 bytes, only for a key with
	// a ttl), the rounding of the key and value strings to size classes, and the
	// ghost keys of arc, twoQ and s3-fifo, which hold no value and are bounded.
	entryOverhead = entryStructBytes + 44 + 8
)
