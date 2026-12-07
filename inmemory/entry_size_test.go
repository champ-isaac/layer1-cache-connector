package inmemory

import (
	"testing"
	"unsafe"
)

// TestEntryStructFitsTheSizeEntryOverheadIsBuiltOn fails when the entry struct
// grows past entryStructBytes. entryOverhead counts that many bytes for every
// key, so a bigger struct makes the memory limit undercount. It reads the live
// size, so it catches a field added later.
func TestEntryStructFitsTheSizeEntryOverheadIsBuiltOn(t *testing.T) {
	if got := unsafe.Sizeof(entry{}); got > entryStructBytes {
		t.Fatalf("unsafe.Sizeof(entry{}) = %d bytes, more than entryStructBytes = %d, which entryOverhead (%d) is built on. "+
			"Raise entryStructBytes to the allocator's next size class (and re-derive entryOverhead in entry_size.go), or take a field out of entry",
			got, entryStructBytes, entryOverhead)
	}
}
