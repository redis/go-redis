package redis

// declaredLenPreallocCap bounds the slice capacity a command reply
// reader may preallocate from a server-declared array/map length.
//
// The declared length comes from the wire: internal/proto grows its
// own bulk/aggregate reads with the data actually received, but the
// command-level readers in this package receive the raw declared
// length from ReadArrayLen/ReadMapLen. A malicious or buggy server
// can announce an enormous reply (e.g. *1099511627776) and force a
// huge allocation before a single element is read (issue #4639).
//
// Reply readers therefore use the declared length only as a bounded
// preallocation hint and grow the slice with append as elements
// actually arrive. The cap mirrors maxAggregatePrealloc in
// internal/proto.
func declaredLenPreallocCap(n int) int {
	const maxDeclaredLenPrealloc = 1 << 16
	if n < 0 {
		return 0
	}
	if n > maxDeclaredLenPrealloc {
		return maxDeclaredLenPrealloc
	}
	return n
}
