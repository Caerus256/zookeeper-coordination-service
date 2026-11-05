package state

import (
	"encoding/binary"
	"hash"
	"hash/fnv"
	"sort"
)

// Digest hashes every node's path, data and stat in sorted path order. Two
// replicas that applied the same log prefix must have the same digest, which
// is how the tests check that servers really agree.
func (t *Tree) Digest() uint64 {
	paths := make([]string, 0, len(t.nodes))
	for p := range t.nodes {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	h := fnv.New64a()
	for _, p := range paths {
		n := t.nodes[p]
		writeString(h, p)
		writeBytes(h, n.data)
		binary.Write(h, binary.BigEndian, n.stat) // Stat is all fixed-size ints, so this can't fail
	}
	return h.Sum64()
}

// writeString and writeBytes add a length prefix so that "ab"+"c" and
// "a"+"bc" hash differently.
func writeString(h hash.Hash64, s string) { writeBytes(h, []byte(s)) }

func writeBytes(h hash.Hash64, b []byte) {
	binary.Write(h, binary.BigEndian, uint32(len(b)))
	h.Write(b)
}
