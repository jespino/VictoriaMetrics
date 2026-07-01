package mergeset

import (
	"fmt"
	"path/filepath"
	"testing"
)

// TestConvertPartRoundTrip writes a mergeset part to disk, runs ConvertPart over
// it, and verifies that every item is present in order in the destination part
// after the transform is applied.
func TestConvertPartRoundTrip(t *testing.T) {
	// Enough items to span multiple blocks (maxInmemoryBlockSize is 64KB).
	const n = 5000
	items := make([][]byte, n)
	for i := 0; i < n; i++ {
		// Fixed-width prefix keeps the items lexicographically sorted.
		items[i] = []byte(fmt.Sprintf("%08d-some-index-item-payload", i))
	}

	dir := t.TempDir()
	srcDir := filepath.Join(dir, "src")
	dstDir := filepath.Join(dir, "dst")

	writeMergesetPartForTest(t, srcDir, items)

	// A representative order-preserving transform: insert 8 zero bytes after the
	// first byte, mirroring the common-prefix expansion done by the real
	// converter.
	transform := func(dst, src []byte) []byte {
		dst = append(dst, src[0])
		dst = append(dst, make([]byte, 8)...)
		dst = append(dst, src[1:]...)
		return dst
	}

	ConvertPart(srcDir, dstDir, transform)

	gotItems := readMergesetPartItems(t, dstDir)
	if len(gotItems) != n {
		t.Fatalf("got %d items; want %d", len(gotItems), n)
	}
	for i := 0; i < n; i++ {
		want := transform(nil, items[i])
		if string(gotItems[i]) != string(want) {
			t.Fatalf("item %d mismatch:\n got=%q\nwant=%q", i, gotItems[i], want)
		}
	}
}

func writeMergesetPartForTest(t *testing.T, dir string, items [][]byte) {
	t.Helper()
	bsw := getBlockStreamWriter()
	bsw.MustInitFromFilePart(dir, true, -5)

	var ph partHeader
	var ib inmemoryBlock
	firstCaught := false
	flush := func() {
		if len(ib.items) == 0 {
			return
		}
		ph.itemsCount += uint64(len(ib.items))
		if !firstCaught {
			ph.firstItem = append(ph.firstItem[:0], ib.items[0].Bytes(ib.data)...)
			firstCaught = true
		}
		ph.lastItem = append(ph.lastItem[:0], ib.items[len(ib.items)-1].Bytes(ib.data)...)
		bsw.WriteBlock(&ib)
		ph.blocksCount++
		ib.Reset()
	}
	for _, it := range items {
		if !ib.Add(it) {
			flush()
			if !ib.Add(it) {
				t.Fatalf("cannot add %d-byte item to an empty block", len(it))
			}
		}
	}
	flush()
	bsw.MustClose()
	putBlockStreamWriter(bsw)
	ph.MustWriteMetadata(dir)
}

func readMergesetPartItems(t *testing.T, dir string) [][]byte {
	t.Helper()
	bsr := getBlockStreamReader()
	defer putBlockStreamReader(bsr)
	bsr.MustInitFromFilePart(dir)

	var out [][]byte
	for bsr.Next() {
		data := bsr.Block.data
		for _, it := range bsr.Block.items {
			out = append(out, append([]byte{}, it.Bytes(data)...))
		}
	}
	if err := bsr.Error(); err != nil {
		t.Fatalf("read error: %s", err)
	}
	return out
}
