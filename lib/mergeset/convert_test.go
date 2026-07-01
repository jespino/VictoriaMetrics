package mergeset

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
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

	writeMergesetPartForTest(t, srcDir, items, false)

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

// TestUpgradeSingleNodeParts verifies that UpgradeSingleNodeParts converts a
// single-node part in a table dir into a cluster part, rewrites parts.json,
// removes the old dir, and is idempotent.
func TestUpgradeSingleNodeParts(t *testing.T) {
	const n = 200
	items := make([][]byte, n)
	for i := 0; i < n; i++ {
		items[i] = []byte(fmt.Sprintf("\x01%08d-index-item", i)) // nsPrefix-like byte + sorted payload
	}

	dir := t.TempDir()
	const partName = "0000000000000001"
	partPath := filepath.Join(dir, partName)
	writeMergesetPartForTest(t, partPath, items, true) // isSingleNode = true

	// parts.json lists the single-node part.
	data, err := json.Marshal([]string{partName})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, partsFilename), data, 0o644); err != nil {
		t.Fatal(err)
	}

	// Order-preserving transform (insert 8 zero bytes after the first byte),
	// mirroring the common-prefix expansion of the real converter.
	transform := func(dst, src []byte) []byte {
		dst = append(dst, src[0])
		dst = append(dst, make([]byte, 8)...)
		dst = append(dst, src[1:]...)
		return dst
	}

	UpgradeSingleNodeParts(dir, transform)

	// The old single-node part dir must be gone.
	if fs.IsPathExist(partPath) {
		t.Fatalf("old single-node part dir %q still exists", partPath)
	}
	// parts.json must point at the converted cluster part.
	names := mustReadPartNames(filepath.Join(dir, partsFilename), dir)
	wantName := partName + "_cluster"
	if len(names) != 1 || names[0] != wantName {
		t.Fatalf("unexpected part names after upgrade: %v; want [%s]", names, wantName)
	}
	newPath := filepath.Join(dir, wantName)

	// The converted part must be a cluster part with transformed items.
	var ph partHeader
	ph.MustReadMetadata(newPath)
	if ph.isSingleNode {
		t.Fatalf("converted part is still flagged single-node")
	}
	got := readMergesetPartItems(t, newPath)
	if len(got) != n {
		t.Fatalf("got %d items; want %d", len(got), n)
	}
	for i := 0; i < n; i++ {
		want := transform(nil, items[i])
		if string(got[i]) != string(want) {
			t.Fatalf("item %d mismatch:\n got=%q\nwant=%q", i, got[i], want)
		}
	}

	// Running again must be a no-op (no single-node parts remain).
	UpgradeSingleNodeParts(dir, transform)
	names2 := mustReadPartNames(filepath.Join(dir, partsFilename), dir)
	if len(names2) != 1 || names2[0] != wantName {
		t.Fatalf("second upgrade changed parts.json: %v", names2)
	}
}

func writeMergesetPartForTest(t *testing.T, dir string, items [][]byte, isSingleNode bool) {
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
	ph.isSingleNode = isSingleNode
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
