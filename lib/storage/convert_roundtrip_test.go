package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
)

// TestConvertSingleNodeDataPartRoundTrip synthesizes a single-node data part on
// disk, converts it with ConvertSingleNodeDataPart, then reads the result back
// with the real (cluster) blockStreamReader and verifies that every block's
// TSID, timestamps and values survived, with AccountID/ProjectID set to 0.
//
// The single-node part is built by stripping the leading 8 tenant bytes from
// the cluster-marshaled block headers and metaindex row, so the test does not
// share any parsing logic with singleNodeDataPartReader.
func TestConvertSingleNodeDataPartRoundTrip(t *testing.T) {
	type srcBlock struct {
		tsid       TSID
		timestamps []int64
		values     []int64
	}
	srcs := []srcBlock{
		{
			tsid:       TSID{MetricGroupID: 1, JobID: 10, InstanceID: 100, MetricID: 1000},
			timestamps: []int64{1000, 2000, 3000, 4000},
			values:     []int64{5, 6, 7, 8},
		},
		{
			tsid:       TSID{MetricGroupID: 2, JobID: 20, InstanceID: 200, MetricID: 2000},
			timestamps: []int64{1500, 2500},
			values:     []int64{42, 42}, // constant -> exercises a const-ish marshal type
		},
		{
			tsid:       TSID{MetricGroupID: 3, JobID: 30, InstanceID: 300, MetricID: 3000},
			timestamps: []int64{9000, 9001, 9002},
			values:     []int64{-1, 0, 1},
		},
	}

	dir := t.TempDir()
	srcDir := filepath.Join(dir, "single")
	dstDir := filepath.Join(dir, "cluster")

	// --- synthesize the single-node part ---
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var indexBlock []byte
	var timestampsFileData, valuesFileData []byte
	var ph partHeader
	ph.Reset()
	var tsOff, valOff uint64
	for i := range srcs {
		var b Block
		b.Init(&srcs[i].tsid, srcs[i].timestamps, srcs[i].values, 0, 64)
		headerCluster, tsData, valData := b.MarshalData(tsOff, valOff)
		timestampsFileData = append(timestampsFileData, tsData...)
		valuesFileData = append(valuesFileData, valData...)
		// Strip the 8-byte AccountID+ProjectID that lead the cluster TSID.
		indexBlock = append(indexBlock, headerCluster[8:]...)
		tsOff += uint64(len(tsData))
		valOff += uint64(len(valData))
		updatePartHeader(&b, &ph)
	}

	compressedIndex := encoding.CompressZSTDLevel(nil, indexBlock, 1)
	mustWriteFile(t, filepath.Join(srcDir, indexFilename), compressedIndex)
	mustWriteFile(t, filepath.Join(srcDir, timestampsFilename), timestampsFileData)
	mustWriteFile(t, filepath.Join(srcDir, valuesFilename), valuesFileData)

	var mr metaindexRow
	mr.TSID = srcs[0].tsid
	mr.BlockHeadersCount = uint32(len(srcs))
	mr.MinTimestamp = ph.MinTimestamp
	mr.MaxTimestamp = ph.MaxTimestamp
	mr.IndexBlockOffset = 0
	mr.IndexBlockSize = uint32(len(compressedIndex))
	clusterMR := mr.Marshal(nil)
	singleMR := clusterMR[8:] // strip tenant bytes from the metaindex row TSID
	compressedMeta := encoding.CompressZSTDLevel(nil, singleMR, 1)
	mustWriteFile(t, filepath.Join(srcDir, metaindexFilename), compressedMeta)

	ph.MustWriteMetadata(srcDir)

	// --- convert ---
	ConvertSingleNodeDataPart(srcDir, dstDir)

	// --- read back with the real cluster reader ---
	bsr := getBlockStreamReader()
	defer putBlockStreamReader(bsr)
	bsr.MustInitFromFilePart(dstDir)

	got := 0
	for bsr.NextBlock() {
		if got >= len(srcs) {
			t.Fatalf("read more blocks than written")
		}
		b := &bsr.Block
		want := srcs[got]

		wantTSID := want.tsid // AccountID/ProjectID already 0
		if b.bh.TSID != wantTSID {
			t.Fatalf("block %d TSID mismatch:\n got=%+v\nwant=%+v", got, b.bh.TSID, wantTSID)
		}
		if err := b.UnmarshalData(); err != nil {
			t.Fatalf("block %d UnmarshalData: %s", got, err)
		}
		if !int64SliceEqual(b.timestamps, want.timestamps) {
			t.Fatalf("block %d timestamps mismatch:\n got=%v\nwant=%v", got, b.timestamps, want.timestamps)
		}
		if !int64SliceEqual(b.values, want.values) {
			t.Fatalf("block %d values mismatch:\n got=%v\nwant=%v", got, b.values, want.values)
		}
		got++
	}
	if err := bsr.Error(); err != nil {
		t.Fatalf("read error: %s", err)
	}
	if got != len(srcs) {
		t.Fatalf("read %d blocks; want %d", got, len(srcs))
	}

	// The converted part header must match the source counts.
	var dstPH partHeader
	dstPH.MustReadMetadata(dstDir)
	if dstPH.RowsCount != ph.RowsCount || dstPH.BlocksCount != ph.BlocksCount {
		t.Fatalf("converted part header mismatch: got rows=%d blocks=%d; want rows=%d blocks=%d",
			dstPH.RowsCount, dstPH.BlocksCount, ph.RowsCount, ph.BlocksCount)
	}
}

// TestReadSingleNodeDataPart verifies that a data part flagged IsSingleNode=true
// is read correctly by the normal cluster read paths (part open + blockStreamReader),
// with TSIDs decoded in the single-node layout and tenant set to 0:0 — no
// conversion involved.
func TestReadSingleNodeDataPart(t *testing.T) {
	srcs := []struct {
		tsid       TSID
		timestamps []int64
		values     []int64
	}{
		{TSID{MetricGroupID: 1, JobID: 10, InstanceID: 100, MetricID: 1000}, []int64{1000, 2000, 3000}, []int64{5, 6, 7}},
		{TSID{MetricGroupID: 2, JobID: 20, InstanceID: 200, MetricID: 2000}, []int64{1500, 2500}, []int64{42, 42}},
	}

	partDir := filepath.Join(t.TempDir(), "single")
	if err := os.MkdirAll(partDir, 0o755); err != nil {
		t.Fatal(err)
	}

	var indexBlock, tsFile, valFile []byte
	var ph partHeader
	ph.Reset()
	var tsOff, valOff uint64
	for i := range srcs {
		var b Block
		b.Init(&srcs[i].tsid, srcs[i].timestamps, srcs[i].values, 0, 64)
		headerCluster, tsData, valData := b.MarshalData(tsOff, valOff)
		tsFile = append(tsFile, tsData...)
		valFile = append(valFile, valData...)
		indexBlock = append(indexBlock, headerCluster[8:]...) // strip tenant -> single-node header
		tsOff += uint64(len(tsData))
		valOff += uint64(len(valData))
		updatePartHeader(&b, &ph)
	}
	comp := encoding.CompressZSTDLevel(nil, indexBlock, 1)
	mustWriteFile(t, filepath.Join(partDir, indexFilename), comp)
	mustWriteFile(t, filepath.Join(partDir, timestampsFilename), tsFile)
	mustWriteFile(t, filepath.Join(partDir, valuesFilename), valFile)

	var mr metaindexRow
	mr.TSID = srcs[0].tsid
	mr.BlockHeadersCount = uint32(len(srcs))
	mr.MinTimestamp = ph.MinTimestamp
	mr.MaxTimestamp = ph.MaxTimestamp
	mr.IndexBlockSize = uint32(len(comp))
	singleMR := mr.Marshal(nil)[8:] // strip tenant -> single-node metaindex row
	mustWriteFile(t, filepath.Join(partDir, metaindexFilename), encoding.CompressZSTDLevel(nil, singleMR, 1))

	// The flag is what tells the reader to use the single-node layout.
	ph.IsSingleNode = true
	ph.MustWriteMetadata(partDir)

	// Path 1: part open parses the metaindex with tenant 0.
	p := mustOpenFilePart(partDir)
	if !p.ph.IsSingleNode {
		t.Fatalf("IsSingleNode flag not read back from metadata.json")
	}
	if len(p.metaindex) != 1 || p.metaindex[0].TSID.MetricGroupID != 1 ||
		p.metaindex[0].TSID.AccountID != 0 || p.metaindex[0].TSID.ProjectID != 0 {
		t.Fatalf("unexpected metaindex TSID: %+v", p.metaindex)
	}
	p.MustClose()

	// Path 2: blockStreamReader decodes every block header with tenant 0.
	bsr := getBlockStreamReader()
	defer putBlockStreamReader(bsr)
	bsr.MustInitFromFilePart(partDir)
	got := 0
	for bsr.NextBlock() {
		b := &bsr.Block
		want := srcs[got]
		if b.bh.TSID != want.tsid { // want.tsid already has AccountID=ProjectID=0
			t.Fatalf("block %d TSID mismatch:\n got=%+v\nwant=%+v", got, b.bh.TSID, want.tsid)
		}
		if err := b.UnmarshalData(); err != nil {
			t.Fatalf("block %d UnmarshalData: %s", got, err)
		}
		if !int64SliceEqual(b.timestamps, want.timestamps) {
			t.Fatalf("block %d timestamps mismatch:\n got=%v\nwant=%v", got, b.timestamps, want.timestamps)
		}
		if !int64SliceEqual(b.values, want.values) {
			t.Fatalf("block %d values mismatch:\n got=%v\nwant=%v", got, b.values, want.values)
		}
		got++
	}
	if err := bsr.Error(); err != nil {
		t.Fatalf("read error: %s", err)
	}
	if got != len(srcs) {
		t.Fatalf("read %d blocks; want %d", got, len(srcs))
	}
}

func mustWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func int64SliceEqual(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
