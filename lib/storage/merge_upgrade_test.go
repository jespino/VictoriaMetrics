package storage

import (
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/uint64set"
)

// TestMergeUpgradesSingleNodeDataPart verifies that merging a single-node data
// part (IsSingleNode=true) together with a cluster part yields a cluster part
// (IsSingleNode=false) that preserves every series with tenant 0:0.
//
// This is the "merge-based upgrade": it needs no dedicated code — it falls out
// of flag-gated reads (single-node inputs are decoded to tenant 0:0 in memory),
// an always-cluster writer, and a fresh output part header.
func TestMergeUpgradesSingleNodeDataPart(t *testing.T) {
	dir := t.TempDir()
	singleDir := filepath.Join(dir, "single")
	clusterDir := filepath.Join(dir, "cluster")
	outDir := filepath.Join(dir, "merged")

	single := []upgradeSeries{
		{TSID{MetricGroupID: 1, JobID: 10, InstanceID: 100, MetricID: 1000}, []int64{1000, 2000, 3000}, []int64{5, 6, 7}},
	}
	clus := []upgradeSeries{
		{TSID{MetricGroupID: 2, JobID: 20, InstanceID: 200, MetricID: 2000}, []int64{1500, 2500}, []int64{42, 43}},
	}
	writeSingleNodeDataPartForTest(t, singleDir, single)
	writeClusterDataPartForTest(t, clusterDir, clus)

	b1 := getBlockStreamReader()
	b1.MustInitFromFilePart(singleDir)
	b2 := getBlockStreamReader()
	b2.MustInitFromFilePart(clusterDir)

	bsw := getBlockStreamWriter()
	bsw.MustInitFromFilePart(outDir, true, -5)

	var ph partHeader
	var rowsMerged, rowsDeleted atomic.Uint64
	err := mergeBlockStreams(&ph, bsw, []*blockStreamReader{b1, b2}, make(chan struct{}),
		&uint64set.Set{}, math.MinInt64, &rowsMerged, &rowsDeleted)
	putBlockStreamReader(b1)
	putBlockStreamReader(b2)
	putBlockStreamWriter(bsw)
	if err != nil {
		t.Fatalf("merge failed: %s", err)
	}
	ph.MustWriteMetadata(outDir)

	// The merged part must be a cluster part.
	if ph.IsSingleNode {
		t.Fatalf("merged part header is still flagged single-node")
	}
	p := mustOpenFilePart(outDir)
	if p.ph.IsSingleNode {
		t.Fatalf("reopened merged part is flagged single-node")
	}
	p.MustClose()

	// Both series must survive with tenant 0:0, in TSID order.
	want := append(append([]upgradeSeries{}, single...), clus...)
	bsr := getBlockStreamReader()
	defer putBlockStreamReader(bsr)
	bsr.MustInitFromFilePart(outDir)
	got := 0
	for bsr.NextBlock() {
		if got >= len(want) {
			t.Fatalf("read more blocks than expected")
		}
		b := &bsr.Block
		w := want[got]
		if b.bh.TSID != w.tsid {
			t.Fatalf("block %d TSID mismatch:\n got=%+v\nwant=%+v", got, b.bh.TSID, w.tsid)
		}
		if err := b.UnmarshalData(); err != nil {
			t.Fatalf("block %d UnmarshalData: %s", got, err)
		}
		if !int64SliceEqual(b.timestamps, w.timestamps) || !int64SliceEqual(b.values, w.values) {
			t.Fatalf("block %d data mismatch:\n got ts=%v val=%v\nwant ts=%v val=%v",
				got, b.timestamps, b.values, w.timestamps, w.values)
		}
		got++
	}
	if err := bsr.Error(); err != nil {
		t.Fatalf("read error: %s", err)
	}
	if got != len(want) {
		t.Fatalf("read %d blocks; want %d", got, len(want))
	}
}

type upgradeSeries struct {
	tsid       TSID
	timestamps []int64
	values     []int64
}

// writeSingleNodeDataPartForTest synthesizes a single-node data part (one index
// block holding all series) with IsSingleNode=true in metadata.json.
func writeSingleNodeDataPartForTest(t *testing.T, dir string, series []upgradeSeries) {
	t.Helper()
	var indexBlock, tsFile, valFile []byte
	var ph partHeader
	ph.Reset()
	var tsOff, valOff uint64
	for i := range series {
		var b Block
		b.Init(&series[i].tsid, series[i].timestamps, series[i].values, 0, 64)
		hdr, tsData, valData := b.MarshalData(tsOff, valOff)
		tsFile = append(tsFile, tsData...)
		valFile = append(valFile, valData...)
		indexBlock = append(indexBlock, hdr[8:]...) // strip tenant -> single-node header
		tsOff += uint64(len(tsData))
		valOff += uint64(len(valData))
		updatePartHeader(&b, &ph)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	comp := encoding.CompressZSTDLevel(nil, indexBlock, 1)
	mustWriteFile(t, filepath.Join(dir, indexFilename), comp)
	mustWriteFile(t, filepath.Join(dir, timestampsFilename), tsFile)
	mustWriteFile(t, filepath.Join(dir, valuesFilename), valFile)

	var mr metaindexRow
	mr.TSID = series[0].tsid
	mr.BlockHeadersCount = uint32(len(series))
	mr.MinTimestamp = ph.MinTimestamp
	mr.MaxTimestamp = ph.MaxTimestamp
	mr.IndexBlockSize = uint32(len(comp))
	mustWriteFile(t, filepath.Join(dir, metaindexFilename), encoding.CompressZSTDLevel(nil, mr.Marshal(nil)[8:], 1))

	ph.IsSingleNode = true
	ph.MustWriteMetadata(dir)
}

// writeClusterDataPartForTest writes a normal cluster data part using the real writer.
func writeClusterDataPartForTest(t *testing.T, dir string, series []upgradeSeries) {
	t.Helper()
	bsw := getBlockStreamWriter()
	bsw.MustInitFromFilePart(dir, true, -5)
	var ph partHeader
	ph.Reset()
	var rowsMerged uint64
	for i := range series {
		var b Block
		b.Init(&series[i].tsid, series[i].timestamps, series[i].values, 0, 64)
		bsw.WriteExternalBlock(&b, &ph, &rowsMerged)
	}
	bsw.MustClose()
	putBlockStreamWriter(bsw)
	ph.MustWriteMetadata(dir)
}
