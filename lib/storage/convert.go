package storage

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
)

// zeroTenant is the 8-byte AccountID(0)+ProjectID(0) prefix inserted when
// converting single-node structures to the cluster format.
var zeroTenant = make([]byte, 8)

// ConvertSingleNodeDataPart converts the single-node storage data part at srcDir
// into an equivalent cluster-format part at dstDir, assigning all data to tenant
// AccountID=0, ProjectID=0.
//
// Only metaindex.bin and index.bin carry tenant information (via the TSID), so
// only those two files are rewritten: every marshaled TSID gains a leading
// 8-byte AccountID+ProjectID (all zero). timestamps.bin and values.bin contain
// no tenant information and are copied verbatim; their byte offsets and sizes,
// stored inside the block headers, are left untouched, so they stay valid.
//
// dstDir must not exist.
func ConvertSingleNodeDataPart(srcDir, dstDir string) {
	var ph partHeader
	ph.MustReadMetadata(srcDir)

	metaCompressed, err := os.ReadFile(filepath.Join(srcDir, metaindexFilename))
	if err != nil {
		logger.Panicf("FATAL: cannot read metaindex from %q: %s", srcDir, err)
	}
	rows, err := unmarshalMetaindexRows(nil, bytes.NewReader(metaCompressed), true)
	if err != nil {
		logger.Panicf("FATAL: cannot unmarshal single-node metaindex rows from %q: %s", srcDir, err)
	}

	indexData, err := os.ReadFile(filepath.Join(srcDir, indexFilename))
	if err != nil {
		logger.Panicf("FATAL: cannot read index from %q: %s", srcDir, err)
	}

	rowsPerBlock := float64(ph.RowsCount) / float64(ph.BlocksCount)
	compressLevel := getCompressLevel(rowsPerBlock)

	var newIndex []byte
	var newMeta []byte
	var decompressed, expanded, compressed []byte
	var newOffset uint64
	for i := range rows {
		mr := &rows[i]
		end := mr.IndexBlockOffset + uint64(mr.IndexBlockSize)
		if end > uint64(len(indexData)) {
			logger.Panicf("FATAL: index block #%d [%d:%d] is out of range in %q (index.bin is %d bytes)",
				i, mr.IndexBlockOffset, end, srcDir, len(indexData))
		}
		decompressed, err = encoding.DecompressZSTD(decompressed[:0], indexData[mr.IndexBlockOffset:end])
		if err != nil {
			logger.Panicf("FATAL: cannot decompress index block #%d in %q: %s", i, srcDir, err)
		}
		expanded, err = expandIndexBlockSingleToCluster(expanded[:0], decompressed, mr.BlockHeadersCount)
		if err != nil {
			logger.Panicf("FATAL: cannot expand index block #%d in %q: %s", i, srcDir, err)
		}
		compressed = encoding.CompressZSTDLevel(compressed[:0], expanded, compressLevel)
		newIndex = append(newIndex, compressed...)

		// Point the metaindex row at the recompressed index block and re-marshal
		// it in the cluster layout (mr already carries AccountID=ProjectID=0).
		mr.IndexBlockOffset = newOffset
		mr.IndexBlockSize = uint32(len(compressed))
		newOffset += uint64(len(compressed))
		newMeta = mr.Marshal(newMeta)
	}

	fs.MustMkdirFailIfExist(dstDir)
	fs.MustWriteSync(filepath.Join(dstDir, indexFilename), newIndex)
	metaOut := encoding.CompressZSTDLevel(nil, newMeta, compressLevel)
	fs.MustWriteSync(filepath.Join(dstDir, metaindexFilename), metaOut)

	// timestamps.bin and values.bin carry no tenant info; copy them verbatim.
	fs.MustCopyFile(filepath.Join(srcDir, timestampsFilename), filepath.Join(dstDir, timestampsFilename))
	fs.MustCopyFile(filepath.Join(srcDir, valuesFilename), filepath.Join(dstDir, valuesFilename))

	// The part header format is identical between single-node and cluster.
	ph.MustWriteMetadata(dstDir)
	fs.MustSyncPath(dstDir)
}

// expandIndexBlockSingleToCluster rewrites one decompressed index block from the
// single-node layout to the cluster layout by inserting 8 zero bytes
// (AccountID+ProjectID) at the front of every block header's TSID.
//
// A cluster block header is byte-for-byte a single-node header with those 8
// leading zero bytes; all remaining fields (including timestamps/values offsets
// and sizes) are unchanged, so no field-level parsing is needed.
func expandIndexBlockSingleToCluster(dst, singleBlock []byte, count uint32) ([]byte, error) {
	want := int(count) * marshaledBlockHeaderSizeSingle
	if len(singleBlock) != want {
		return dst, fmt.Errorf("unexpected index block size: got %d bytes; want %d (%d headers x %d bytes)",
			len(singleBlock), want, count, marshaledBlockHeaderSizeSingle)
	}
	for i := 0; i < int(count); i++ {
		h := singleBlock[i*marshaledBlockHeaderSizeSingle : (i+1)*marshaledBlockHeaderSizeSingle]
		dst = append(dst, zeroTenant...)
		dst = append(dst, h...)
	}
	return dst, nil
}

// ConvertSingleNodeIndexItem rewrites a single-node indexdb (mergeset) item
// into its cluster-format equivalent, assigning tenant 0:0, and appends the
// result to dst.
//
// It is meant to be passed to mergeset.ConvertPart as the item transformer.
//
// Cluster format adds tenant information in three ways compared to single-node:
//   - common-prefixed rows gain AccountID(4)+ProjectID(4) right after the
//     nsPrefix byte (marshalCommonPrefix grew from 1 to 9 bytes);
//   - marshaled TSID values gain a leading AccountID+ProjectID (24 -> 32 bytes);
//   - marshaled MetricName values gain a leading AccountID+ProjectID (+8 bytes).
//
// For tenant 0:0 every added field is 8 zero bytes, and the insertions are
// order-preserving, so the transformed items stay globally sorted.
func ConvertSingleNodeIndexItem(dst, src []byte) []byte {
	if len(src) == 0 {
		logger.Panicf("BUG: empty index item")
	}
	nsPrefix := src[0]
	switch nsPrefix {
	case nsPrefixDeletedMetricID:
		// [4] metricID(8) — global list, no tenant and no TSID. Unchanged.
		return append(dst, src...)

	case nsPrefixTagToMetricIDs, nsPrefixDateToMetricID, nsPrefixDateTagToMetricIDs:
		// Common-prefix-only rows: insert tenant right after the nsPrefix byte.
		//   single:  [ns] <rest>
		//   cluster: [ns] tenant(8) <rest>
		dst = append(dst, nsPrefix)
		dst = append(dst, zeroTenant...)
		dst = append(dst, src[1:]...)
		return dst

	case nsPrefixMetricIDToTSID:
		// single:  [2] metricID(8) TSID(24)
		// cluster: [2] tenant(8) metricID(8) tenant(8)+TSID(24)
		body := src[1:]
		if len(body) < 8+singleNodeTSIDSize {
			logger.Panicf("BUG: too short metricID->TSID item: %d bytes; %X", len(src), src)
		}
		metricID := body[:8]
		tsid := body[8:]
		dst = append(dst, nsPrefix)
		dst = append(dst, zeroTenant...) // common prefix
		dst = append(dst, metricID...)
		dst = append(dst, zeroTenant...) // TSID.AccountID/ProjectID
		dst = append(dst, tsid...)
		return dst

	case nsPrefixMetricIDToMetricName:
		// single:  [3] metricID(8) MetricName
		// cluster: [3] tenant(8) metricID(8) tenant(8)+MetricName
		body := src[1:]
		if len(body) < 8 {
			logger.Panicf("BUG: too short metricID->metricName item: %d bytes; %X", len(src), src)
		}
		metricID := body[:8]
		mn := body[8:]
		dst = append(dst, nsPrefix)
		dst = append(dst, zeroTenant...) // common prefix
		dst = append(dst, metricID...)
		dst = append(dst, zeroTenant...) // MetricName.AccountID/ProjectID
		dst = append(dst, mn...)
		return dst

	case nsPrefixMetricNameToTSID:
		// single:  [0] MetricName kvSeparator TSID(24)
		// cluster: [0] tenant(8)+MetricName kvSeparator tenant(8)+TSID(24)
		body := src[1:]
		if len(body) < singleNodeTSIDSize {
			logger.Panicf("BUG: too short metricName->TSID item: %d bytes; %X", len(src), src)
		}
		mnAndSep := body[:len(body)-singleNodeTSIDSize] // MetricName + kvSeparatorChar
		tsid := body[len(body)-singleNodeTSIDSize:]
		dst = append(dst, nsPrefix)
		dst = append(dst, zeroTenant...) // MetricName.AccountID/ProjectID
		dst = append(dst, mnAndSep...)
		dst = append(dst, zeroTenant...) // TSID.AccountID/ProjectID
		dst = append(dst, tsid...)
		return dst

	case nsPrefixDateMetricNameToTSID:
		// single:  [7] date(8) MetricName kvSeparator TSID(24)
		// cluster: [7] date(8) tenant(8)+MetricName kvSeparator tenant(8)+TSID(24)
		body := src[1:]
		if len(body) < 8+singleNodeTSIDSize {
			logger.Panicf("BUG: too short date+metricName->TSID item: %d bytes; %X", len(src), src)
		}
		date := body[:8]
		rest := body[8:]
		mnAndSep := rest[:len(rest)-singleNodeTSIDSize] // MetricName + kvSeparatorChar
		tsid := rest[len(rest)-singleNodeTSIDSize:]
		dst = append(dst, nsPrefix)
		dst = append(dst, date...)
		dst = append(dst, zeroTenant...) // MetricName.AccountID/ProjectID
		dst = append(dst, mnAndSep...)
		dst = append(dst, zeroTenant...) // TSID.AccountID/ProjectID
		dst = append(dst, tsid...)
		return dst

	default:
		logger.Panicf("BUG: unknown nsPrefix %d in index item %X", nsPrefix, src)
		return nil
	}
}
