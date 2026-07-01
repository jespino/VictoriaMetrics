package mergeset

import (
	"encoding/json"
	"path/filepath"
	"sort"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
)

// ItemTransformer rewrites a single index item. It must append the transformed
// item to dst and return the result.
//
// The transformation must be order-preserving: whenever a < b in the source
// part, transform(a) <= transform(b) must hold in the destination part, so the
// stream of transformed items stays globally sorted.
type ItemTransformer func(dst, src []byte) []byte

// UpgradeSingleNodeParts converts every part in the mergeset table directory
// that is flagged single-node (partHeader.isSingleNode) into a cluster part by
// applying transform to all of its items, and rewrites parts.json to point at
// the converted parts.
//
// It must be called on table open, before the parts are opened/served, so that
// the runtime only ever sees cluster parts. It is a no-op when there are no
// single-node parts.
//
// The operation is crash-safe: each converted part is written under a fresh
// directory, then parts.json is swapped atomically. parts.json is the source of
// truth, so a crash before the swap leaves the original single-node parts in
// place (retried on the next open), and a crash after it leaves the old part
// dirs as orphans, which mustOpenParts removes.
func UpgradeSingleNodeParts(dir string, transform ItemTransformer) {
	if !fs.IsPathExist(dir) {
		return
	}
	partsFile := filepath.Join(dir, partsFilename)
	partNames := mustReadPartNames(partsFile, dir)

	newNames := append([]string{}, partNames...)
	var oldDirsToRemove []string
	changed := false
	for i, name := range partNames {
		partPath := filepath.Join(dir, name)
		var ph partHeader
		ph.MustReadMetadata(partPath)
		if !ph.isSingleNode {
			continue
		}
		newName := name + "_cluster"
		newPath := filepath.Join(dir, newName)
		// Drop any leftover from a previous interrupted upgrade before retrying.
		fs.MustRemoveDir(newPath)
		ConvertPart(partPath, newPath, transform)
		newNames[i] = newName
		oldDirsToRemove = append(oldDirsToRemove, partPath)
		changed = true
	}
	if !changed {
		return
	}

	// Atomically switch parts.json to the converted parts.
	sort.Strings(newNames)
	data, err := json.Marshal(newNames)
	if err != nil {
		logger.Panicf("BUG: cannot marshal part names to JSON: %s", err)
	}
	fs.MustWriteAtomic(partsFile, data, true)
	fs.MustSyncPath(dir)

	// The original single-node part dirs are now orphans; remove them.
	for _, oldPath := range oldDirsToRemove {
		fs.MustRemoveDir(oldPath)
	}
	fs.MustSyncPath(dir)
}

// ConvertPart reads the mergeset part at srcDir, applies transform to every
// item in order, and writes the transformed items as a new part to dstDir.
//
// dstDir must not exist.
func ConvertPart(srcDir, dstDir string, transform ItemTransformer) {
	bsr := getBlockStreamReader()
	bsr.MustInitFromFilePart(srcDir)

	compressLevel := getCompressLevel(bsr.ph.itemsCount)

	bsw := getBlockStreamWriter()
	bsw.MustInitFromFilePart(dstDir, true, compressLevel)

	var ph partHeader
	var ib inmemoryBlock
	var itemBuf []byte
	var prevItem []byte
	havePrev := false
	firstItemCaught := false

	flushBlock := func() {
		if len(ib.items) == 0 {
			return
		}
		ph.itemsCount += uint64(len(ib.items))
		if !firstItemCaught {
			ph.firstItem = append(ph.firstItem[:0], ib.items[0].Bytes(ib.data)...)
			firstItemCaught = true
		}
		ph.lastItem = append(ph.lastItem[:0], ib.items[len(ib.items)-1].Bytes(ib.data)...)
		bsw.WriteBlock(&ib)
		ph.blocksCount++
		ib.Reset()
	}

	for bsr.Next() {
		data := bsr.Block.data
		for _, it := range bsr.Block.items {
			itemBuf = transform(itemBuf[:0], it.Bytes(data))
			// The output must stay sorted for WriteBlock to produce a valid part.
			if havePrev && string(itemBuf) < string(prevItem) {
				logger.Panicf("BUG: transform produced out-of-order items in %q: previous %X is bigger than current %X", srcDir, prevItem, itemBuf)
			}
			prevItem = append(prevItem[:0], itemBuf...)
			havePrev = true
			if !ib.Add(itemBuf) {
				// The current block is full. Flush it and retry.
				flushBlock()
				if !ib.Add(itemBuf) {
					logger.Panicf("BUG: cannot add a %d-byte item to an empty inmemoryBlock", len(itemBuf))
				}
			}
		}
	}
	if err := bsr.Error(); err != nil {
		logger.Panicf("FATAL: cannot read mergeset part %q: %s", srcDir, err)
	}
	flushBlock()

	putBlockStreamReader(bsr)
	bsw.MustClose()
	putBlockStreamWriter(bsw)

	if ph.blocksCount == 0 {
		logger.Panicf("FATAL: source mergeset part %q contains no items", srcDir)
	}
	ph.MustWriteMetadata(dstDir)
	fs.MustSyncPath(dstDir)
}
