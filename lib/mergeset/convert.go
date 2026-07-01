package mergeset

import (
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
