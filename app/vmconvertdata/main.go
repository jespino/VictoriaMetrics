// Command vmconvertdata migrates a single-node VictoriaMetrics storage
// directory into the cluster on-disk format.
//
// It walks the source storage directory, and for every part it finds it writes
// an equivalent cluster-format part into the destination directory, assigning
// all data to tenant AccountID=0, ProjectID=0. Everything that is not a part
// (parts.json, metadata, lock files, ...) is copied verbatim so the resulting
// directory mirrors the source layout.
//
//	Storage data parts (data/{small,big}/<partition>/<part>) have their block
//	TSIDs rewritten from the 24-byte single-node layout to the 32-byte cluster
//	layout.
//
//	Indexdb parts (indexdb/<gen>/<part>) have every index item rewritten so the
//	tenant (0:0) is inserted into the common prefix, the embedded TSIDs and the
//	embedded MetricNames.
//
// Usage:
//
//	vmconvertdata [flags] <src-storage-dir> <dst-storage-dir>
//
// The destination directory must not exist or must be empty.
package main

import (
	"flag"
	"fmt"
	iofs "io/fs"
	"os"
	"path/filepath"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/logger"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/mergeset"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

var skipCache = flag.Bool("skip-cache", true, "do not copy the regenerable top-level cache/ directory")

func main() {
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "vmconvertdata - migrate a single-node VictoriaMetrics storage directory to the cluster format (tenant 0:0).\n\n")
		fmt.Fprintf(os.Stderr, "Usage:\n  vmconvertdata [flags] <src-storage-dir> <dst-storage-dir>\n\nFlags:\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	logger.InitNoLogFlags()

	if flag.NArg() != 2 {
		flag.Usage()
		os.Exit(2)
	}
	src := filepath.Clean(flag.Arg(0))
	dst := filepath.Clean(flag.Arg(1))

	if src == dst {
		logger.Fatalf("source and destination directories must differ")
	}
	if st, err := os.Stat(src); err != nil || !st.IsDir() {
		logger.Fatalf("source %q must be an existing directory", src)
	}
	if entries, err := os.ReadDir(dst); err == nil && len(entries) > 0 {
		logger.Fatalf("destination %q must be empty or non-existing", dst)
	}

	convertTree(src, dst)
	fs.MustSyncPath(dst)
	logger.Infof("done: converted %q -> %q", src, dst)
}

func convertTree(srcRoot, dstRoot string) {
	err := filepath.WalkDir(srcRoot, func(path string, d iofs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(srcRoot, path)
		if err != nil {
			return err
		}
		dstPath := filepath.Join(dstRoot, rel)

		if d.IsDir() {
			if *skipCache && rel == "cache" {
				logger.Infof("skipping regenerable cache directory %q", rel)
				return filepath.SkipDir
			}
			switch partTypeOf(path) {
			case partStorage:
				logger.Infof("converting storage data part %s", rel)
				storage.ConvertSingleNodeDataPart(path, dstPath)
				return filepath.SkipDir
			case partMergeset:
				logger.Infof("converting indexdb part %s", rel)
				mergeset.ConvertPart(path, dstPath, storage.ConvertSingleNodeIndexItem)
				return filepath.SkipDir
			default:
				fs.MustMkdirIfNotExist(dstPath)
				return nil
			}
		}
		// A regular file outside any part directory: copy it verbatim. Its
		// parent directory has already been created by the walk.
		fs.MustCopyFile(path, dstPath)
		return nil
	})
	if err != nil {
		logger.Fatalf("cannot convert %q: %s", srcRoot, err)
	}
}

const (
	partNone = iota
	partStorage
	partMergeset
)

// partTypeOf classifies dir as a storage data part, a mergeset (indexdb) part,
// or neither. Both part kinds contain index.bin and metaindex.bin; a storage
// part additionally has values.bin, while a mergeset part has items.bin.
func partTypeOf(dir string) int {
	has := func(name string) bool {
		return fs.IsPathExist(filepath.Join(dir, name))
	}
	if !has("index.bin") || !has("metaindex.bin") {
		return partNone
	}
	switch {
	case has("values.bin"):
		return partStorage
	case has("items.bin"):
		return partMergeset
	default:
		return partNone
	}
}
