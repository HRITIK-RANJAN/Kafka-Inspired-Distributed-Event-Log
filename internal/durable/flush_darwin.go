package durable

import (
	"os"
	"syscall"
)

// flush on macOS: fsync(2) moves each file's data to the drive, and a single
// F_FULLFSYNC (what os.File.Sync issues) then flushes the drive's whole write
// cache, which makes every file in the batch durable. One expensive cache
// flush instead of one per file.
func flush(files []*os.File) map[*os.File]error {
	errs := map[*os.File]error{}
	var ok []*os.File
	for _, f := range files {
		if err := syscall.Fsync(int(f.Fd())); err != nil {
			errs[f] = err
			continue
		}
		ok = append(ok, f)
	}
	if len(ok) > 0 {
		if err := ok[0].Sync(); err != nil {
			for _, f := range ok {
				errs[f] = err
			}
		}
	}
	return errs
}
