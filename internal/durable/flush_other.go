//go:build !darwin

package durable

import "os"

// flush elsewhere: fsync each file. On Linux each fsync already includes the
// device cache flush; batching still saves the per-room rounds.
func flush(files []*os.File) map[*os.File]error {
	errs := map[*os.File]error{}
	for _, f := range files {
		if err := f.Sync(); err != nil {
			errs[f] = err
		}
	}
	return errs
}
