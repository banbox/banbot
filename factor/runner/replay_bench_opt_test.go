package runner

import (
	"io"

	fstore "github.com/banbox/banbot/factor/store"
)

func setOwnedPages(o *StorageInputOptions) { o.OwnedPages = true }

type benchHasher struct{ h fstore.RecordHasher }

func newBenchHasher() *benchHasher { return &benchHasher{} }
func (b *benchHasher) write(w io.Writer, r *fstore.VersionRecord) {
	d, err := b.h.Digest(r)
	if err != nil {
		panic(err)
	}
	_, _ = w.Write(d[:])
}
