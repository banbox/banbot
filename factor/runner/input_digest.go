package runner

import (
	"crypto/sha256"
	"hash"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/factor"
)

// inputDigester folds the per-record content digests of every replayed record,
// in delivery order, into the run's input digest. With async set the work runs
// on its own goroutine: the caller must not modify submitted records afterwards
// (Run only reads batch records when no ObserveBatch callback is installed).
type inputDigester struct {
	sum    hash.Hash
	hasher factor.RecordHasher
	buf    []byte
	ch     chan []factor.VersionRecord
	done   chan struct{}
	once   sync.Once
	failed atomic.Pointer[error]
}

func newInputDigester(async bool) *inputDigester {
	d := &inputDigester{sum: sha256.New()}
	if async {
		d.ch = make(chan []factor.VersionRecord, 64)
		d.done = make(chan struct{})
		go func() {
			defer close(d.done)
			for records := range d.ch {
				if d.failed.Load() != nil {
					continue
				}
				if err := d.fold(records); err != nil {
					d.failed.Store(&err)
				}
			}
		}()
	}
	return d
}

func (d *inputDigester) fold(records []factor.VersionRecord) error {
	d.buf = d.buf[:0]
	for i := range records {
		digest, err := d.hasher.Digest(&records[i])
		if err != nil {
			return err
		}
		d.buf = append(d.buf, digest[:]...)
	}
	_, _ = d.sum.Write(d.buf)
	return nil
}

// Add submits one batch. A hashing failure is returned by Add (synchronous mode),
// by a later Add or by Finish (asynchronous mode).
func (d *inputDigester) Add(records []factor.VersionRecord) error {
	if d.ch == nil {
		return d.fold(records)
	}
	if p := d.failed.Load(); p != nil {
		return *p
	}
	if len(records) > 0 {
		d.ch <- records
	}
	return nil
}

// Finish waits for pending work and returns the digest (nil after an error).
func (d *inputDigester) Finish() ([]byte, error) {
	if d.ch != nil {
		d.once.Do(func() { close(d.ch) })
		<-d.done
	}
	if p := d.failed.Load(); p != nil {
		return nil, *p
	}
	return d.sum.Sum(nil), nil
}
