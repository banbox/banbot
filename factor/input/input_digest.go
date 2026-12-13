package finput

import (
	"crypto/sha256"

	"hash"
	"sync"
	"sync/atomic"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/internal/goroutine"
)

// inputDigester folds the per-record content digests of every replayed record,
// in delivery order, into the run's input digest. With async set the work runs
// on its own goroutine: the caller must not modify submitted records afterwards
// (Run only reads batch records when no ObserveBatch callback is installed).
type InputDigester struct {
	sum    hash.Hash
	hasher fstore.RecordHasher
	buf    []byte
	ch     chan [][]fstore.VersionRecord
	// pending batches are handed over in groups: one goroutine wake-up per batch
	// costs more than the hashing it overlaps.
	pending [][]fstore.VersionRecord
	count   int
	done    chan struct{}
	once    sync.Once
	failed  atomic.Pointer[error]
}

func NewInputDigester(async bool) *InputDigester {
	d := &InputDigester{sum: sha256.New()}
	if async {
		d.ch = make(chan [][]fstore.VersionRecord, 16)
		d.done = make(chan struct{})
		goroutine.Detached("finput.NewInputDigester", func() {
			defer close(d.done)
			for group := range d.ch {
				for _, records := range group {
					if d.failed.Load() != nil {
						break
					}
					if err := d.fold(records); err != nil {
						d.failed.Store(&err)
					}
				}
			}
		})
	}
	return d
}

func (d *InputDigester) fold(records []fstore.VersionRecord) error {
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
func (d *InputDigester) Add(records []fstore.VersionRecord) error {
	if d.ch == nil {
		return d.fold(records)
	}
	if p := d.failed.Load(); p != nil {
		return *p
	}
	if len(records) > 0 {
		d.pending = append(d.pending, records)
		if d.count += len(records); d.count >= digestGroupRecords {
			d.flush()
		}
	}
	return nil
}

// digestGroupRecords is the record count that triggers handing pending batches over.
const digestGroupRecords = 4096

func (d *InputDigester) flush() {
	if len(d.pending) > 0 {
		d.ch <- d.pending
		d.pending, d.count = nil, 0
	}
}

// Finish waits for pending work and returns the digest (nil after an error).
func (d *InputDigester) Finish() ([]byte, error) {
	if d.ch != nil {
		d.once.Do(func() { d.flush(); close(d.ch) })
		<-d.done
	}
	if p := d.failed.Load(); p != nil {
		return nil, *p
	}
	return d.sum.Sum(nil), nil
}
