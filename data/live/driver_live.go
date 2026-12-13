package live

import (
	"github.com/banbox/banbot/data"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/errs"
)

// socketDriver is the live Driver: it owns the reader of the spider socket, whose messages are the mailbox of the
// feeders (the watcher routes them, the ingress assembles them, see live_ingress.go). Drive returns when the socket
// ends; the first caller starts the reader and later callers wait for it.
type socketDriver struct {
	p *LiveProvider
}

var _ data.Driver = (*socketDriver)(nil)

func (d *socketDriver) Drive() *errs.Error {
	p := d.p
	p.loopOnce.Do(func() {
		p.loopDone = make(chan struct{})
		goroutine.Go(d.p.Deps.Context(), "live.socketDriver.Drive", func() {
			defer close(p.loopDone)
			p.loopErr = p.liveLoopError(p.RunForever())
			_ = p.Close()
			p.Join()
		})
	})
	<-p.loopDone
	return p.loopErr
}
