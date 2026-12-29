package scriptmcp

import (
	"time"

	"github.com/banbox/banbot/script"
)

// AppendRuntime records one run of a slot the runtime itself drives (not script_run): res is nil when err is not.
// It shares the ring, and so the bound, of every other record.
func (l *RunLog) AppendRuntime(slot script.Slot, name, hash string, timeMS int64, took time.Duration, res *script.Result, err error) {
	rec := RunRecord{TimeMS: timeMS, Name: name, Hash: hash, Slot: string(slot), Origin: "runtime", OK: err == nil, DurationMS: took.Milliseconds()}
	if err != nil {
		rec.ErrorKind, rec.Error = "internal", boundedMsg(err.Error())
		if se, ok := asScriptError(err); ok {
			rec.ErrorKind, rec.Error = se.Kind, boundedMsg(se.Message)
		}
	} else if res != nil {
		rec.Notices, rec.Intents = len(res.Notices), len(res.Intents)
		rec.Logs, rec.Output = logLines(res.Logs, 20), preview(res.Output, 2048)
	}
	l.Append(rec)
}
