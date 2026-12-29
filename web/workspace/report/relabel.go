package report

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
)

// RelabelTimes rewrites the date labels of a generated chart page from one timezone to another. Text that is not
// a labels array of core.DefaultDateFmt strings is returned unchanged; the stored file is never modified.
func RelabelTimes(page []byte, from, to *time.Location) []byte {
	key := []byte(`"labels":`)
	start := bytes.Index(page, key)
	if start < 0 {
		return page
	}
	start += len(key)
	decoder := json.NewDecoder(bytes.NewReader(page[start:]))
	var labels []string
	if decoder.Decode(&labels) != nil {
		return page
	}
	end := start + int(decoder.InputOffset())
	for i, label := range labels {
		if at, err := time.ParseInLocation(core.DefaultDateFmt, label, from); err == nil {
			labels[i] = at.In(to).Format(core.DefaultDateFmt)
		}
	}
	raw, err := json.Marshal(labels)
	if err != nil {
		return page
	}
	return bytes.Join([][]byte{page[:start], raw, page[end:]}, nil)
}

// HTMLInZone reads the page OpenHTML returns with its time labels in zone. assets.html is written in UTC,
// enters.html in the timezone of the run (display_timezone of its config, else the server's).
func (s *Service) HTMLInZone(ctx context.Context, id int64, kind string, zone *time.Location) ([]byte, error) {
	file, err := s.OpenHTML(ctx, id, kind)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	page, err := io.ReadAll(file)
	if err != nil {
		return nil, err
	}
	from := time.UTC
	if kind == "enters" {
		from = btime.HostLocation()
		config, err := s.Layout().OpenReportFile(filepath.Join(filepath.Dir(file.Name()), "config.yml"))
		if err == nil {
			raw, _ := io.ReadAll(io.LimitReader(config, 1<<20+1))
			_ = config.Close()
			if location := DisplayLocation(string(raw)); location != nil {
				from = location
			}
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	}
	return RelabelTimes(page, from, zone), nil
}
