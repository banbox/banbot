package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/log"
	qdb "github.com/questdb/go-questdb-client/v3"
	"go.uber.org/zap"
)

// ILPOptions configure the QuestDB InfluxDB line protocol endpoint used for bulk writes. Zero fields select
// the defaults.
type ILPOptions struct {
	// Addr is the HTTP endpoint host:port (with an optional http:// or https:// prefix). "off" disables ILP:
	// every bulk write then uses parameterized INSERT.
	Addr     string
	User     string
	Password string
	// ChunkRows bounds the rows of one HTTP request (50000).
	ChunkRows int
	// Timeout bounds one request (30s).
	Timeout time.Duration
	// Sender replaces the real client (tests).
	Sender func(ctx context.Context) (qdb.LineSender, error)
}

// ilpOptionsFor derives the endpoint from the database config: ilp_addr when set, else the host of the
// database url on QuestDB's HTTP port 9000. Credentials of the url authenticate the HTTP requests.
func ilpOptionsFor(cfg *config.DatabaseConfig) ILPOptions {
	var opts ILPOptions
	if cfg == nil {
		return opts
	}
	opts.Addr = strings.TrimSpace(cfg.IlpAddr)
	if u, err := url.Parse(cfg.Url); err == nil && u.User != nil {
		opts.User = u.User.Username()
		opts.Password, _ = u.User.Password()
	}
	if opts.Addr == "" {
		if u, err := url.Parse(cfg.Url); err == nil && u.Hostname() != "" {
			opts.Addr = u.Hostname() + ":9000"
		}
	}
	return opts
}

// ilpState is the per-storage ILP client state.
type ilpState struct {
	once      sync.Once
	transport *http.Transport
	// downUntil is the unix-nano time before which ILP is skipped after a transport failure.
	downUntil atomic.Int64
}

const ilpBackoff = 30 * time.Second

// errILPUnsupported marks a value the line protocol cannot carry; the batch falls back to INSERT.
var errILPUnsupported = errors.New("value not representable in ILP")

func (s *Storage) ilpSender(ctx context.Context) (qdb.LineSender, error) {
	o := &s.Opts.ILP
	if o.Sender != nil {
		return o.Sender(ctx)
	}
	addr := o.Addr
	tls := false
	switch {
	case strings.HasPrefix(addr, "https://"):
		addr, tls = strings.TrimPrefix(addr, "https://"), true
	case strings.HasPrefix(addr, "http://"):
		addr = strings.TrimPrefix(addr, "http://")
	}
	addr = strings.TrimSuffix(addr, "/")
	s.ilp.once.Do(func() { s.ilp.transport = &http.Transport{MaxIdleConnsPerHost: 4, IdleConnTimeout: 90 * time.Second} })
	opts := []qdb.LineSenderOption{
		qdb.WithHttp(), qdb.WithAddress(addr), qdb.WithAutoFlushDisabled(),
		qdb.WithHttpTransport(s.ilp.transport), qdb.WithRequestTimeout(s.ilpTimeout()),
		qdb.WithRetryTimeout(5 * time.Second),
	}
	if tls {
		opts = append(opts, qdb.WithTls())
	}
	if o.User != "" {
		opts = append(opts, qdb.WithBasicAuth(o.User, o.Password))
	}
	return qdb.NewLineSender(ctx, opts...)
}

func (s *Storage) ilpTimeout() time.Duration {
	if s.Opts.ILP.Timeout > 0 {
		return s.Opts.ILP.Timeout
	}
	return 30 * time.Second
}

func (s *Storage) ilpChunkRows() int {
	if s.Opts.ILP.ChunkRows > 0 {
		return s.Opts.ILP.ChunkRows
	}
	return 50000
}

// ilpEnabled reports whether bulk writes should try ILP now.
func (s *Storage) ilpEnabled() bool {
	o := &s.Opts.ILP
	if o.Sender == nil && (o.Addr == "" || strings.EqualFold(o.Addr, "off")) {
		return false
	}
	return time.Now().UnixNano() >= s.ilp.downUntil.Load()
}

// questBulkInsert writes req through ILP when it is configured and the values allow it, else (or when the
// ILP request fails and the write is idempotent) through parameterized INSERT.
func (s *Storage) questBulkInsert(ctx context.Context, q *Queries, req *BulkInsert) (int64, error) {
	if err := s.errIfReadOnly("bulk insert"); err != nil {
		return 0, err
	}
	if err := req.Validate(); err != nil {
		return 0, err
	}
	if s.ilpEnabled() {
		n, err := s.ilpWrite(ctx, req)
		if err == nil {
			return n, nil
		}
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if !errors.Is(err, errILPUnsupported) {
			s.ilp.downUntil.Store(time.Now().Add(ilpBackoff).UnixNano())
			log.Warn("questdb ILP write failed, falling back to INSERT", zap.String("table", req.Table), zap.Error(err))
		}
		// An ILP request is applied as a whole, but several chunks are separate requests, so the rows may be
		// partly stored. Rewriting them is only safe where the table deduplicates.
		if !req.Idempotent {
			return 0, err
		}
	}
	return s.questInsertRows(ctx, q, req)
}

// ilpWrite sends req over one sender, flushing every ChunkRows rows.
func (s *Storage) ilpWrite(ctx context.Context, req *BulkInsert) (int64, error) {
	sender, err := s.ilpSender(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = sender.Close(context.WithoutCancel(ctx)) }()
	return encodeILP(ctx, sender, req, s.ilpChunkRows())
}

// encodeILP encodes the rows of req on sender. NULL values omit their column; numbers are coerced to the
// declared column type; a value that no ILP column type carries returns errILPUnsupported before anything is
// flushed for that row's chunk.
func encodeILP(ctx context.Context, sender qdb.LineSender, req *BulkInsert, chunkRows int) (int64, error) {
	ncols := len(req.Cols)
	src := req.Source()
	row := make([]any, ncols)
	var total, pending int64
	for src.Next() {
		clear(row)
		src.Fill(row)
		sender.Table(req.Table)
		var ts time.Time
		// Symbols first: ILP requires them before every other column.
		for i, v := range row {
			if v == nil || i == req.TimeCol || declared(req.Types, i) != ColSymbol {
				continue
			}
			str, ok := v.(string)
			if !ok {
				return total, fmt.Errorf("%w: column %s symbol from %T", errILPUnsupported, req.Cols[i], v)
			}
			sender.Symbol(req.Cols[i], str)
		}
		for i, v := range row {
			if v == nil || declared(req.Types, i) == ColSymbol {
				continue
			}
			if i == req.TimeCol {
				t, ok := v.(time.Time)
				if !ok {
					return total, fmt.Errorf("%w: time column %s holds %T", errILPUnsupported, req.Cols[i], v)
				}
				ts = t
				continue
			}
			if err := putILPValue(sender, req.Cols[i], declared(req.Types, i), v); err != nil {
				return total, err
			}
		}
		var err error
		if ts.IsZero() {
			err = sender.AtNow(ctx)
		} else {
			err = sender.At(ctx, ts)
		}
		if err != nil {
			return total, err
		}
		pending++
		if pending >= int64(chunkRows) {
			if err := sender.Flush(ctx); err != nil {
				return total, err
			}
			total += pending
			pending = 0
		}
	}
	if err := src.Err(); err != nil {
		return total, err
	}
	if pending > 0 {
		if err := sender.Flush(ctx); err != nil {
			return total, err
		}
		total += pending
	}
	return total, nil
}

func declared(types []ColType, i int) ColType {
	if types == nil {
		return 0
	}
	return types[i]
}

// putILPValue adds one non-NULL column.
func putILPValue(sender qdb.LineSender, name string, typ ColType, v any) error {
	switch x := v.(type) {
	case float64:
		return putILPFloat(sender, name, typ, x)
	case float32:
		return putILPFloat(sender, name, typ, float64(x))
	case int64:
		return putILPInt(sender, name, typ, x)
	case int32:
		return putILPInt(sender, name, typ, int64(x))
	case int:
		return putILPInt(sender, name, typ, int64(x))
	case int16:
		return putILPInt(sender, name, typ, int64(x))
	case int8:
		return putILPInt(sender, name, typ, int64(x))
	case uint32:
		return putILPInt(sender, name, typ, int64(x))
	case uint16:
		return putILPInt(sender, name, typ, int64(x))
	case uint8:
		return putILPInt(sender, name, typ, int64(x))
	case bool:
		if typ != 0 && typ != ColBool {
			return fmt.Errorf("%w: column %s declared %d holds bool", errILPUnsupported, name, typ)
		}
		sender.BoolColumn(name, x)
	case string:
		if typ != 0 && typ != ColString {
			return fmt.Errorf("%w: column %s declared %d holds string", errILPUnsupported, name, typ)
		}
		sender.StringColumn(name, x)
	case time.Time:
		sender.TimestampColumn(name, x)
	default:
		return fmt.Errorf("%w: column %s holds %T", errILPUnsupported, name, v)
	}
	return nil
}

func putILPFloat(sender qdb.LineSender, name string, typ ColType, v float64) error {
	switch typ {
	case 0, ColFloat64:
		sender.Float64Column(name, v)
	case ColInt32, ColInt64:
		if v != math.Trunc(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%w: column %s declared integer holds %v", errILPUnsupported, name, v)
		}
		sender.Int64Column(name, int64(v))
	default:
		return fmt.Errorf("%w: column %s declared %d holds float", errILPUnsupported, name, typ)
	}
	return nil
}

func putILPInt(sender qdb.LineSender, name string, typ ColType, v int64) error {
	switch typ {
	case ColFloat64:
		sender.Float64Column(name, float64(v))
	case 0, ColInt32, ColInt64:
		sender.Int64Column(name, v)
	default:
		return fmt.Errorf("%w: column %s declared %d holds integer", errILPUnsupported, name, typ)
	}
	return nil
}
