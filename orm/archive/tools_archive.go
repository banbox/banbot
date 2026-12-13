package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
)

const transferArchiveVersion = 1

const transferCompleteFile = "complete"

// The protobuf envelope keeps the original field numbers. Its versioned Go
// payload retains interface scalar types, integer precision and explicit NULLs.
type transferSeries struct {
	Version uint32
	QuestDB bool
	Fields  []series.KlineSchemaField
	Rows    []transferRow
}

type transferRow struct {
	TimeMS, EndMS int64
	Values        map[string]any
}

func init() {
	gob.Register(map[string]any{})
	gob.Register([]any{})
	gob.Register([]string{})
}

// transferColumns lists the data columns of the family's bar table of a stored timeframe: the family columns
// and every extension column that table carries. An archive block holds exactly these, so the columns of one
// family (or an extension of one family table) are never required on another family's table.
func transferColumns(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string) ([]series.KlineSchemaField, error) {
	if _, ok := orm.AggMap[tf]; !ok {
		return nil, fmt.Errorf("archive requires physical storage timeframe: %s", tf)
	}
	table := fam.Table(tf)
	be := series.On(q).SeriesBackend()
	columns, err := be.TableColumns(ctx, q, table)
	if err != nil {
		return nil, err
	}
	var fields []series.KlineSchemaField
	for _, c := range columns {
		if c.Name != "sid" && c.Name != be.BarTimeColumn() {
			fields = append(fields, series.KlineSchemaField{Name: c.Name, Type: c.Type, Nullability: c.Nullability})
		}
	}
	for _, f := range fields {
		if _, err := be.TransferColumnType(f.Type, be); err != nil {
			return nil, err
		}
	}
	return fields, nil
}

// legacyInfoColumn is the column the info array of a legacy block feeds: those archives hold instruments of the
// default family, whose taker-buy-volume column the array carried.
func legacyInfoColumn() string {
	for _, field := range orm.BarFamilyFor("", "").Fields {
		if field.Kline == orm.KlineBuyVolume {
			return field.Name
		}
	}
	return ""
}

func readTransferRows(ctx context.Context, q *storage.Queries, job *ExportKlineJob, fields []series.KlineSchemaField, startMS int64, limit int) ([]*orm.DataSeries, *errs.Error) {
	names := make([]string, len(fields))
	for i, f := range fields {
		names[i] = f.Name
	}
	be := series.On(q).SeriesBackend()
	timeCol := be.BarTimeColumn()
	startArg, stopArg := be.TimeRangeArg(startMS), be.TimeRangeArg(job.StopMS)
	sql := fmt.Sprintf("SELECT %s,%s FROM %s WHERE sid=$1 AND %s ORDER BY %s LIMIT %d", be.TimeMSExpr(storage.QuoteIdent(timeCol)), strings.Join(series.QuoteSeriesFields(names), ","), storage.QuoteIdent(job.BarTable(job.TimeFrame)), be.TimeRangeCond(storage.QuoteIdent(timeCol)), storage.QuoteIdent(timeCol), limit)
	rows, err := q.DB.Query(ctx, sql, job.ID, startArg, stopArg)
	result, err := series.MapToSeriesFieldsWithContext(ctx, job.Instrument, job.TimeFrame, names, rows, err)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return result, nil
}

func encodeTransferBlock(block *KlineBlock, fields []series.KlineSchemaField, rows []*orm.DataSeries, source series.SeriesDialect) error {
	payload := transferSeries{Version: transferArchiveVersion, QuestDB: source.ArchiveQuestFlag(), Fields: fields, Rows: make([]transferRow, len(rows))}
	for i, row := range rows {
		payload.Rows[i] = transferRow{TimeMS: row.TimeMS, EndMS: row.EndMS, Values: row.Values}
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(payload); err != nil {
		return err
	}
	block.Series = buf.Bytes()
	if len(rows) > 0 {
		block.Start = rows[0].TimeMS
		block.End = rows[len(rows)-1].EndMS
	}
	return nil
}

func decodeTransferBlock(block *KlineBlock, sid int32) ([]*orm.DataSeries, []series.KlineSchemaField, bool, error) {
	tfMS := int64(utils.TFToSecs(block.Timeframe)) * 1000
	if _, ok := orm.AggMap[block.Timeframe]; !ok || tfMS <= 0 {
		return nil, nil, false, fmt.Errorf("invalid archive timeframe %q", block.Timeframe)
	}
	var payload transferSeries
	if len(block.Series) > 0 {
		if err := gob.NewDecoder(bytes.NewReader(block.Series)).Decode(&payload); err != nil {
			return nil, nil, false, err
		}
		if payload.Version != transferArchiveVersion {
			return nil, nil, false, fmt.Errorf("unsupported series archive version %d", payload.Version)
		}
		if len(payload.Rows) == 0 || len(payload.Fields) == 0 {
			return nil, nil, false, fmt.Errorf("empty generic archive block")
		}
	} else {
		n := len(block.Open)
		if n == 0 || len(block.High) != n || len(block.Low) != n || len(block.Close) != n || len(block.Volume) != n || (len(block.Info) != 0 && len(block.Info) != n) {
			return nil, nil, false, fmt.Errorf("invalid legacy archive arrays")
		}
		infoColumn := legacyInfoColumn()
		for i := 0; i < n; i++ {
			values := map[string]any{"open": block.Open[i], "high": block.High[i], "low": block.Low[i], "close": block.Close[i], "volume": block.Volume[i]}
			if len(block.Info) > 0 && infoColumn != "" {
				values[infoColumn] = block.Info[i]
			}
			ts := block.Start + int64(i)*tfMS
			payload.Rows = append(payload.Rows, transferRow{TimeMS: ts, EndMS: ts + tfMS, Values: values})
		}
	}
	rows := make([]*orm.DataSeries, len(payload.Rows))
	var prev int64
	for i, row := range payload.Rows {
		if row.TimeMS <= 0 || (i > 0 && row.TimeMS <= prev) || row.EndMS != row.TimeMS+tfMS {
			return nil, nil, false, fmt.Errorf("invalid archive timestamps")
		}
		prev = row.TimeMS
		if len(block.Series) > 0 {
			for _, f := range payload.Fields {
				if _, ok := row.Values[f.Name]; !ok {
					return nil, nil, false, fmt.Errorf("archive row missing field %q", f.Name)
				}
			}
			if len(row.Values) != len(payload.Fields) {
				return nil, nil, false, fmt.Errorf("archive row/schema field count mismatch")
			}
		}
		rows[i] = &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: sid, TimeFrame: block.Timeframe, TimeMS: row.TimeMS, EndMS: row.EndMS, Closed: true, Values: row.Values}
		if err := orm.ValidateOHLCVSeries(rows[i]); err != nil {
			return nil, nil, false, err
		}
	}
	if rows[0].TimeMS != block.Start || rows[len(rows)-1].EndMS != block.End {
		return nil, nil, false, fmt.Errorf("archive block bounds mismatch")
	}
	return rows, payload.Fields, payload.QuestDB, nil
}

// alignTransferFields fits a decoded block to the bar family of the import target. A block of the generic
// format carries the columns of the source table, which is the same family for the same instrument, and is kept
// as it is. A legacy array block has the fixed shape open/high/low/close/volume plus buy_volume: members the
// target family has no column for are dropped instead of becoming extension columns.
func alignTransferFields(fam *orm.BarFamily, legacy bool, rows []*orm.DataSeries, fields []series.KlineSchemaField) []series.KlineSchemaField {
	if !legacy {
		return fields
	}
	for _, row := range rows {
		for name := range row.Values {
			if !fam.Has(name) {
				delete(row.Values, name)
			}
		}
	}
	return fields
}

func ensureTransferColumns(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, fields []series.KlineSchemaField, sourceQuest bool) error {
	if len(fields) == 0 {
		return nil
	}
	be := series.On(q).SeriesBackend()
	source := series.ArchiveDialect(sourceQuest)
	existing, err := transferColumns(ctx, q, fam, tf)
	if err != nil {
		return err
	}
	known := map[string]series.KlineSchemaField{}
	for _, f := range existing {
		known[f.Name] = f
	}
	for _, f := range fields {
		typ, err := be.TransferColumnType(f.Type, source)
		if err != nil {
			return err
		}
		if old, ok := known[f.Name]; ok {
			if !strings.EqualFold(old.Type, typ) {
				return fmt.Errorf("archive column %q type mismatch: target=%s source=%s", f.Name, old.Type, typ)
			}
			if f.Nullability == "nullable" && old.Nullability == "not-null" {
				return fmt.Errorf("archive column %q nullability mismatch", f.Name)
			}
			continue
		}
		sql := fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", storage.QuoteIdent(fam.Table(tf)), storage.QuoteIdent(f.Name), typ)
		if _, err := q.DB.Exec(ctx, sql); err != nil && !be.IgnoreAddColumnError(err) {
			return err
		}
		known[f.Name] = series.KlineSchemaField{Name: f.Name, Type: typ, Nullability: "nullable"}
	}
	return nil
}

// Preflight precedes all symbol/schema/data writes, including for legacy dumps.
func validateTransferArchive(dir string, info *EXInfo, files []string) error {
	if info.ArchiveVersion > transferArchiveVersion {
		return fmt.Errorf("unsupported archive version %d", info.ArchiveVersion)
	}
	if info.ArchiveVersion > 0 {
		if err := checkTransferManifest(dir, files); err != nil {
			return fmt.Errorf("incomplete export: %w", err)
		}
	}
	ids := map[int32]bool{}
	for _, s := range info.Symbols {
		if s.Id <= 0 || ids[s.Id] {
			return fmt.Errorf("invalid/duplicate archive symbol id %d", s.Id)
		}
		ids[s.Id] = true
	}
	count := 0
	for _, path := range files {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		err = func() error {
			for {
				block := new(KlineBlock)
				if e := readProtoMessage(f, block); e != nil {
					return e
				}
				if block.ExsId == 0 && len(block.Open) == 0 && len(block.Series) == 0 {
					return nil
				}
				if !ids[block.ExsId] {
					return fmt.Errorf("unknown archive symbol id %d", block.ExsId)
				}
				rows, _, _, err := decodeTransferBlock(block, block.ExsId)
				if err != nil {
					return err
				}
				count += len(rows)
			}
		}()
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	if count == 0 {
		return fmt.Errorf("archive contains no K-line rows")
	}
	return nil
}

// Completion records every archive file digest, detecting missing files and
// truncation even when it occurs exactly at a protobuf block boundary.
func transferManifest(dir string, files []string) (map[string]string, error) {
	result := map[string]string{}
	for _, path := range append([]string{filepath.Join(dir, "exInfo1.dat")}, files...) {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		h := sha256.New()
		_, err = io.Copy(h, f)
		closeErr := f.Close()
		if err != nil {
			return nil, err
		}
		if closeErr != nil {
			return nil, closeErr
		}
		result[filepath.Base(path)] = fmt.Sprintf("%x", h.Sum(nil))
	}
	return result, nil
}

func writeTransferManifest(dir string, files []string) error {
	m, err := transferManifest(dir, files)
	if err != nil {
		return err
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, transferCompleteFile), data, 0644)
}

func checkTransferManifest(dir string, files []string) error {
	data, err := os.ReadFile(filepath.Join(dir, transferCompleteFile))
	if err != nil {
		return err
	}
	var expected map[string]string
	if err := json.Unmarshal(data, &expected); err != nil {
		return err
	}
	actual, err := transferManifest(dir, files)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(expected, actual) {
		return fmt.Errorf("archive file set or checksum differs from completion manifest")
	}
	return nil
}
