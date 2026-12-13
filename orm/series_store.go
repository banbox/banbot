package orm

func RecordToSeries(info *SeriesInfo, target *Instrument, row *DataRecord) *DataSeries {
	if info == nil || target == nil || row == nil {
		return nil
	}
	return &DataSeries{
		Source:    NormalizeSeriesSource(info.Name),
		Sid:       row.Sid,
		TimeMS:    row.TimeMS,
		EndMS:     row.EndMS,
		TimeFrame: info.TimeFrame,
		Closed:    row.Closed,
		Values:    row.Values,
		Ins:       target,
	}
}

func RecordsToSeries(info *SeriesInfo, target *Instrument, rows []*DataRecord) []*DataSeries {
	if len(rows) == 0 {
		return nil
	}
	items := make([]*DataSeries, 0, len(rows))
	for _, row := range rows {
		evt := RecordToSeries(info, target, row)
		if evt != nil {
			items = append(items, evt)
		}
	}
	return items
}

func SeriesToRecord(evt *DataSeries) *DataRecord {
	if evt == nil {
		return nil
	}
	return &DataRecord{
		Sid:    evt.Sid,
		TimeMS: evt.TimeMS,
		EndMS:  evt.EndMS,
		Closed: evt.Closed,
		Values: evt.Values,
	}
}
