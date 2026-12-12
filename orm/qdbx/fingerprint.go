package qdbx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"math"
	"reflect"
	"sort"
	"strings"
	"time"
)

func fingerprintTable(ctx context.Context, db DB, tableName string, columns []Column, predicate string) (int64, [sha256.Size]byte, error) {
	fromClause := "FROM " + quoteIdent(tableName)
	if predicate != "" {
		fromClause += " WHERE " + predicate
	}
	return fingerprintFrom(ctx, db, tableName, columns, fromClause)
}

func fingerprintFrom(ctx context.Context, db DB, tableName string, columns []Column, fromClause string) (int64, [sha256.Size]byte, error) {
	var fingerprint [sha256.Size]byte
	if len(columns) == 0 {
		return 0, fingerprint, fmt.Errorf("questdb table %s has no columns", tableName)
	}
	columnNames := columnNames(columns)
	if !strings.HasPrefix(strings.TrimSpace(fromClause), "FROM ") {
		return 0, fingerprint, fmt.Errorf("questdb table %s fingerprint source clause must start with FROM", tableName)
	}
	sqlText := fmt.Sprintf("SELECT %s %s ORDER BY %s", strings.Join(columnNames, ", "), fromClause, strings.Join(columnNames, ", "))
	rows, err := db.Query(ctx, sqlText)
	if err != nil {
		return 0, fingerprint, err
	}
	defer rows.Close()

	h := sha256.New()
	writeFingerprintHeader(h, columns)
	var rowCount int64
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return 0, fingerprint, err
		}
		if len(values) != len(columns) {
			return 0, fingerprint, fmt.Errorf("questdb table %s fingerprint column count mismatch: got=%d want=%d", tableName, len(values), len(columns))
		}
		h.Write([]byte{0x52})
		writeFingerprintUint(h, uint64(len(values)))
		for _, value := range values {
			encoded := appendFingerprintValue(nil, value)
			writeFingerprintBytes(h, encoded)
		}
		rowCount++
	}
	if err := rows.Err(); err != nil {
		return 0, fingerprint, err
	}
	copy(fingerprint[:], h.Sum(nil))
	return rowCount, fingerprint, nil
}

func writeFingerprintHeader(h hash.Hash, columns []Column) {
	h.Write([]byte("banbot-questdb-row-fingerprint-v1"))
	writeFingerprintUint(h, uint64(len(columns)))
	for _, column := range columns {
		writeFingerprintString(h, column.Name)
		writeFingerprintString(h, column.Type)
		if column.Indexed {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
		writeFingerprintUint(h, uint64(column.IndexBlockCapacity))
		if column.SymbolCached {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
		writeFingerprintUint(h, uint64(column.SymbolCapacity))
		if column.Designated {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
		if column.UpsertKey {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
		writeFingerprintString(h, column.IndexType)
		writeFingerprintString(h, column.IndexInclude)
	}
}

func writeFingerprintUint(h hash.Hash, value uint64) {
	var encoded [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(encoded[:], value)
	_, _ = h.Write(encoded[:n])
}

func writeFingerprintString(h hash.Hash, value string) {
	writeFingerprintBytes(h, []byte(value))
}

func writeFingerprintBytes(h hash.Hash, value []byte) {
	writeFingerprintUint(h, uint64(len(value)))
	_, _ = h.Write(value)
}

func appendFingerprintValue(dst []byte, value any) []byte {
	if value == nil {
		return append(dst, 0)
	}
	return appendFingerprintReflectValue(dst, reflect.ValueOf(value))
}

func appendFingerprintReflectValue(dst []byte, value reflect.Value) []byte {
	if !value.IsValid() {
		return append(dst, 0)
	}
	dst = append(dst, 1)
	dst = appendFingerprintStringBytes(dst, fingerprintTypeName(value.Type()))
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return append(dst, 0)
		}
		dst = append(dst, 1)
		return appendFingerprintReflectValue(dst, value.Elem())
	case reflect.Pointer:
		if value.IsNil() {
			return append(dst, 0)
		}
		dst = append(dst, 1)
		return appendFingerprintReflectValue(dst, value.Elem())
	case reflect.Bool:
		if value.Bool() {
			return append(dst, 1)
		}
		return append(dst, 0)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return appendFingerprintUintBytes(dst, uint64(value.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return appendFingerprintUintBytes(dst, value.Uint())
	case reflect.Float32:
		return appendFingerprintUintBytes(dst, uint64(math.Float32bits(float32(value.Float()))))
	case reflect.Float64:
		return appendFingerprintUintBytes(dst, math.Float64bits(value.Float()))
	case reflect.Complex64:
		complexValue := complex64(value.Complex())
		dst = appendFingerprintUintBytes(dst, uint64(math.Float32bits(real(complexValue))))
		return appendFingerprintUintBytes(dst, uint64(math.Float32bits(imag(complexValue))))
	case reflect.Complex128:
		complexValue := value.Complex()
		dst = appendFingerprintUintBytes(dst, math.Float64bits(real(complexValue)))
		return appendFingerprintUintBytes(dst, math.Float64bits(imag(complexValue)))
	case reflect.String:
		return appendFingerprintStringBytes(dst, value.String())
	case reflect.Slice:
		if value.IsNil() {
			return append(dst, 0)
		}
		dst = append(dst, 1)
		fallthrough
	case reflect.Array:
		dst = appendFingerprintUintBytes(dst, uint64(value.Len()))
		for i := 0; i < value.Len(); i++ {
			dst = appendFingerprintReflectValue(dst, value.Index(i))
		}
		return dst
	case reflect.Struct:
		if value.Type() == reflect.TypeOf(time.Time{}) && value.CanInterface() {
			if encoded, err := value.Interface().(time.Time).MarshalBinary(); err == nil {
				dst = append(dst, 'T')
				return appendFingerprintStringBytes(dst, string(encoded))
			}
		}
		dst = appendFingerprintUintBytes(dst, uint64(value.NumField()))
		for i := 0; i < value.NumField(); i++ {
			dst = appendFingerprintStringBytes(dst, value.Type().Field(i).Name)
			dst = appendFingerprintReflectValue(dst, value.Field(i))
		}
		return dst
	case reflect.Map:
		if value.IsNil() {
			return append(dst, 0)
		}
		dst = append(dst, 1)
		entries := make([][]byte, 0, value.Len())
		iter := value.MapRange()
		for iter.Next() {
			entry := appendFingerprintReflectValue(nil, iter.Key())
			entry = appendFingerprintReflectValue(entry, iter.Value())
			entries = append(entries, entry)
		}
		sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i], entries[j]) < 0 })
		dst = appendFingerprintUintBytes(dst, uint64(len(entries)))
		for _, entry := range entries {
			dst = appendFingerprintStringBytes(dst, string(entry))
		}
		return dst
	case reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return appendFingerprintUintBytes(dst, uint64(value.Pointer()))
	default:
		if value.CanInterface() {
			return appendFingerprintStringBytes(dst, fmt.Sprintf("%#v", value.Interface()))
		}
		return dst
	}
}

func fingerprintTypeName(typ reflect.Type) string {
	if typ.PkgPath() == "" {
		return typ.String()
	}
	return typ.PkgPath() + "." + typ.String()
}

func appendFingerprintUintBytes(dst []byte, value uint64) []byte {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	return append(dst, encoded[:]...)
}

func appendFingerprintStringBytes(dst []byte, value string) []byte {
	dst = appendFingerprintUintBytes(dst, uint64(len(value)))
	return append(dst, value...)
}
