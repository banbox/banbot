package orm

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"

	"github.com/banbox/banexg"
)

// barPeriphInstruments is one instrument per bar family (sid 101..104) plus a default-family one without an asset.
func BarPeriphInstruments() map[string]*Instrument {
	return map[string]*Instrument{
		BarFamilyCrypto: {ID: 101, Scope: "cex", Symbol: "BTC/USDT:USDT", Asset: banexg.AssetCrypto, Kind: KindPerp},
		BarFamilyStock:  {ID: 102, Scope: "XSHG", Symbol: "600519.SH", Asset: banexg.AssetStock, Kind: KindSpot},
		BarFamilyFuture: {ID: 103, Scope: "XSGE", Symbol: "rb2610.SHF", Asset: banexg.AssetFuture, Kind: KindFuture},
		BarFamilyBond:   {ID: 105, Scope: "XSHG", Symbol: "019547.SH", Asset: banexg.AssetBond, Kind: KindSpot},
		BarFamilyFX:     {ID: 104, Scope: "fxv", Symbol: "EUR/USD", Asset: banexg.AssetForex, Kind: KindSpot},
	}
}

// legacyPhysicalDigest is the data digest the manifest produced for the fixed crypto column list.
func LegacyPhysicalDigest(rows [][9]float64) string {
	hasher := sha256.New()
	_, _ = hasher.Write([]byte("banbot-physical-kline-data-v1\x00"))
	var encoded [8]byte
	for _, row := range rows {
		binary.BigEndian.PutUint64(encoded[:], uint64(int64(row[0])))
		_, _ = hasher.Write(encoded[:])
		for _, value := range row[1:8] {
			if value == 0 {
				value = 0
			}
			binary.BigEndian.PutUint64(encoded[:], math.Float64bits(value))
			_, _ = hasher.Write(encoded[:])
		}
		binary.BigEndian.PutUint64(encoded[:], uint64(int64(row[8])))
		_, _ = hasher.Write(encoded[:])
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func PhysicalFamilyRow(fam *BarFamily, vals map[string]any) []any {
	out := make([]any, len(fam.Fields))
	for i, f := range fam.Fields {
		val, ok := vals[f.Name]
		if f.Type == "int" {
			var p *int64
			if ok && val != nil {
				v := val.(int64)
				p = &v
			}
			out[i] = p
			continue
		}
		var p *float64
		if ok && val != nil {
			v := val.(float64)
			p = &v
		}
		out[i] = p
	}
	return out
}

func IsCoreBarColumn(name string) bool {
	for _, f := range OhlcvBarFields {
		if f.Name == name {
			return true
		}
	}
	return false
}
