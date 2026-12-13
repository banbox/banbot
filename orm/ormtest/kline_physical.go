package ormtest

import "github.com/banbox/banbot/orm"

// cryptoFam is set in init: the family registry is itself built by an init of the package.
var CryptoFam *orm.BarFamily

func init() { CryptoFam = orm.BarFamilyByName(orm.BarFamilyCrypto) }

// physicalRowForTest is one scanned row of the crypto family: seven float columns and trade_num.
func PhysicalRowForTest(open, high, low, close, volume, quote, buyVolume float64, tradeNum int64) []any {
	return []any{&open, &high, &low, &close, &volume, &quote, &buyVolume, &tradeNum}
}
