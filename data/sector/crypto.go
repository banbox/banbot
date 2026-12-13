// Package sector holds the built-in crypto sector dictionary: a deterministic
// default classification of crypto base assets (L1, L2, DeFi, AI_DePin, Meme,
// Gaming, Infra, Other). It is reference data, not engine logic; factor
// evaluation consumes it only as the default when no membership sector scheme
// is configured (see factor/core SectorCode and the sector-* operators).
package sector

import "strings"

const (
	NameOther   = "Other"
	NameL1      = "L1"
	NameL2      = "L2"
	NameDeFi    = "DeFi"
	NameAIDePin = "AI_DePin"
	NameMeme    = "Meme"
	NameGaming  = "Gaming"
	NameInfra   = "Infra"
)

const (
	CodeOther   = 0
	CodeL1      = 1
	CodeL2      = 2
	CodeDeFi    = 3
	CodeAIDePin = 4
	CodeMeme    = 5
	CodeGaming  = 6
	CodeInfra   = 7
)

var cryptoCodeByName = map[string]int{
	NameOther:   CodeOther,
	NameL1:      CodeL1,
	NameL2:      CodeL2,
	NameDeFi:    CodeDeFi,
	NameAIDePin: CodeAIDePin,
	NameMeme:    CodeMeme,
	NameGaming:  CodeGaming,
	NameInfra:   CodeInfra,
}

var byBase = map[string]string{
	// L1
	"BTC": NameL1, "ETH": NameL1, "SOL": NameL1, "BNB": NameL1,
	"AVAX": NameL1, "ADA": NameL1, "DOT": NameL1, "NEAR": NameL1,
	"ATOM": NameL1, "SUI": NameL1, "APT": NameL1, "SEI": NameL1,
	"TIA": NameL1, "TON": NameL1, "TRX": NameL1, "XRP": NameL1,
	"LTC": NameL1, "BCH": NameL1, "ETC": NameL1,

	// L2
	"ARB": NameL2, "OP": NameL2, "MATIC": NameL2, "POL": NameL2,
	"STRK": NameL2, "ZK": NameL2, "MNT": NameL2, "IMX": NameL2,
	"METIS": NameL2, "BLAST": NameL2, "STX": NameL2,

	// DeFi
	"UNI": NameDeFi, "AAVE": NameDeFi, "MKR": NameDeFi, "SKY": NameDeFi,
	"LDO": NameDeFi, "CRV": NameDeFi, "SNX": NameDeFi, "COMP": NameDeFi,
	"PENDLE": NameDeFi, "DYDX": NameDeFi, "GMX": NameDeFi, "JUP": NameDeFi,
	"RAY": NameDeFi, "ENA": NameDeFi, "ONDO": NameDeFi, "1INCH": NameDeFi,
	"SUSHI": NameDeFi, "RUNE": NameDeFi, "INJ": NameDeFi,

	// AI_DePin (NEAR retains its primary single label in L1)
	"FET": NameAIDePin, "RNDR": NameAIDePin, "RENDER": NameAIDePin,
	"TAO": NameAIDePin, "WLD": NameAIDePin, "ARKM": NameAIDePin,
	"AGIX": NameAIDePin, "OCEAN": NameAIDePin, "AKT": NameAIDePin,
	"IO": NameAIDePin, "GRT": NameAIDePin, "THETA": NameAIDePin,
	"AR": NameAIDePin, "FIL": NameAIDePin,

	// Meme
	"DOGE": NameMeme, "SHIB": NameMeme, "PEPE": NameMeme, "WIF": NameMeme,
	"BONK": NameMeme, "FLOKI": NameMeme, "MEME": NameMeme, "BOME": NameMeme,
	"TRUMP": NameMeme, "TURBO": NameMeme, "NEIRO": NameMeme, "ORDI": NameMeme,
	"1000SATS": NameMeme, "SATS": NameMeme,

	// Gaming
	"AXS": NameGaming, "SAND": NameGaming, "MANA": NameGaming, "GALA": NameGaming,
	"APE": NameGaming, "GMT": NameGaming, "ILV": NameGaming, "PIXEL": NameGaming,
	"PORTAL": NameGaming, "BEAMX": NameGaming, "BEAM": NameGaming,
	"RONIN": NameGaming, "RON": NameGaming, "NOT": NameGaming, "HMSTR": NameGaming,

	// Infra
	"LINK": NameInfra, "PYTH": NameInfra, "API3": NameInfra, "TRB": NameInfra,
	"BAND": NameInfra, "W": NameInfra, "ZRO": NameInfra, "AXL": NameInfra,
	"ENS": NameInfra, "EIGEN": NameInfra, "ETHFI": NameInfra,
}

// NormalizeBase extracts the canonical uppercase base asset ticker
// from spot or perpetual symbols (e.g. "1000PEPE/USDT:USDT" -> "PEPE",
// "BTC/USDT" -> "BTC", "AAVEUSDT" -> "AAVE").
func NormalizeBase(symbol string) string {
	s := strings.ToUpper(strings.TrimSpace(symbol))
	if s == "" {
		return ""
	}
	if idx := strings.IndexByte(s, ':'); idx >= 0 {
		s = s[:idx]
	}
	hasSep := false
	for _, sep := range []byte{'/', '-', '_'} {
		if idx := strings.IndexByte(s, sep); idx >= 0 {
			s = s[:idx]
			hasSep = true
			break
		}
	}
	if !hasSep {
		if _, direct := byBase[s]; !direct {
			for _, quote := range []string{"USDT", "USDC", "FDUSD", "BUSD", "TUSD", "USDP"} {
				if len(s) > len(quote)+1 && strings.HasSuffix(s, quote) {
					s = strings.TrimSuffix(s, quote)
					break
				}
			}
		}
	}
	for _, mult := range []string{"1000000", "100000", "10000", "1000", "1M"} {
		if len(s) > len(mult) && strings.HasPrefix(s, mult) {
			s = strings.TrimPrefix(s, mult)
			break
		}
	}
	return s
}

// Crypto returns the deterministic built-in sector label ("L1", "L2",
// "DeFi", "AI_DePin", "Meme", "Gaming", "Infra", or "Other") for symbol.
func Crypto(symbol string) string {
	base := NormalizeBase(symbol)
	if sector, ok := byBase[base]; ok {
		return sector
	}
	return NameOther
}

// CryptoCode returns the deterministic numeric sector ID (0..7) for symbol.
func CryptoCode(symbol string) int {
	return cryptoCodeByName[Crypto(symbol)]
}
