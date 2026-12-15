package config

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
)

// The capital of a time-series account is the amount of the bot's budget allocated to it, in the currency the account
// settles in: `accounts.<name>.wallet_amounts.<currency>` when the account writes it, else the top-level
// `wallet_amounts.<currency>`. The top-level amount is one budget, not a per-account default: it is never split, so
// two real accounts that settle in the same currency would each read all of it (the risk budget doubles); a real run
// (prod, test) refuses that and asks for an explicit amount per account.

// AccountCapital returns the declared capital of account in currency and whether the account writes it itself
// (accounts.<name>.wallet_amounts) rather than inheriting the top-level amount. A missing amount is 0.
func (c *Config) AccountCapital(account, currency string) (amount float64, own bool) {
	if c == nil {
		return 0, false
	}
	if declared := c.Accounts[account]; declared != nil {
		if value, ok := declared.WalletAmounts[currency]; ok {
			return value, true
		}
	}
	return c.WalletAmounts[currency], false
}

// StaticSettlement is the settlement currency a unified symbol names without any venue metadata: the settle part
// of a contract (`BTC/USDT:USDT` -> USDT), else the quote of a spot pair (`BTC/USDT` -> USDT); "" when the symbol
// carries none (stocks, futures codes, short names).
func StaticSettlement(symbol string) string {
	_, quote, settle, _ := core.SplitSymbol(symbol)
	if settle != "" {
		return settle
	}
	return quote
}

// SettlementOf is the one currency an account settles in: the only currency its instruments name, else the base
// currency when the instruments name it (the others are refused per instrument at bind), else an error. An
// instrument set that names no currency settles in the base currency.
func SettlementOf(currencies map[string]bool, base string) (string, error) {
	switch {
	case len(currencies) == 0:
		if base == "" {
			return "", errors.New("no instrument names a settlement currency and no base_currency is set")
		}
		return base, nil
	case len(currencies) == 1:
		for currency := range currencies {
			return currency, nil
		}
	case currencies[base]:
		return base, nil
	}
	names := make([]string, 0, len(currencies))
	for currency := range currencies {
		names = append(names, currency)
	}
	sort.Strings(names)
	return "", fmt.Errorf("the instruments settle in %s and none of them in base_currency %q: one execution account settles in one currency", strings.Join(names, ", "), base)
}

// PairSettlement is the settlement currency of a pair of an account as far as the configuration tells: the settle or
// quote part of its name, else the single currency the markets that can hold it declare; "" when neither says.
func (c *Config) PairSettlement(pair AccountPair) string {
	if currency := StaticSettlement(pair.Symbol); currency != "" {
		return currency
	}
	for _, label := range pair.Labels {
		if currency := c.Markets[label].DeclaredSettlement(); currency != "" {
			return currency
		}
	}
	return ""
}

// AccountSettlement is the currency account settles in, from its pairs (AccountPairs) and base_currency, for an
// account that declares no explicit instrument units. ok is false when the account has no pair, or its pairs name
// several currencies and none is base_currency.
func (c *Config) AccountSettlement(account string) (currency string, ok bool) {
	pairs := c.AccountPairs(account)
	if len(pairs) == 0 {
		return "", false
	}
	currencies := map[string]bool{}
	for _, pair := range pairs {
		if currency := c.PairSettlement(pair); currency != "" {
			currencies[currency] = true
		}
	}
	currency, err := SettlementOf(currencies, c.BaseCurrency)
	return currency, err == nil
}

// AccountWallet is the capital the preflight compares with the real balance of account: its capital in its settlement
// currency. An account whose settlement currency is not known statically gets the top-level wallet_amounts.
func (c *Config) AccountWallet(account string) map[string]float64 {
	if c == nil {
		return nil
	}
	currency, ok := c.AccountSettlement(account)
	if !ok {
		return c.WalletAmounts
	}
	amount, _ := c.AccountCapital(account, currency)
	if amount <= 0 {
		return nil
	}
	return map[string]float64{currency: amount}
}
