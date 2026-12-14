package fin

// FinFieldMeta describes one standard fundamentals field: the unit and sign convention every adapter converts to
// (the banexg fin dictionary, banexg/fin_dict.go) and what it holds. Fields a source publishes beyond the standard
// ones (the `extra` figures) are in the source's own unit and have no entry.
//
// Unit: currency (the row's currency, in units, not thousands or millions), currency_per_share, shares (single
// shares), ratio (decimal, 0.05 = 5%) or multiple (a plain number).
// Sign: positive (a normally positive amount; a cost or expense is a positive amount), signed (either sign; a loss
// is negative) or outflow_negative (a cash outflow, normally negative).
type FinFieldMeta struct {
	Statement   string `json:"statement"`
	Name        string `json:"name"`
	Unit        string `json:"unit"`
	Sign        string `json:"sign"`
	Description string `json:"description"`
}

var finFieldMeta = []FinFieldMeta{
	{"income", "revenue", "currency", "positive", "total operating revenue"},
	{"income", "cost_of_revenue", "currency", "positive", "cost of goods and services sold (a positive amount)"},
	{"income", "gross_profit", "currency", "signed", "revenue minus cost of revenue"},
	{"income", "operating_expense", "currency", "positive", "total operating expenses excluding cost of revenue (a positive amount)"},
	{"income", "rd_expense", "currency", "positive", "research and development expense (a positive amount)"},
	{"income", "sga_expense", "currency", "positive", "selling, general and administrative expense (a positive amount)"},
	{"income", "operating_income", "currency", "signed", "operating profit; a loss is negative"},
	{"income", "interest_expense", "currency", "positive", "interest expense (a positive amount)"},
	{"income", "pretax_income", "currency", "signed", "profit before income tax; a loss is negative"},
	{"income", "income_tax", "currency", "positive", "income tax expense (a positive amount)"},
	{"income", "net_income_total", "currency", "signed", "net profit including minority interests; a loss is negative"},
	{"income", "net_income", "currency", "signed", "net profit attributable to the parent's (common) shareholders; a loss is negative"},
	{"income", "ebit", "currency", "signed", "earnings before interest and tax"},
	{"income", "ebitda", "currency", "signed", "earnings before interest, tax, depreciation and amortization"},
	{"income", "eps_basic", "currency_per_share", "signed", "basic earnings per share"},
	{"income", "eps_diluted", "currency_per_share", "signed", "diluted earnings per share"},
	{"balance", "total_assets", "currency", "positive", "total assets"},
	{"balance", "current_assets", "currency", "positive", "current assets"},
	{"balance", "cash", "currency", "positive", "cash and cash equivalents"},
	{"balance", "receivables", "currency", "positive", "accounts (trade) receivable"},
	{"balance", "inventory", "currency", "positive", "inventory"},
	{"balance", "fixed_assets", "currency", "positive", "property, plant and equipment, net"},
	{"balance", "goodwill", "currency", "positive", "goodwill"},
	{"balance", "intangibles", "currency", "positive", "intangible assets excluding goodwill"},
	{"balance", "total_liabilities", "currency", "positive", "total liabilities"},
	{"balance", "current_liabilities", "currency", "positive", "current liabilities"},
	{"balance", "payables", "currency", "positive", "accounts (trade) payable"},
	{"balance", "short_debt", "currency", "positive", "short-term borrowings"},
	{"balance", "long_debt", "currency", "positive", "long-term borrowings"},
	{"balance", "total_equity_total", "currency", "signed", "total equity including minority interests"},
	{"balance", "total_equity", "currency", "signed", "equity attributable to the parent's shareholders"},
	{"balance", "minority_interest", "currency", "signed", "minority interest"},
	{"balance", "retained_earnings", "currency", "signed", "retained earnings; accumulated losses are negative"},
	{"cashflow", "cash_from_operations", "currency", "signed", "net cash from operating activities; inflows positive, outflows negative"},
	{"cashflow", "cash_from_investing", "currency", "signed", "net cash from investing activities; inflows positive, outflows negative"},
	{"cashflow", "cash_from_financing", "currency", "signed", "net cash from financing activities; inflows positive, outflows negative"},
	{"cashflow", "capex", "currency", "outflow_negative", "purchase of fixed and intangible assets, an outflow (normally negative)"},
	{"cashflow", "dividends_paid", "currency", "outflow_negative", "dividends paid, an outflow (normally negative)"},
	{"cashflow", "depreciation_amortization", "currency", "positive", "depreciation and amortization"},
	{"cashflow", "free_cash_flow", "currency", "signed", "cash from operations plus capex"},
	{"cashflow", "net_change_in_cash", "currency", "signed", "net change in cash and cash equivalents"},
	{"valuation", "market_cap", "currency", "positive", "total market value"},
	{"valuation", "float_market_cap", "currency", "positive", "market value of the free-float (tradable) shares"},
	{"valuation", "shares_total", "shares", "positive", "total shares outstanding"},
	{"valuation", "shares_float", "shares", "positive", "tradable (float) shares"},
	{"valuation", "pe", "multiple", "signed", "price over earnings of the last fiscal year"},
	{"valuation", "pe_ttm", "multiple", "signed", "price over trailing twelve months earnings"},
	{"valuation", "pe_forward", "multiple", "signed", "price over forward earnings"},
	{"valuation", "pb", "multiple", "signed", "price over book value"},
	{"valuation", "ps", "multiple", "positive", "price over sales of the last fiscal year"},
	{"valuation", "ps_ttm", "multiple", "positive", "price over trailing twelve months sales"},
	{"valuation", "dividend_yield", "ratio", "positive", "decimal (0.05 = 5%), trailing twelve months unless the adapter says otherwise"},
	{"valuation", "turnover_rate", "ratio", "positive", "traded shares over total shares of the day, decimal"},
	{"valuation", "enterprise_value", "currency", "signed", "enterprise value"},
	{"valuation", "ev_ebitda", "multiple", "signed", "enterprise value over EBITDA"},
	{"valuation", "roe", "ratio", "signed", "return on equity, decimal"},
	{"valuation", "roa", "ratio", "signed", "return on assets, decimal"},
}

// FinFieldCatalog lists the metadata of every standard field, statements in FinStatements order and fields in
// column order.
func FinFieldCatalog() []FinFieldMeta {
	out := make([]FinFieldMeta, 0, len(finFieldMeta))
	for _, statement := range finStatements {
		for _, name := range finStdFields[statement] {
			for _, meta := range finFieldMeta {
				if meta.Statement == statement && meta.Name == name {
					out = append(out, meta)
				}
			}
		}
	}
	return out
}
