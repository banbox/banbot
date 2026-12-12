package marketstate

// PriceExpireMS is the default staleness limit for cached prices.
const PriceExpireMS = int64(60000)

// PriceStrictExpireMS is the stricter staleness limit (10s) for callers that
// decide on the price instead of tolerating PriceExpireMS.
const PriceStrictExpireMS = int64(10000)

const Day10MSecs = int64(864000000)
