// Package klinefx holds a fixed daily BTC kline sample shared by tests (test-only; layer 8).
package klinefx

import (
	ta "github.com/banbox/banta"
)

var (
	DataKline = []ta.Kline{{Time: 1688169600000, Open: 30460.2, High: 30668.2, Low: 30311.3, Close: 30573.6, Volume: 135520.246},
		{Time: 1688256000000, Open: 30573.6, High: 30800, Low: 30149.9, Close: 30612.7, Volume: 231866.18800000002},
		{Time: 1688342400000, Open: 30612.7, High: 31395.2, Low: 30559.4, Close: 31149, Volume: 370293.2360000001},
		{Time: 1688428800000, Open: 31149, High: 31319.4, Low: 30600, Close: 30756.1, Volume: 300832.26},
		{Time: 1688515200000, Open: 30756.1, High: 30875.2, Low: 30175.8, Close: 30488.4, Volume: 294896.578},
		{Time: 1688601600000, Open: 30488.4, High: 31568, Low: 29818, Close: 29874.4, Volume: 721267.2189999999},
		{Time: 1688688000000, Open: 29874.3, High: 30443.6, Low: 29680, Close: 30327.9, Volume: 337801.65400000004},
		{Time: 1688774400000, Open: 30328, High: 30380, Low: 30026.8, Close: 30269.3, Volume: 138734.49300000002},
		{Time: 1688860800000, Open: 30269.2, High: 30443.4, Low: 30042, Close: 30147.8, Volume: 162296.263},
		{Time: 1688947200000, Open: 30147.8, High: 31040, Low: 29928.8, Close: 30396.9, Volume: 429115.53699999995},
		{Time: 1689033600000, Open: 30396.9, High: 30804.9, Low: 30261.4, Close: 30608.4, Volume: 298904.7469999999},
		{Time: 1689120000000, Open: 30608.3, High: 30980.5, Low: 30186, Close: 30368.9, Volume: 425058.257},
		{Time: 1689206400000, Open: 30368.9, High: 31850, Low: 30233, Close: 31441.7, Volume: 696023.5100000001},
		{Time: 1689292800000, Open: 31441.6, High: 31640, Low: 29876.6, Close: 30293.3, Volume: 538692.2459999999},
		{Time: 1689379200000, Open: 30293.3, High: 30380, Low: 30220.2, Close: 30276.4, Volume: 111622.47400000002},
		{Time: 1689465600000, Open: 30276.5, High: 30441.6, Low: 30050, Close: 30216.8, Volume: 173805.94},
		{Time: 1689552000000, Open: 30216.9, High: 30329.7, Low: 29630, Close: 30126.1, Volume: 344113.42699999997},
		{Time: 1689638400000, Open: 30126, High: 30227.5, Low: 29400, Close: 29845.6, Volume: 337396.417},
		{Time: 1689724800000, Open: 29845.7, High: 30178.5, Low: 29745, Close: 29895.5, Volume: 298418.854},
		{Time: 1689811200000, Open: 29895.5, High: 30420, Low: 29468.8, Close: 29791, Volume: 410263.76399999997},
		{Time: 1689897600000, Open: 29791, High: 30056.2, Low: 29705.9, Close: 29891.4, Volume: 221145.07399999994},
		{Time: 1689984000000, Open: 29891.5, High: 29986, Low: 29602.2, Close: 29783.5, Volume: 143375.95600000003},
		{Time: 1690070400000, Open: 29783.5, High: 30368.2, Low: 29718.9, Close: 30070.8, Volume: 224713.84599999996},
		{Time: 1690156800000, Open: 30070.9, High: 30091.7, Low: 28830, Close: 29163.8, Volume: 434182.417},
		{Time: 1690243200000, Open: 29163.8, High: 29379.5, Low: 29033, Close: 29216.3, Volume: 196438.618},
		{Time: 1690329600000, Open: 29216.2, High: 29670.5, Low: 29083, Close: 29336, Volume: 318527.58199999994},
		{Time: 1690416000000, Open: 29336, High: 29558.4, Low: 29065.5, Close: 29209.7, Volume: 223376.53400000007},
		{Time: 1690502400000, Open: 29209.8, High: 29535.7, Low: 29112.8, Close: 29299.9, Volume: 221299.86699999997},
		{Time: 1690588800000, Open: 29300, High: 29397.9, Low: 29237.5, Close: 29339.1, Volume: 87100.719},
		{Time: 1690675200000, Open: 29339.1, High: 29442.5, Low: 29006, Close: 29271.1, Volume: 169901.253},
		{Time: 1690761600000, Open: 29271.2, High: 29525.8, Low: 29100, Close: 29220.8, Volume: 230381.72199999998},
		{Time: 1690848000000, Open: 29220.8, High: 29735, Low: 28550, Close: 29701.2, Volume: 442328.643},
		{Time: 1690934400000, Open: 29701.2, High: 30059.9, Low: 28906.3, Close: 29170.1, Volume: 491725.49199999997},
		{Time: 1691020800000, Open: 29170.2, High: 29440, Low: 28955.4, Close: 29180.2, Volume: 251967.94199999998},
		{Time: 1691107200000, Open: 29180.1, High: 29323.8, Low: 28780, Close: 29101.1, Volume: 229395.67300000004},
		{Time: 1691193600000, Open: 29101.1, High: 29145, Low: 28960, Close: 29057.7, Volume: 82508.624},
		{Time: 1691280000000, Open: 29057.7, High: 29199, Low: 28978.5, Close: 29075.9, Volume: 103094.43999999999},
		{Time: 1691366400000, Open: 29075.9, High: 29274.5, Low: 28682.3, Close: 29202.7, Volume: 297752.4390000001},
		{Time: 1691452800000, Open: 29202.7, High: 30250, Low: 29132.4, Close: 29759, Volume: 459269.80100000004},
		{Time: 1691539200000, Open: 29758.9, High: 30149.7, Low: 29362, Close: 29572.8, Volume: 362009.70100000006},
		{Time: 1691625600000, Open: 29572.9, High: 29729.8, Low: 29303.7, Close: 29443.7, Volume: 234546.03800000003},
		{Time: 1691712000000, Open: 29443.7, High: 29565.1, Low: 29220, Close: 29415.5, Volume: 179044.008},
		{Time: 1691798400000, Open: 29415.5, High: 29470, Low: 29360, Close: 29420.7, Volume: 56238.034999999996},
		{Time: 1691884800000, Open: 29420.8, High: 29463, Low: 29256.6, Close: 29293.3, Volume: 84190.505},
		{Time: 1691971200000, Open: 29293.3, High: 29686.7, Low: 29070, Close: 29419.5, Volume: 295035.38300000003},
		{Time: 1692057600000, Open: 29419.5, High: 29492.1, Low: 29050, Close: 29188.8, Volume: 191289.959},
		{Time: 1692144000000, Open: 29188.9, High: 29257.4, Low: 28705.1, Close: 28714.4, Volume: 280543.0889999999},
		{Time: 1692230400000, Open: 28714.4, High: 28775.9, Low: 24581, Close: 26609.7, Volume: 868508.2199999996},
		{Time: 1692316800000, Open: 26609.7, High: 26818, Low: 25600, Close: 26042.1, Volume: 522375.31599999993},
		{Time: 1692403200000, Open: 26042, High: 26269.4, Low: 25783.4, Close: 26088.3, Volume: 202219.153},
		{Time: 1692489600000, Open: 26088.4, High: 26285, Low: 25948.5, Close: 26175.9, Volume: 141089.85},
		{Time: 1692576000000, Open: 26175.9, High: 26280, Low: 25800, Close: 26115.4, Volume: 232505.26499999993},
		{Time: 1692662400000, Open: 26115.4, High: 26128.2, Low: 25280, Close: 26044.4, Volume: 313113.576},
		{Time: 1692748800000, Open: 26044.5, High: 26806, Low: 25800, Close: 26419.2, Volume: 412969.02800000005},
		{Time: 1692835200000, Open: 26419.2, High: 26568.3, Low: 25835, Close: 26164.6, Volume: 286753.33699999994},
		{Time: 1692921600000, Open: 26164.6, High: 26300, Low: 25754.4, Close: 26051.7, Volume: 274830.49399999995},
		{Time: 1693008000000, Open: 26051.7, High: 26129.4, Low: 25969, Close: 26004.3, Volume: 63925.861999999994},
		{Time: 1693094400000, Open: 26004.3, High: 26173.6, Low: 25955.6, Close: 26087.7, Volume: 86505.398},
	}
)

func RunFakeEnv(env *ta.BarEnv, barCb func(int, ta.Kline)) {
	env.Reset()
	for i, bar := range DataKline {
		env.OnBar(bar.Time, bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, bar.Quote, bar.BuyVolume, bar.TradeNum)
		if barCb != nil {
			barCb(i, bar)
		}
	}
}
