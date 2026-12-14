# 国内股票、期货等市场

本目录是国内市场的背景资料。banbot 经 banexg 场所适配器接入国内市场：`tushare`（A 股只读数据源：行情、日历、复权因子、基本面、指数成分）、`china`（国内期货/期权合约规则库，离线）、`tqsdk`（天勤 TqSdk：期货/期权行情与交易，规则与费用沿用 `china`）；场所与市场配置见 [bandoc 多市场指南](../../bandoc/zh-CN/guide/multi_market.md)，各适配器的凭证与限制见 banexg 对应 `exchanges/<名>/readme.md`。AKShare、CTP 直连、XTP 等没有内置适配，下文只是接入时的参考。连续合约、换月与交易规则的 banbot 实现见 [future.md](future.md) 末节与 [project/02_data_storage.md](../project/02_data_storage.md)。

## 行情数据源
### tushare api
https://tushare.pro/document/2  
大部分接口需要积分，积分一年有效。支持python/api获取数据。

### akshare/aktools api (新浪、腾讯)
https://akshare.akfamily.xyz/introduction.html  
包含股票、期货、外汇、宏观、东财、新浪、腾讯、港美股、基金等。支持python/api获取数据。  

### 天勤TqSdk python
https://doc.shinnytech.com/tqsdk/latest/intro.html  
包含股票、期货、港美股、基金等，支持回测、实盘。支持python。

### 立得行情数据API
http://ldhqsj.com/  
收费数据。包含股票、期货、外汇、指数、基金、债券等。支持api获取数据。

## AKShare 数据接入（非内置，仅供自行对接）
启动本地api：
```shell
python -m aktools
```

## 期货交易指引
[文档](future.md)

## 实盘程序化交易
### 期货程序化交易
banbot 内置经 `tqsdk` 的行情与交易；自行直连时首推CTP，开通门槛低，接口全面。[CTP接入文档](./ctp.md)

### 股票程序化交易
股票监管较严，不允许公网api下单。目前主要有柜台api、文件单、量化交易终端、破解接口四种方式。  

**柜台api**  
服务器托管内网运行，稳定合规，速度最快。资金门槛较高，需要自行对接api。  
中泰XTP，恒生UFT，顶点HTS，金证FGS，宽睿OES，华宝LTS（可搜索柜台极速交易系统对比）  

**文件单**  
可本地接入，灵活，门槛较高，处于灰色地带。  
迅投PB、恒生PB、ptrade  

**量化交易终端**  
使用知名软件终端，使用内置语言，灵活度受限。  
tbquant、聚宽、迅投qmt、恒生ptrade、同花顺、TradeStation

**破解接口**  
无资金门槛，不合规，不稳定。  
通达信破解版、券商网页交易、同花顺api  
