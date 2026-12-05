
# Q&A 常见问题
### 如何在回测时模拟滑点？
可通过设置`config.bt_net_cost`来模拟滑点，这是回测时下单延迟，单位：秒，默认15
### 如何确认实盘和回测一致？
您可将回测相同的配置改为实盘，运行一段时间，大概有几百笔订单之后，停止实盘。  
然后将回测配置`time_start`和`time_end`改为实盘的开始和结束时间，如`20240328`和`20240329`  
然后将回测配置`pairs`固定为实盘的标的列表，同时其他重要参数和实盘保持一致。  
运行回测，在回测输出目录得到`orders.gob`订单记录文件。  
然后执行下面命令，使用账户的API密钥从交易所拉取订单，并与回测订单对比（`--bot-name`、`--account`、`--bt-path`均必填，`--bt-path`可为`orders.gob`或其所在目录）。  
对比结果保存在数据目录下`exgOrders/cmp_orders.csv`。
```shell
bot tool cmp-orders --datadir /path/to/data --config live.yml --bot-name bot1 --account user1 --bt-path /path/to/backtest/orders.gob
```
`--amt-rate`（默认0.1）为判定两笔订单数量匹配的最大相对差异；`--skip-unhit`（默认开启）会跳过交易所没有任何订单的回测标的。
### 如何在机器人停止时发邮件通知？
```shell
yum install sendmail sendmail-cf mailx

# 设置发件人信息
vim /etc/mail.rc

set from=sender_addr
set smtp=smtp.server.com
set smtp-auth-user=sender_addr
set smtp-auth-password=sender_password
set smtp-auth=login

# 查看邮件
tail /var/log/maillog
```
然后将`check_bot.sh`复制到服务器，并执行`chmod +x check_bot.sh`授予可执行权限。  
然后在crontab中每隔5分钟执行脚本检查状态：
```text
3-58/5 * * * * /path_to/check_bot.sh bot1 user1@xxx.com user2@xxx.com
```
### 如何进行策略的超参数调优？
开发 Web 顶栏的「优化」可以从当前配置提交时序策略优化。选择采样器并填写参数范围，或用 `grid` 为各参数输入逗号分隔的取值。任务页显示进度、试验明细与双参数热力图，可取消排队或运行中的任务。开启滚动优化后可以按窗口查看入选参数与测试指标。

策略的超参数对收益稳定性至关重要。可在策略中定义各个超参数的上下限，然后使用超参数优化方法自动搜索最佳超参数组合。  
1. 策略中定义待优化超参数：`pol.Def("ma", 10, core.PNorm(5, 400))`；  
上面定义了一个正态分布的超参数，默认值10，上下限分别400和5，并自动使用默认值作为期望值；（也可使用`PNormF`指定期望值和倍率`Rate`）
2. 运行超参数优化；`bot optimize --out /path/to/results/opt.log --opt-rounds 40 --concur 3 --sampler bayes`；  
其中`--opt-rounds`指定单轮任务搜索轮次（默认30），`--sampler`指定搜索方法（默认bayes），支持:bayes/tpe/random/cmaes/ipop-cmaes/bipop-cmaes   
`--concur 3`设置并发进程，默认1，可根据CPU占用情况调整。  
`--each-pairs`可用于逐标的寻找最佳参数，但很容易过拟合，对于新数据表现不佳，谨慎使用。  
3. 运行结果收集：`bot tool collect-opt --in [dir_of_opt_out]`：  
`--in`参数为超参数优化结果输出日志目录；运行收集后会收集所有策略任务分数，降序输出。可自行选择top n个使用。  
> 新策略调优时，建议在`run_policy`中将dirt设为any，会将此任务拆分为long/short/both三种情况分别调优，多空拆分不一定比一起的分数更高。
### 几种超参数调优方法对比？
bayes在60%情况下优于其他优化方法，首推。  
cmaes/ipop-cmaes/bipop-cmaes三种方法大部分情况下结果很类似，bipop-cmaes略优，在30%情况下优于其他方法。  
tpe在15%情况下优于其他方法，可考虑用于对比。  
random相比其他方法没有突出优势，不建议。详见[超参数优化](../bandoc/zh-CN/guide/hyperopt.md)。
