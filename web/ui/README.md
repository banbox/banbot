# BanBot UI
这是交易机器人banbot的前端部分；K线使用Klinecharts；基于sveltekit架构；ui使用daisyUI+tailwind

## 开发笔记
**国际化**  
使用inlang的国际化[插件](https://inlang.com/m/gerre34r/library-inlang-paraglideJs/sveltekit)
1. 在 project.inlang/settings.json 中添加语言标签，并在 messages 文件夹下添加语言文件。
2. 在需要使用语言标签的地方，使用:
```typescript
import * as m from '$lib/paraglide/messages.js'
m.hello()
m['hello']()
```

**注册新指标**  
在 src/lib/coms.ts 中添加新指标的字段和默认参数。

**编译为静态资源**  
使用 Node.js 22.17 或更高版本。`vite.config.ts` 中的 SvelteKit 插件配置了 `adapter-static`，执行 `npm ci` 和 `npm run build` 即可在 `dist` 目录下生成静态资源。

**云端指标**  
本项目原生支持云端指标加载和显示，后端需提供`/kline/all_inds`和`/kline/calc_ind`接口，具体参数请参考`src/lib/indicators/cloudInds.ts`

## Developing
初始化：`npm install` (or `pnpm install` or `yarn`):

```bash
npx @inlang/paraglide-js compile --project ./project.inlang --outdir ./src/lib/paraglide

npm run dev
```

## 实盘审批

控制台的审批入口显示当前机器人账户的待处理数。`/dash/approvals?id=<32 位十六进制编号>` 打开审批详情，展示影响预览、执行结果和对账结论。与申请人不同的同账户管理员可重新输入自己的密码，批准、拒绝或将待人工核实的记录标记为已核实。冲突时页面重新加载状态。

内置助手在 `tool_result.result.data.confirmation_required` 为 `true` 时，使用同一结果中的 `approval_id` 显示审批入口。

## Building
已创建github workflow，在修改前端资源文件后自动执行编译，下载dist.zip即可。 
```bash
npm run build

npm run preview
```
