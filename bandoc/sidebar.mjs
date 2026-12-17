// 站点侧栏：zh-CN 与 en-US 共用同一页面列表；label 为中文，translations 提供英文。
// slug 相对语言目录（guide/start 对应 zh-CN/guide/start.md 与 en-US/guide/start.md）。
export default [
  {
    "label": "开始",
    "translations": {
      "en-US": "Start"
    },
    "items": [
      {
        "label": "介绍",
        "translations": {
          "en-US": "Introduce"
        },
        "slug": "guide/start"
      },
      {
        "label": "快速开始",
        "translations": {
          "en-US": "Quick Start"
        },
        "slug": "guide/quick_local"
      },
      {
        "label": "典型使用流程",
        "translations": {
          "en-US": "Typical workflow"
        },
        "slug": "guide/workflow"
      },
      {
        "label": "Banbot基础",
        "translations": {
          "en-US": "Banbot Basics"
        },
        "slug": "guide/basic"
      },
      {
        "label": "命令行",
        "translations": {
          "en-US": "Commands"
        },
        "slug": "guide/bot_usage"
      },
      {
        "label": "CLI JSON 契约",
        "translations": {
          "en-US": "CLI JSON contracts"
        },
        "slug": "guide/cli_json"
      },
      {
        "label": "配置",
        "translations": {
          "en-US": "Configuration"
        },
        "slug": "guide/configuration"
      },
      {
        "label": "数据库",
        "translations": {
          "en-US": "Database"
        },
        "slug": "guide/database"
      },
      {
        "label": "自定义时序数据",
        "translations": {
          "en-US": "Custom Time-Series Data"
        },
        "slug": "guide/custom_data"
      },
      {
        "label": "自定义策略",
        "translations": {
          "en-US": "Custom Strategy"
        },
        "slug": "guide/strat_custom"
      },
      {
        "label": "多因子与截面",
        "translations": {
          "en-US": "Multi-factor strategies"
        },
        "slug": "guide/factor"
      },
      {
        "label": "统计套利与期现",
        "translations": {
          "en-US": "Statistical Arbitrage & Carry"
        },
        "slug": "guide/statarb"
      },
      {
        "label": "回测",
        "translations": {
          "en-US": "Backtesting"
        },
        "slug": "guide/backtest"
      },
      {
        "label": "品种管理器",
        "translations": {
          "en-US": "Symbol Manager"
        },
        "slug": "guide/pair_filters"
      },
      {
        "label": "实时交易",
        "translations": {
          "en-US": "Live Trading"
        },
        "slug": "guide/live_trading"
      },
      {
        "label": "共享账户与 Hub",
        "translations": {
          "en-US": "Shared accounts and Hub"
        },
        "slug": "guide/execution"
      },
      {
        "label": "Dashboard 与统计 API",
        "translations": {
          "en-US": "Dashboard and statistics API"
        },
        "slug": "guide/dashboard_api"
      },
      {
        "label": "消息通知",
        "translations": {
          "en-US": "Notifications"
        },
        "slug": "guide/notifications"
      },
      {
        "label": "常见问题",
        "translations": {
          "en-US": "Q & A"
        },
        "slug": "guide/faq"
      }
    ]
  },
  {
    "label": "多市场",
    "translations": {
      "en-US": "Multi-market"
    },
    "items": [
      {
        "label": "多市场配置",
        "translations": {
          "en-US": "Multi-market configuration"
        },
        "slug": "guide/multi_market"
      },
      {
        "label": "交易日历与时段",
        "translations": {
          "en-US": "Calendars and sessions"
        },
        "slug": "guide/calendar_sessions"
      },
      {
        "label": "交易规则",
        "translations": {
          "en-US": "Trading rules"
        },
        "slug": "guide/trading_rules"
      },
      {
        "label": "模拟盘能力矩阵",
        "translations": {
          "en-US": "Paper trading matrix"
        },
        "slug": "guide/paper_matrix"
      },
      {
        "label": "复权",
        "translations": {
          "en-US": "Price adjustment"
        },
        "slug": "guide/adjustment"
      },
      {
        "label": "公司行动",
        "translations": {
          "en-US": "Corporate actions"
        },
        "slug": "guide/corp_actions"
      },
      {
        "label": "基本面（PIT）",
        "translations": {
          "en-US": "Fundamentals (PIT)"
        },
        "slug": "guide/fundamentals"
      },
      {
        "label": "品种池",
        "translations": {
          "en-US": "Universe selection"
        },
        "slug": "guide/universe"
      },
      {
        "label": "连续合约与换月",
        "translations": {
          "en-US": "Continuous futures and roll"
        },
        "slug": "guide/continuous_futures"
      },
      {
        "label": "期权与债券",
        "translations": {
          "en-US": "Options and bonds"
        },
        "slug": "guide/options_bonds"
      },
      {
        "label": "报告口径",
        "translations": {
          "en-US": "Report conventions"
        },
        "slug": "guide/reports"
      }
    ]
  },
  {
    "label": "进阶",
    "translations": {
      "en-US": "Advanced"
    },
    "items": [
      {
        "label": "初始化新项目",
        "translations": {
          "en-US": "Initialize new project"
        },
        "slug": "guide/init_project"
      },
      {
        "label": "自定义CMD",
        "translations": {
          "en-US": "Custom commands"
        },
        "slug": "advanced/custom_cmd"
      },
      {
        "label": "K线工具",
        "translations": {
          "en-US": "CandleStick Tools"
        },
        "slug": "advanced/kline_tools"
      },
      {
        "label": "超参数优化",
        "translations": {
          "en-US": "Hyperparameter optimization"
        },
        "slug": "guide/hyperopt"
      },
      {
        "label": "滚动优化回测",
        "translations": {
          "en-US": "Rolling optimization backtesting"
        },
        "slug": "guide/roll_btopt"
      },
      {
        "label": "AI",
        "translations": {
          "en-US": "AI"
        },
        "slug": "advanced/ai"
      },
      {
        "label": "用 AI 操作 Banbot",
        "translations": {
          "en-US": "Operate Banbot with AI"
        },
        "slug": "advanced/ai_operate"
      },
      {
        "label": "MCP 研究工具",
        "translations": {
          "en-US": "MCP research tools"
        },
        "slug": "advanced/mcp"
      }
    ]
  },
  {
    "label": "升级",
    "translations": {
      "en-US": "Upgrading"
    },
    "items": [
      {
        "label": "从 v0.9.x 升级到 v1.0",
        "translations": {
          "en-US": "Upgrading from v0.9.x to v1.0"
        },
        "slug": "guide/upgrade_0_4"
      },
      {
        "label": "升级指南：配置与策略",
        "translations": {
          "en-US": "Upgrade guide: configuration and strategies"
        },
        "slug": "guide/upgrade_guide"
      },
      {
        "label": "策略 API 迁移（SDK 与引擎拆分）",
        "translations": {
          "en-US": "Strategy API migration"
        },
        "slug": "guide/strat_api_migration"
      },
      {
        "label": "实战：升级策略项目",
        "translations": {
          "en-US": "Walkthrough: upgrading a strategy project"
        },
        "slug": "guide/strat_project_upgrade"
      }
    ]
  },
  {
    "label": "Go API",
    "translations": {
      "en-US": "Go API"
    },
    "items": [
      {
        "label": "概览",
        "translations": {
          "en-US": "Overview"
        },
        "slug": "api/index"
      },
      {
        "label": "runtime",
        "slug": "api/runtime"
      },
      {
        "label": "notify/channel",
        "slug": "api/rpc"
      },
      {
        "label": "web",
        "slug": "api/web"
      },
      {
        "label": "factor / cross-section",
        "slug": "api/factor"
      },
      {
        "label": "core",
        "slug": "api/core"
      },
      {
        "label": "marketstate",
        "slug": "api/marketstate"
      },
      {
        "label": "btime",
        "slug": "api/btime"
      },
      {
        "label": "utils / tool packages",
        "slug": "api/utils"
      },
      {
        "label": "config",
        "slug": "api/config"
      },
      {
        "label": "exg / venue, market",
        "slug": "api/exg"
      },
      {
        "label": "orm",
        "slug": "api/orm"
      },
      {
        "label": "data",
        "slug": "api/data"
      },
      {
        "label": "strat",
        "slug": "api/strat"
      },
      {
        "label": "goods",
        "slug": "api/goods"
      },
      {
        "label": "biz",
        "slug": "api/biz"
      },
      {
        "label": "opt",
        "slug": "api/opt"
      },
      {
        "label": "live",
        "slug": "api/live"
      },
      {
        "label": "entry",
        "slug": "api/entry"
      }
    ]
  }
]
