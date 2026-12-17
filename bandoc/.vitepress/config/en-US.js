import { defineConfig } from 'vitepress'
import {getApiMenus} from "./share";

export default defineConfig({
    label: 'English',
    lang: 'en-US',
    themeConfig: {
        nav: [
            { text: 'Home', link: '/en-US' },
            { text: 'Document', link: '/en-US/guide/start' },
            { text: 'API', link: '/en-US/api' }
        ],

        sidebar: {
            '/en-US/': [
                {
                    text: 'Start',
                    items: [
                        { text: 'Introduce', link: '/en-US/guide/start' },
                        { text: 'Quick Start', link: '/en-US/guide/quick_local' },
                        { text: 'Typical workflow', link: '/en-US/guide/workflow' },
                        { text: 'Banbot Basics', link: '/en-US/guide/basic' },
                        { text: 'Commands', link: '/en-US/guide/bot_usage' },
                        { text: 'CLI JSON contracts', link: '/en-US/guide/cli_json' },
                        { text: 'Configuration', link: '/en-US/guide/configuration' },
                        { text: 'Database', link: '/en-US/guide/database' },
                        { text: 'Custom Time-Series Data', link: '/en-US/guide/custom_data' },
                        { text: 'Custom Strategy', link: '/en-US/guide/strat_custom' },
                        { text: 'Multi-factor strategies', link: '/en-US/guide/factor' },
                        { text: 'Statistical Arbitrage & Carry', link: '/en-US/guide/statarb' },
                        { text: 'Backtesting', link: '/en-US/guide/backtest' },
                        { text: 'Symbol Manager', link: '/en-US/guide/pair_filters' },
                        { text: 'Live Trading', link: '/en-US/guide/live_trading' },
                        { text: 'Shared accounts and Hub', link: '/en-US/guide/execution' },
                        { text: 'Dashboard and statistics API', link: '/en-US/guide/dashboard_api' },
                        { text: 'Notifications', link: '/en-US/guide/notifications' },
                        { text: 'Q & A', link: '/en-US/guide/faq' }
                    ]
                },{
                    text: 'Multi-market',
                    items: [
                        { text: 'Multi-market configuration', link: '/en-US/guide/multi_market' },
                        { text: 'Calendars and sessions', link: '/en-US/guide/calendar_sessions' },
                        { text: 'Trading rules', link: '/en-US/guide/trading_rules' },
                        { text: 'Paper trading matrix', link: '/en-US/guide/paper_matrix' },
                        { text: 'Price adjustment', link: '/en-US/guide/adjustment' },
                        { text: 'Corporate actions', link: '/en-US/guide/corp_actions' },
                        { text: 'Fundamentals (PIT)', link: '/en-US/guide/fundamentals' },
                        { text: 'Universe selection', link: '/en-US/guide/universe' },
                        { text: 'Continuous futures and roll', link: '/en-US/guide/continuous_futures' },
                        { text: 'Options and bonds', link: '/en-US/guide/options_bonds' },
                        { text: 'Report conventions', link: '/en-US/guide/reports' }
                    ]
                },{
                    text: 'Advanced',
                    items: [
                        { text: 'Initialize new project', link: '/en-US/guide/init_project' },
                        {text: 'Custom commands', link: '/en-US/advanced/custom_cmd'},
                        {text: 'CandleStick Tools', link: '/en-US/advanced/kline_tools'},
                        { text: 'Hyperparameter optimization', link: '/en-US/guide/hyperopt' },
                        { text: 'Rolling optimization backtesting', link: '/en-US/guide/roll_btopt' },
                        {text: 'AI', link: '/en-US/advanced/ai'},
                        { text: 'Operate Banbot with AI', link: '/en-US/advanced/ai_operate' },
                        { text: 'MCP research tools', link: '/en-US/advanced/mcp' }
                    ]
                },{
                    text: 'Upgrading',
                    items: [
                        { text: 'Upgrading from v0.9.x to v1.0', link: '/en-US/guide/upgrade_0_4' },
                        { text: 'Upgrade guide: configuration and strategies', link: '/en-US/guide/upgrade_guide' },
                        { text: 'Strategy API migration', link: '/en-US/guide/strat_api_migration' },
                        { text: 'Walkthrough: upgrading a strategy project', link: '/en-US/guide/strat_project_upgrade' }
                    ]
                }
            ],
            '/en-US/api/': getApiMenus('/en-US')
        },
        editLink: {
            pattern: 'https://github.com/banbox/bandoc/edit/master/bot/:path',
            text: 'Edit this page on GitHub'
        }
    }
})

export const search = {
    'en-US': {
        placeholder: 'Search docs',
        translations: {
            button: {
                buttonText: 'Search',
                buttonAriaLabel: 'Search'
            },
            modal: {
                noResultsText: 'No results for',
                resetButtonTitle: 'Reset search',
                footer: {
                    selectText: 'to select',
                    navigateText: 'to navigate',
                    closeText: 'to close',
                }
            }
        }
    }
}
