export function getApiMenus(lang=''){
    const prefix = `${lang}/api`
    return [
        {text: 'runtime', link: `${prefix}/runtime`},
        {text: 'notify/channel', link: `${prefix}/rpc`},
        {text: 'web', link: `${prefix}/web`},
        {text: 'factor / cross-section', link: `${prefix}/factor`},
        {text: 'core', link: `${prefix}/core`},
        {text: 'marketstate', link: `${prefix}/marketstate`},
        {text: 'btime', link: `${prefix}/btime`},
        {text: 'utils / tool packages', link: `${prefix}/utils`},
        {text: 'config', link: `${prefix}/config`},
        {text: 'exg / venue, market', link: `${prefix}/exg`},
        {text: 'orm', link: `${prefix}/orm`},
        {text: 'data', link: `${prefix}/data`},
        {text: 'strat', link: `${prefix}/strat`},
        {text: 'goods', link: `${prefix}/goods`},
        {text: 'biz', link: `${prefix}/biz`},
        {text: 'opt', link: `${prefix}/opt`},
        {text: 'live', link: `${prefix}/live`},
        {text: 'entry', link: `${prefix}/entry`},
    ]
}
