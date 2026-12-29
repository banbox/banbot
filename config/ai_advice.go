package config

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
)

// Modes of ai_advice.
const (
	AdviceOff    = "off"
	AdviceShadow = "shadow" // recorded, never applied
	AdvicePaper  = "paper"  // applied to a paper account
	AdviceReplay = "replay" // backtest: a recording is applied
)

// Sources of the market posture.
const (
	PostureOff     = "off"
	PostureBuiltin = "builtin"
	PosturePush    = "push"
)

// What a replay does with an entry at a time the recording does not cover.
const (
	AdviceMissError = "error"
	AdviceMissBlock = "block"
)

const (
	defaultPostureEvery = time.Hour
	minPostureEvery     = 5 * time.Minute
	defaultPostureTTL   = 2 * time.Hour
	defaultOutcomeDays  = 180
	maxOutcomeDays      = 100_000        // fits a time.Duration
	maxPostureTTL       = 24 * time.Hour // advice.MaxPostureTTL
	defaultAdviceCalls  = 200
	defaultAdviceTokens = 300_000

	defaultReviewCalls  = 150
	defaultReviewTokens = 400_000
	// defaultReviewUSD is what the default tokens cost at most at 2.5 / 10 USD per million input / output tokens.
	defaultReviewUSD = 4.0
	// proposals have their own budget, so that they cannot use up what order reviews need
	defaultProposeCalls   = 100
	defaultProposeTokens  = 200_000
	defaultProposeUSD     = 2.0
	defaultReviewDeadline = 20 * time.Second // also of entry proposals
	minReviewDeadline     = 5 * time.Second
	maxReviewDeadline     = time.Minute
	minReviewExitsEvery   = 15 * time.Minute
	maxReviewExitsEvery   = 24 * time.Hour
	defaultVetoCooldown   = 15 * time.Minute // one review interval of entries
	maxVetoCooldown       = 24 * time.Hour
	defaultMaxPerPosition = 3
	defaultMaxPerDay      = 20
)

// ReviewLimits are the daily limits of reviews or of proposals with their defaults; USD 0 is no limit.
type ReviewLimits struct {
	CallsPerDay  int
	TokensPerDay int64
	USD          float64
}

// ReviewModel is the llm_models entry that answers reviews.
func (a *AIAdviceConfig) ReviewModel() string { return cmp.Or(a.Review.Model, a.Model) }

// AdviceRetries is how many early retries follow a question that failed.
const AdviceRetries = 3

// AIAdviceConfig is the experimental ai_advice section: a model judges whether new positions may be opened, code
// decides, and the judgement can only pass, shrink or block an entry. A missing section is mode off.
type AIAdviceConfig struct {
	Mode             string          `yaml:"mode,omitempty" mapstructure:"mode" schema:"default=off enum=off|shadow|paper|replay" doc:"off; shadow records decisions without applying them; paper applies them to a dry_run account; replay applies a recording in a backtest. Only off is accepted with env prod or test." doc_zh:"off 关闭；shadow 只记录不生效；paper 在 dry_run 账户生效；replay 在回测中按录制生效。env 为 prod 或 test 时只接受 off"`
	Model            string          `yaml:"model,omitempty" mapstructure:"model" doc:"Entry name of llm_models that answers; not used by replay or by pushed postures." doc_zh:"作答模型在 llm_models 中的条目名；replay 与推送姿态不需要"`
	Policies         []string        `yaml:"policies,omitempty,flow" mapstructure:"policies" doc:"run_policy names it applies to (name, name_2 ... when a name repeats); empty = all." doc_zh:"生效的 run_policy 名（同名策略为 name、name_2 ……）；为空表示全部"`
	Posture          AIAdvicePosture `yaml:"posture,omitempty" mapstructure:"posture" doc:"Market posture: which sides may be opened and at what fraction of the size." doc_zh:"市场姿态：允许开哪个方向、按多大比例开仓"`
	Review           AIAdviceReview  `yaml:"review,omitempty" mapstructure:"review" doc:"Review of single orders of a dry_run: recorded and scored as hypothetical. With review.apply, answers that lower risk also act on paper." doc_zh:"dry_run 的逐单复核：只作记录与打分；review.apply 打开后，模拟盘中只降低风险的结果才生效"`
	Propose          AIAdvicePropose `yaml:"propose,omitempty" mapstructure:"propose" doc:"AI-proposed entries, which a strategy asks for with StratJob.Propose. Off by default; only backtest replay and paper trading, refused with env prod or test." doc_zh:"AI 提议开仓（策略用 StratJob.Propose 请求）。默认关闭；仅用于回测回放与模拟盘，env 为 prod 或 test 时拒绝启动"`
	Budget           AIAdviceBudget  `yaml:"budget,omitempty" mapstructure:"budget" doc:"Limits of one UTC day; nothing is asked once one is reached." doc_zh:"每个 UTC 日的用量上限，任一项用完后不再提问"`
	ShareAccountData bool            `yaml:"share_account_data,omitempty" mapstructure:"share_account_data" doc:"true sends account amounts to the model; false (default) only ratios." doc_zh:"true 时把账户金额发给模型；默认 false，只发送比例"`
	OutcomeDays      int             `yaml:"outcome_days,omitempty" mapstructure:"outcome_days" schema:"default=180 min=0" doc:"Days for which it is kept what the postures did to each entry, which their score is taken from; 0 = 180. The decisions themselves are never deleted." doc_zh:"姿态对每笔开仓的处理结果（打分依据）保留的天数，0 为 180；决策记录本身从不删除"`
	Replay           AIAdviceReplay  `yaml:"replay,omitempty" mapstructure:"replay" doc:"Recording applied by mode replay." doc_zh:"replay 模式使用的录制"`
}

type AIAdvicePosture struct {
	Source string `yaml:"source,omitempty" mapstructure:"source" schema:"default=builtin enum=off|builtin|push" doc:"builtin asks the model on a timer; push accepts postures computed outside; off has none." doc_zh:"builtin 定时询问模型；push 接收外部推送的姿态；off 不使用"`
	Every  string `yaml:"every,omitempty" mapstructure:"every" schema:"default=1h" doc:"Interval of the builtin posture, at least 5m." doc_zh:"builtin 姿态的询问间隔，最小 5m"`
	TTL    string `yaml:"ttl,omitempty" mapstructure:"ttl" schema:"default=2h" doc:"Validity of a posture, from every up to 24h; without a valid one nothing new is opened." doc_zh:"姿态有效期，不短于 every，最长 24h；没有有效姿态时不开新仓"`
}

type AIAdviceReview struct {
	Entries    bool   `yaml:"entries,omitempty" mapstructure:"entries" doc:"true asks what it would do with every eligible new entry, after it became an order." doc_zh:"true 时对每笔符合条件的新开仓（已成为订单）询问模型会如何处理"`
	ExitsEvery string `yaml:"exits_every,omitempty" mapstructure:"exits_every" doc:"Interval of asking about each open position, 15m to 24h, e.g. 4h; empty asks about none. A position that moves half way to its stop is asked about once more." doc_zh:"逐个询问持仓的间隔，15m 到 24h，如 4h；为空则不询问。浮亏达到止损距离一半的持仓会额外询问一次"`
	Model      string `yaml:"model,omitempty" mapstructure:"model" doc:"llm_models entry that answers reviews; empty uses ai_advice.model. A separate entry with a key of its own keeps reviews out of the rate limit and quota of the postures." doc_zh:"回答复核的 llm_models 条目；留空沿用 ai_advice.model。使用带独立密钥的条目，复核就不占用姿态的速率限制与配额"`
	Deadline   string `yaml:"deadline,omitempty" mapstructure:"deadline" schema:"default=20s" doc:"Longest wait for an answer, 5s to 60s; for an entry never past the next close of its bar." doc_zh:"等待回答的最长时间，5s 到 60s；开仓复核不超过该 K 线的下一次收盘"`
	// the three below bound what a wrong or hostile model can do with apply
	VetoCooldown          string               `yaml:"veto_cooldown,omitempty" mapstructure:"veto_cooldown" schema:"default=15m" doc:"With apply: after a review closed or vetoed an order, new entries of the same policy, instrument and side are refused for this long (advice_cooldown); 0s turns it off, at most 24h." doc_zh:"apply 时：复核否决或平掉订单后，同一策略、标的、方向的新入场在此时长内被拒绝（advice_cooldown）；0s 关闭，最长 24h"`
	MaxActionsPerPosition int                  `yaml:"max_actions_per_position,omitempty" mapstructure:"max_actions_per_position" schema:"default=3 min=0" doc:"With apply: most actions reviews take on one order; 0 = 3." doc_zh:"apply 时：复核对单个订单最多执行的动作数；0 表示 3"`
	MaxActionsPerDay      int                  `yaml:"max_actions_per_day,omitempty" mapstructure:"max_actions_per_day" schema:"default=20 min=0" doc:"With apply: most actions reviews take per policy in a UTC day, counted since the bot started; 0 = 20." doc_zh:"apply 时：每个策略每个 UTC 日最多执行的复核动作数，从机器人启动起计；0 表示 20"`
	Budget                AIAdviceReviewBudget `yaml:"budget,omitempty" mapstructure:"budget" doc:"Limits of one UTC day for reviews; ai_advice.budget, propose.budget and these never count against each other." doc_zh:"复核的每个 UTC 日上限；与 ai_advice.budget、propose.budget 互不占用"`
	Apply                 bool                 `yaml:"apply,omitempty" mapstructure:"apply" doc:"Let review answers change paper orders, only towards less risk: veto or shrink an entry, tighten its stop, reduce or close a position. Needs mode paper (shadow records what would be done, and a backtest replay applies a recording); refused with env prod or test. run_policy no_review_apply opts a policy out." doc_zh:"让复核结果改动模拟盘订单，只朝降低风险的方向：否决或缩小入场、收紧止损、减仓或平仓。需要 mode paper（shadow 只记录本会执行的动作，backtest replay 按录制执行）；env 为 prod 或 test 时拒绝启动；run_policy 的 no_review_apply 让单个策略退出"`
}

// AIAdvicePropose configures AI-proposed entries. The maximum size and the stop range come from the strategy, not
// from here.
type AIAdvicePropose struct {
	Enabled  bool   `yaml:"enabled,omitempty" mapstructure:"enabled" doc:"true answers StratJob.Propose: in paper trading with mode paper (shadow records proposals and enters none) and in a backtest with mode replay. Refused with env prod or test whatever mode says." doc_zh:"true 时响应 StratJob.Propose：模拟盘用 mode: paper（shadow 只记录提议、不开仓），回测用 mode: replay。无论 mode 如何，env 为 prod 或 test 时拒绝启动"`
	Model    string `yaml:"model,omitempty" mapstructure:"model" doc:"llm_models entry that proposes; empty uses ai_advice.model." doc_zh:"提议使用的 llm_models 条目；留空沿用 ai_advice.model"`
	Deadline string `yaml:"deadline,omitempty" mapstructure:"deadline" schema:"default=20s" doc:"Longest wait for a proposal, 5s to 60s, never past the next close of its bar." doc_zh:"等待提议的最长时间，5s 到 60s，且不超过该 K 线的下一次收盘"`
	// CallsPerRun and USDPerRun cap one paper run; Budget caps one day.
	CallsPerRun int                   `yaml:"calls_per_run,omitempty" mapstructure:"calls_per_run" schema:"min=0" doc:"Most questions one paper run asks the model, 0 = no limit besides budget." doc_zh:"一次模拟盘运行最多向模型提问的次数，0 表示只受 budget 约束"`
	USDPerRun   float64               `yaml:"usd_per_run,omitempty" mapstructure:"usd_per_run" schema:"min=0" doc:"Most one paper run spends in USD, 0 = no limit besides budget; a question is only asked while its largest possible cost still fits. Needs price_in and price_out." doc_zh:"一次模拟盘运行的美元费用上限，0 表示只受 budget 约束；只有该问题的最大可能费用仍放得下时才提问；需配置 price_in 与 price_out"`
	Budget      AIAdviceProposeBudget `yaml:"budget,omitempty" mapstructure:"budget" doc:"Limits of one UTC day for entry proposals; they never count against ai_advice.budget or review.budget." doc_zh:"提议开仓的每个 UTC 日上限；与 ai_advice.budget、review.budget 互不占用"`
}

type AIAdviceProposeBudget struct {
	CallsPerDay  int      `yaml:"calls_per_day,omitempty" mapstructure:"calls_per_day" schema:"default=100 min=0" doc:"Proposal calls per day, for all accounts and bots of the data directory." doc_zh:"每日提议调用次数上限，由数据目录内全部账户与机器人合用"`
	TokensPerDay int64    `yaml:"tokens_per_day,omitempty" mapstructure:"tokens_per_day" schema:"default=200000 min=0" doc:"Input and output tokens of proposals per day." doc_zh:"每日提议的输入与输出 token 上限"`
	USDPerDay    *float64 `yaml:"usd_per_day,omitempty" mapstructure:"usd_per_day" schema:"min=0" doc:"Cost of proposals per day in USD; omitted = 2 when the model entry has price_in and price_out (without them there is no USD limit), 0 = no limit." doc_zh:"每日提议美元费用上限；省略时，模型条目配置了 price_in 与 price_out 则为 2（未配置则不设美元上限），0 为不限"`
}

// Limits is budget with its defaults.
func (p AIAdvicePropose) Limits() ReviewLimits {
	out := ReviewLimits{CallsPerDay: cmp.Or(p.Budget.CallsPerDay, defaultProposeCalls), TokensPerDay: cmp.Or(p.Budget.TokensPerDay, defaultProposeTokens),
		USD: defaultProposeUSD}
	if p.Budget.USDPerDay != nil {
		out.USD = *p.Budget.USDPerDay
	}
	return out
}

// ProposeModel is the llm_models entry that proposes entries.
func (a *AIAdviceConfig) ProposeModel() string { return cmp.Or(a.Propose.Model, a.Model) }

// ProposeDeadline is propose.deadline with its default.
func (a *AIAdviceConfig) ProposeDeadline() (time.Duration, error) {
	deadline, err := adviceDuration("propose.deadline", a.Propose.Deadline, defaultReviewDeadline)
	if err == nil && (deadline < minReviewDeadline || deadline > maxReviewDeadline) {
		err = adviceIssue(CodeInvalidValue, "propose.deadline", "must be between %s and %s", minReviewDeadline, maxReviewDeadline)
	}
	return deadline, err
}

// ActsOnEntries reports whether the section has something to do besides postures and hypothetical reviews, which
// lets posture.source be off.
func (a *AIAdviceConfig) ActsOnEntries() bool { return a.Propose.Enabled || a.Review.Apply }

type AIAdviceReviewBudget struct {
	CallsPerDay  int      `yaml:"calls_per_day,omitempty" mapstructure:"calls_per_day" schema:"default=150 min=0" doc:"Review calls per day, for all accounts and bots of the data directory." doc_zh:"每日复核调用次数上限，由数据目录内全部账户与机器人合用"`
	TokensPerDay int64    `yaml:"tokens_per_day,omitempty" mapstructure:"tokens_per_day" schema:"default=400000 min=0" doc:"Input and output tokens of reviews per day." doc_zh:"每日复核的输入与输出 token 上限"`
	USDPerDay    *float64 `yaml:"usd_per_day,omitempty" mapstructure:"usd_per_day" schema:"min=0" doc:"Cost of reviews per day in USD; omitted = 4 when the model entry has price_in and price_out (without them cost is unknown and there is no USD limit), 0 = no limit." doc_zh:"每日复核美元费用上限；省略时，模型条目配置了 price_in 与 price_out 则为 4（未配置则费用未知、不设美元上限），0 为不限"`
}

// Enabled reports whether single orders are reviewed.
func (r AIAdviceReview) Enabled() bool { return r.Entries || r.ExitsEvery != "" }

// Times returns the longest wait for an answer and the interval of asking about positions, 0 for never.
func (r AIAdviceReview) Times() (deadline, exitsEvery time.Duration, err error) {
	if deadline, err = adviceDuration("review.deadline", r.Deadline, defaultReviewDeadline); err != nil {
		return 0, 0, err
	}
	if deadline < minReviewDeadline || deadline > maxReviewDeadline {
		return 0, 0, adviceIssue(CodeInvalidValue, "review.deadline", "must be between %s and %s", minReviewDeadline, maxReviewDeadline)
	}
	if r.ExitsEvery == "" {
		return deadline, 0, nil
	}
	if exitsEvery, err = adviceDuration("review.exits_every", r.ExitsEvery, 0); err != nil {
		return 0, 0, err
	}
	if exitsEvery < minReviewExitsEvery || exitsEvery > maxReviewExitsEvery {
		return 0, 0, adviceIssue(CodeInvalidValue, "review.exits_every", "must be between %s and %s", minReviewExitsEvery, maxReviewExitsEvery)
	}
	return deadline, exitsEvery, nil
}

// Limits is budget with its defaults.
func (r AIAdviceReview) Limits() ReviewLimits {
	out := ReviewLimits{CallsPerDay: cmp.Or(r.Budget.CallsPerDay, defaultReviewCalls), TokensPerDay: cmp.Or(r.Budget.TokensPerDay, defaultReviewTokens),
		USD: defaultReviewUSD}
	if r.Budget.USDPerDay != nil {
		out.USD = *r.Budget.USDPerDay
	}
	return out
}

// ApplyLimits are the bounds of applying, with their defaults.
func (r AIAdviceReview) ApplyLimits() (cooldown time.Duration, perPosition, perDay int, err error) {
	if r.VetoCooldown != "0s" {
		if cooldown, err = adviceDuration("review.veto_cooldown", r.VetoCooldown, defaultVetoCooldown); err != nil {
			return 0, 0, 0, err
		}
	}
	if cooldown > maxVetoCooldown {
		return 0, 0, 0, adviceIssue(CodeInvalidValue, "review.veto_cooldown", "must be between 0s and %s", maxVetoCooldown)
	}
	if r.MaxActionsPerPosition < 0 || r.MaxActionsPerDay < 0 {
		return 0, 0, 0, adviceIssue(CodeBelowMin, "review.max_actions_per_position", "limits must not be negative")
	}
	return cooldown, cmp.Or(r.MaxActionsPerPosition, defaultMaxPerPosition), cmp.Or(r.MaxActionsPerDay, defaultMaxPerDay), nil
}

func (r AIAdviceReview) validate() error {
	if b := r.Budget; b.CallsPerDay < 0 || b.TokensPerDay < 0 || b.USDPerDay != nil && !(*b.USDPerDay >= 0) {
		return adviceIssue(CodeBelowMin, "review.budget", "limits must not be negative")
	}
	if _, _, err := r.Times(); err != nil {
		return err
	}
	_, _, _, err := r.ApplyLimits()
	return err
}

type AIAdviceBudget struct {
	CallsPerDay  int     `yaml:"calls_per_day,omitempty" mapstructure:"calls_per_day" schema:"default=200 min=0" doc:"Model calls per day, for all policies, accounts and bots of the data directory; mode paper refuses to start when they leave no room for failed questions." doc_zh:"每日模型调用次数上限，由数据目录内全部策略、账户与机器人合用；没有为失败的提问留出余量时 paper 模式拒绝启动"`
	TokensPerDay int64   `yaml:"tokens_per_day,omitempty" mapstructure:"tokens_per_day" schema:"default=300000 min=0" doc:"Input and output tokens per day." doc_zh:"每日输入与输出 token 上限"`
	USDPerDay    float64 `yaml:"usd_per_day,omitempty" mapstructure:"usd_per_day" schema:"min=0" doc:"Cost per day in USD, 0 = no limit; needs price_in and price_out of the model entry." doc_zh:"每日美元费用上限，0 为不限；需要模型条目配置 price_in 与 price_out"`
}

type AIAdviceReplay struct {
	File   string `yaml:"file,omitempty" mapstructure:"file" doc:"Exported recording (JSONL); $ or @ stands for the data directory." doc_zh:"导出的录制文件（JSONL）；以 $ 或 @ 开头表示数据目录"`
	OnMiss string `yaml:"on_miss,omitempty" mapstructure:"on_miss" schema:"default=error enum=error|block" doc:"An entry at a time the recording does not cover: error fails the backtest, block skips the entry and flags the report." doc_zh:"开仓时刻不在录制范围内时：error 使回测失败，block 跳过该笔并在报告中标记"`
}

// AdviceMode is the mode of ai_advice, AdviceOff when the section is missing.
func (c *Config) AdviceMode() string {
	if c == nil || c.AIAdvice == nil || c.AIAdvice.Mode == "" {
		return AdviceOff
	}
	return c.AIAdvice.Mode
}

// PostureSource is posture.source with its default.
func (a *AIAdviceConfig) PostureSource() string {
	if a.Posture.Source == "" {
		return PostureBuiltin
	}
	return a.Posture.Source
}

// PostureTimes returns the interval and the validity of a posture with their defaults.
func (a *AIAdviceConfig) PostureTimes() (every, ttl time.Duration, err error) {
	if every, err = adviceDuration("posture.every", a.Posture.Every, defaultPostureEvery); err != nil {
		return 0, 0, err
	}
	if every < minPostureEvery {
		return 0, 0, adviceIssue(CodeBelowMin, "posture.every", "must be at least %s", minPostureEvery)
	}
	if ttl, err = adviceDuration("posture.ttl", a.Posture.TTL, defaultPostureTTL); err != nil {
		return 0, 0, err
	}
	if ttl > maxPostureTTL {
		return 0, 0, adviceIssue(CodeInvalidValue, "posture.ttl", "must be at most %s", maxPostureTTL)
	}
	if every > ttl {
		return 0, 0, adviceIssue(CodeInvalidValue, "posture.every", "%s is longer than posture.ttl %s: every posture would expire before the next one", every, ttl)
	}
	return every, ttl, nil
}

// ShortPosture tells what a posture.ttl below twice posture.every leads to, "" when it is long enough.
func (a *AIAdviceConfig) ShortPosture() string {
	every, ttl, err := a.PostureTimes()
	if err != nil || ttl >= 2*every || a.PostureSource() != PostureBuiltin {
		return ""
	}
	return fmt.Sprintf("posture.ttl %s is less than twice posture.every %s: when a question fails or is answered late, only %s are left to get another posture before mode paper refuses new entries", ttl, every, ttl-every)
}

// OutcomeKeep is outcome_days with its default.
func (a *AIAdviceConfig) OutcomeKeep() time.Duration {
	days := a.OutcomeDays
	if days <= 0 {
		days = defaultOutcomeDays
	}
	return time.Duration(min(days, maxOutcomeDays)) * 24 * time.Hour
}

// Limits is budget with its defaults.
func (a *AIAdviceConfig) Limits() AIAdviceBudget {
	b := a.Budget
	b.CallsPerDay, b.TokensPerDay = cmp.Or(b.CallsPerDay, defaultAdviceCalls), cmp.Or(b.TokensPerDay, defaultAdviceTokens)
	return b
}

// AdviceQuestions is how many questions the builtin posture asks in a whole day when each is answered: one per
// interval for every covered policy in every account it trades on. All of them share the budget.
func (c *Config) AdviceQuestions() (int, error) {
	subjects, rounds, err := c.adviceLoad()
	return subjects * rounds, err
}

// adviceLoad is what the builtin posture asks about in a round, and the rounds of a day.
func (c *Config) adviceLoad() (subjects, rounds int, err error) {
	if mode := c.AdviceMode(); mode != AdviceShadow && mode != AdvicePaper || c.AIAdvice.PostureSource() != PostureBuiltin {
		return 0, 0, nil
	}
	every, _, err := c.AIAdvice.PostureTimes()
	if err != nil {
		return 0, 0, err
	}
	for id, p := range c.adviceSubjects() {
		if !c.AIAdvice.AppliesTo(id) {
			continue
		}
		accounts, err := c.PolicyAccounts(p)
		if err != nil {
			return 0, 0, err
		}
		subjects += len(accounts)
	}
	return subjects, int((24*time.Hour + every - 1) / every), nil
}

// AdviceBudgetShortage tells why the calls of a day may not last for the questions of a day, "" when they do. A quarter
// more than the questions must be left for failures and restarts, and the early retries of one round that failed.
func (c *Config) AdviceBudgetShortage() (string, error) {
	subjects, rounds, err := c.adviceLoad()
	questions := subjects * rounds
	if err != nil || questions == 0 {
		return "", err
	}
	calls := c.AIAdvice.Limits().CallsPerDay
	need := questions + (questions+3)/4 + AdviceRetries*subjects
	if calls >= need {
		return "", nil
	}
	return fmt.Sprintf("%d calls a day are too few: the %d questions of a day (every covered policy and account at every posture.every) need %d with room for failed ones and restarts, and all bots that use the same data directory share the limit", calls, questions, need), nil
}

// MissAction is replay.on_miss with its default.
func (a *AIAdviceConfig) MissAction() string {
	if a.Replay.OnMiss == "" {
		return AdviceMissError
	}
	return a.Replay.OnMiss
}

// AppliesTo reports whether the section covers a run_policy (RunPolicyConfig.ID).
func (a *AIAdviceConfig) AppliesTo(policy string) bool {
	return len(a.Policies) == 0 || slices.Contains(a.Policies, policy)
}

func adviceIssue(code, key, format string, args ...any) *Issue {
	return NewIssue(code, "ai_advice."+key, "ai_advice."+key+": "+format, args...)
}

func adviceDuration(key, text string, fallback time.Duration) (time.Duration, error) {
	if text == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(text)
	if err != nil || d <= 0 {
		return 0, adviceIssue(CodeInvalidValue, key, "%q is not a duration such as 90m or 2h", text)
	}
	return d, nil
}

// validateAdvice checks what the ai_advice section says by itself. A missing section and mode off always pass.
func (c *Config) validateAdvice() error {
	mode := c.AdviceMode()
	if mode == AdviceOff {
		return nil
	}
	a := c.AIAdvice
	if !slices.Contains([]string{AdviceShadow, AdvicePaper, AdviceReplay}, mode) {
		return adviceIssue(CodeEnumInvalid, "mode", "must be off, shadow, paper or replay, got %q", mode)
	}
	if err := a.Review.validate(); err != nil {
		return err
	}
	if _, err := a.ProposeDeadline(); err != nil {
		return err
	}
	if a.Propose.CallsPerRun < 0 {
		return adviceIssue(CodeInvalidValue, "propose.calls_per_run", "must not be negative")
	}
	if b := a.Propose.Budget; b.CallsPerDay < 0 || b.TokensPerDay < 0 || b.USDPerDay != nil && !(*b.USDPerDay >= 0) {
		return adviceIssue(CodeBelowMin, "propose.budget", "limits must not be negative")
	}
	if !(a.Propose.USDPerRun >= 0) {
		return adviceIssue(CodeInvalidValue, "propose.usd_per_run", "must not be negative")
	}
	if len(c.Policies) > 0 && len(c.TimeSeriesPolicies()) == 0 {
		return adviceIssue(CodeInvalidValue, "mode", "only time_series policies take advice, this configuration has none")
	}
	if mode == AdviceReplay {
		if strings.TrimSpace(a.Replay.File) == "" {
			return adviceIssue(CodeRequired, "replay.file", "mode replay needs the exported recording")
		}
		return nil
	}
	if a.OutcomeDays < 0 {
		return adviceIssue(CodeBelowMin, "outcome_days", "must not be negative")
	}
	_, _, err := a.PostureTimes()
	return err
}

// adviceSubjects are the time_series policies by the name ai_advice.policies has for them.
func (c *Config) adviceSubjects() map[string]*RunPolicyConfig {
	out := map[string]*RunPolicyConfig{}
	counts := map[string]int{}
	for _, p := range c.TimeSeriesPolicies() {
		counts[p.Name]++
		id := p.ID()                                    // keeps its number when it was split off from the other policies of the name
		if n := counts[p.Name]; n > 1 && p.Index == 0 { // not numbered yet, see NormalizeRunPolicies
			id = fmt.Sprintf("%s_%d", p.Name, n)
		}
		out[id] = p
	}
	return out
}

// ValidateAdvicePolicies refuses a name in ai_advice.policies that is no policy of the run: a misspelt one would
// leave the policy it means without advice and nobody would notice.
func (c *Config) ValidateAdvicePolicies() error {
	if c.AdviceMode() == AdviceOff {
		return nil
	}
	known := c.adviceSubjects()
	for i, name := range c.AIAdvice.Policies {
		if known[name] == nil {
			return adviceIssue(CodeInvalidValue, fmt.Sprintf("policies[%d]", i), "%q is no time_series run_policy of this configuration", name)
		}
	}
	return nil
}

// ValidateAdviceReplay is the start-up check of a backtest that replays a recording.
func (c *Config) ValidateAdviceReplay() error {
	if err := c.validateAdvice(); err != nil {
		return err
	}
	if err := c.refuseAdviceRelay(); err != nil {
		return err
	}
	return c.ValidateAdvicePolicies()
}

// refuseAdviceRelay refuses relay_sim_unfinish: it takes over positions of a nested run without asking for advice.
func (c *Config) refuseAdviceRelay() error {
	if c.RelaySimUnFinish {
		return adviceIssue(CodeInvalidValue, "mode", "%s cannot be combined with relay_sim_unfinish, which opens positions around the advice", c.AdviceMode())
	}
	return nil
}

// ValidateAdviceEngines refuses replay in a run that a factor engine takes part in: such a run has no recording bound.
func (c *Config) ValidateAdviceEngines() error {
	if c.AdviceMode() == AdviceReplay && slices.ContainsFunc(c.Policies, func(p *RunPolicyConfig) bool { return p != nil && p.EngineKind() != EngineTimeSeries }) {
		return adviceIssue(CodeInvalidValue, "mode", "replay is not supported in a run with a factor policy, backtest the time_series policies on their own")
	}
	return nil
}

// NarrowAdvice adapts ai_advice to a configuration that was cut down to some of its policies (backtest --separate)
// after ValidateAdvicePolicies accepted the whole: without a covered policy the section has nothing to do.
func (c *Config) NarrowAdvice() {
	if c.AdviceMode() == AdviceOff || len(c.AIAdvice.Policies) == 0 {
		return
	}
	section := *c.AIAdvice
	section.Policies = nil
	for _, p := range c.TimeSeriesPolicies() {
		if c.AIAdvice.AppliesTo(p.ID()) {
			section.Policies = append(section.Policies, p.ID())
		}
	}
	if len(section.Policies) == 0 {
		c.AIAdvice = nil
		return
	}
	c.AIAdvice = &section
}

// ValidateAdviceLive is the start-up check of a trading run. Only a dry_run may use ai_advice, and what it needs
// must be there: a run never starts with the advice silently missing. A missing section and mode off pass, except
// that a real or testnet run refuses propose.enabled and review.apply whatever mode says: a configuration that asks
// for a model to act must never start there.
func (c *Config) ValidateAdviceLive() error {
	if a := c.AIAdvice; a != nil && a.ActsOnEntries() && core.RealEnv(c.Env) {
		key := "review.apply"
		if a.Propose.Enabled {
			key = "propose.enabled"
		}
		return adviceIssue(CodeInvalidValue, key, "true is refused with env %s: ai_advice is experimental and never trades a real or testnet account, set it to false or use env dry_run", c.Env)
	}
	mode := c.AdviceMode()
	if mode == AdviceOff {
		return nil
	}
	if core.RealEnv(c.Env) {
		return adviceIssue(CodeInvalidValue, "mode", "%s is refused with env %s: ai_advice is experimental and never trades a real or testnet account, use off or env dry_run", mode, c.Env)
	}
	if mode == AdviceReplay {
		return adviceIssue(CodeInvalidValue, "mode", "replay is for backtests only")
	}
	if err := c.validateAdvice(); err != nil {
		return err
	}
	if err := c.refuseAdviceRelay(); err != nil {
		return err
	}
	if err := c.ValidateAdvicePolicies(); err != nil {
		return err
	}
	if err := c.validateAdviceSource(); err != nil {
		return err
	}
	if err := c.validateAdviceReview(); err != nil {
		return err
	}
	if err := c.validateAdviceActs(); err != nil {
		return err
	}
	if mode == AdvicePaper && c.Unnamed() { // shadow warns when it starts
		return NewIssue(CodeRequired, "name", "name: ai_advice mode paper needs a name for the bot: bots without one that use the same data directory and account name would apply each other's decisions")
	}
	return nil
}

// validateAdviceReview checks what reviews need when they are on: a model, and a name of the bot, as their records are
// read back by it.
func (c *Config) validateAdviceReview() error {
	r := c.AIAdvice.Review
	if !r.Enabled() {
		return nil
	}
	name, path := c.AIAdvice.ReviewModel(), "review.model"
	if name == "" {
		return adviceIssue(CodeRequired, "model", "name the llm_models entry that answers")
	}
	if err := c.validateAdviceEntry(name, path, "review.budget", c.AIAdvice.Review.Budget.USDPerDay); err != nil {
		return err
	}
	if c.Unnamed() {
		return NewIssue(CodeRequired, "name", "name: ai_advice.review needs a name for the bot: bots without one that use the same data directory and account name would mix their reviews")
	}
	return nil
}

// validateAdviceActs checks propose.enabled and review.apply of a paper or shadow run.
func (c *Config) validateAdviceActs() error {
	a := c.AIAdvice
	if a.Review.Apply && (c.AdviceMode() != AdvicePaper && c.AdviceMode() != AdviceShadow || !a.Review.Enabled()) {
		return adviceIssue(CodeInvalidValue, "review.apply", "needs mode paper or shadow and review.entries or review.exits_every")
	}
	if a.Propose.Enabled {
		name, path := a.ProposeModel(), "propose.model"
		if name == "" {
			return adviceIssue(CodeRequired, "model", "name the llm_models entry that answers")
		}
		if err := c.validateAdviceEntry(name, path, "propose.budget", a.Propose.Budget.USDPerDay); err != nil {
			return err
		}
		if a.Propose.USDPerRun > 0 {
			if model, err := c.GetLLMModel(name); err != nil || !positive(model.PriceIn) || !positive(model.PriceOut) {
				return adviceIssue(CodeRequired, "propose.usd_per_run", "needs price_in and price_out of llm_models.%s", name)
			}
		}
		if c.Unnamed() {
			return NewIssue(CodeRequired, "name", "name: ai_advice.propose needs a name for the bot: bots without one that use the same data directory and account name would mix their records")
		}
	}
	return nil
}

// validateAdviceEntry checks that the llm_models entry name, given by the key path, can be asked under the limits
// of the budget at budgetPath, whose money limit is usd.
func (c *Config) validateAdviceEntry(name, path, budgetPath string, usd *float64) error {
	model, err := c.GetLLMModel(name)
	if err != nil || model == nil {
		return adviceIssue(CodeInvalidValue, path, "llm_models has no entry %q", name)
	}
	if keyless := (model.APIType == "" || model.APIType == "openai") && model.BaseURL != ""; model.APIKey == "" && !keyless {
		return adviceIssue(CodeRequired, path, "llm_models.%s has no api_key", name)
	}
	if usd != nil && *usd > 0 && (!positive(model.PriceIn) || !positive(model.PriceOut)) {
		return adviceIssue(CodeRequired, budgetPath+".usd_per_day", "needs price_in and price_out of llm_models.%s", name)
	}
	return nil
}

// Unnamed reports whether the bot has no name to tell it apart from others.
func (c *Config) Unnamed() bool { return strings.TrimSpace(c.Name) == "" }

// validateAdviceSource checks that the configured source can bring a posture all day.
func (c *Config) validateAdviceSource() error {
	switch c.AIAdvice.PostureSource() {
	case PosturePush:
		return nil
	case PostureOff:
		if c.AIAdvice.ActsOnEntries() {
			return nil
		}
		return adviceIssue(CodeInvalidValue, "posture.source", "off leaves nothing to decide, set mode: off instead")
	}
	if err := c.validateAdviceModel(); err != nil {
		return err
	}
	shortage, err := c.AdviceBudgetShortage()
	if err == nil && shortage != "" && c.AdviceMode() == AdvicePaper { // shadow warns when it starts
		err = adviceIssue(CodeInvalidValue, "budget.calls_per_day", "%s. Once they are used up, new entries are refused for the rest of the day. Raise it, ask less often or cover fewer policies", shortage)
	}
	return err
}

// validateAdviceModel checks that the model entry can be asked.
func (c *Config) validateAdviceModel() error {
	a := c.AIAdvice
	if a.Model == "" {
		return adviceIssue(CodeRequired, "model", "name the llm_models entry that answers")
	}
	model, err := c.GetLLMModel(a.Model)
	if err != nil || model == nil {
		return adviceIssue(CodeInvalidValue, "model", "llm_models has no entry %q", a.Model)
	}
	// an OpenAI-compatible endpoint of one's own may need no key; every other provider does
	keyless := (model.APIType == "" || model.APIType == "openai") && model.BaseURL != ""
	if model.APIKey == "" && !keyless {
		return adviceIssue(CodeRequired, "model", "llm_models.%s has no api_key", a.Model)
	}
	if a.Budget.USDPerDay > 0 && !(positive(model.PriceIn) && positive(model.PriceOut)) {
		return adviceIssue(CodeRequired, "budget.usd_per_day", "needs price_in and price_out of llm_models.%s", a.Model)
	}
	return nil
}

func positive(v *float64) bool { return v != nil && *v > 0 }
