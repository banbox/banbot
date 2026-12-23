package access

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/banbox/bntp"
	"go.uber.org/zap"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

// regApiPub mounts the routes that need no login: the public operations and the strategy callback.
func (h *Access) RegApiPub(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: h.RequestPrincipal}, h.PublicOps()...)
	api.Post("/strat_call", h.postStratCall)
}

type pingOut struct {
	Status string `json:"status"`
}

type loginIn struct {
	Username       string `json:"username" validate:"required,max=256"`
	Password       string `json:"password" validate:"required,max=1024"`
	TurnstileToken string `json:"turnstile_token,omitempty" validate:"max=4096"`
	PowToken       string `json:"pow_token,omitempty" validate:"max=4096"`
}

type loginOut struct {
	SchemaVersion int               `json:"schema_version"`
	Name          string            `json:"name"`
	Token         string            `json:"token"`
	Env           string            `json:"env"`
	Markets       []core.MarketRef  `json:"markets"`
	Accounts      map[string]string `json:"accounts"`
}

type authOptionsOut struct {
	Captcha   string `json:"captcha"`
	Turnstile struct {
		Enabled bool   `json:"enabled"`
		SiteKey string `json:"site_key"`
	} `json:"turnstile"`
	Pow struct {
		Enabled   bool `json:"enabled"`
		MaxNumber int  `json:"max_number"`
	} `json:"pow"`
}

// publicOps are the routes before the login: liveness, the login options, the proof-of-work challenge and the
// login itself. They answer without a principal; the login and the challenge are rate limited per client address.
// POST /strat_call stays a hand-written route: its body is the strategy's own free-form JSON.
func (h *Access) PublicOps() []op.Op {
	meta := func(name, summary, method, path string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Method: method, Path: path, Level: op.Read, NoStore: true, NoMCP: true}
	}
	return []op.Op{
		op.Operation[*Access, struct{}, pingOut]{Meta: meta("ping", "Check that the robot answers", "GET", "/ping"),
			Handle: func(context.Context, *Access, struct{}) (pingOut, error) { return pingOut{Status: "pong"}, nil }}.Bind(h),
		op.Operation[*Access, struct{}, authOptionsOut]{Meta: meta("get_auth_options", "Read the login captcha options", "GET", "/auth_options"),
			Handle: func(context.Context, *Access, struct{}) (authOptionsOut, error) { return h.authOptions(), nil }}.Bind(h),
		op.Operation[*Access, struct{}, PowChallengeResp]{Meta: meta("get_captcha_challenge", "Issue a signed proof-of-work challenge for the login", "GET", "/captcha_challenge"),
			Handle: func(ctx context.Context, h *Access, _ struct{}) (PowChallengeResp, error) {
				return h.captchaChallenge(ctx)
			}}.Bind(h),
		op.Operation[*Access, loginIn, loginOut]{Meta: meta("login", "Log in with a username and password and receive the JWT", "POST", "/login"),
			Handle: func(ctx context.Context, h *Access, in loginIn) (loginOut, error) { return h.login(ctx, in) }}.Bind(h),
	}
}

// ApiUsers are the users who may log in: the per-account api_server credentials and api_server.users. A server
// that runs several account runtimes reads them from the configuration of the whole process, so a login is valid
// for every account it is granted on, whichever runtime answers.
func (h *Access) ApiUsers() []*config.UserConfig {
	cfg := h.ConfigView()
	if root := h.Fleet.Root(); root != nil {
		cfg = root
	}
	if cfg == nil || cfg.APIServer == nil {
		return nil
	}
	users := make([]*config.UserConfig, 0, len(cfg.Accounts)+len(cfg.APIServer.Users))
	for name, account := range cfg.Accounts {
		if account == nil || account.NoTrade || account.APIServer == nil {
			continue
		}
		users = append(users, &config.UserConfig{
			Username: name, Password: account.APIServer.Pwd, PasswordHash: account.APIServer.PasswordHash,
			AccRoles: map[string]string{name: account.APIServer.Role},
		})
	}
	return append(users, cfg.APIServer.Users...)
}

func (h *Access) postStratCall(c *fiber.Ctx) error {
	var req = make(map[string]interface{})
	if err := utils.Unmarshal(c.Body(), &req, utils.JsonNumAuto); err != nil {
		return err
	}
	token := utils.PopMapVal(req, "token", "")
	if token == "" {
		return fiber.NewError(fiber.StatusBadRequest, "token required")
	}
	user, _, err := h.authenticateStratToken(c, token)
	if err != nil {
		return err
	}
	roles, err := h.stratCallRoles(user)
	if err != nil {
		return err
	}
	if h.Deps.Strategies == nil {
		return errs.NewMsg(core.ErrBadConfig, "runtime strategy state is required")
	}
	strategy := utils.PopMapVal(req, "strategy", "")
	if strategy == "" {
		return fiber.NewError(fiber.StatusBadRequest, "strategy required")
	}
	jobs, stg := h.stratJobsByAccount(roles, strategy)
	if stg == nil {
		return fiber.NewError(fiber.StatusBadRequest, "no job running with strategy: "+strategy)
	}
	if stg.OnPostApi == nil {
		return fiber.NewError(fiber.StatusBadRequest, "OnPostApi not implement for strategy: "+strategy)
	}
	return h.runOnPostApi(stg, stratCaller(user.Username, roles, jobs), req, jobs, strategy)
}

// stratCaller is what a strategy learns about the caller of its OnPostApi callback: the user name and the role on
// each account whose jobs the callback receives. The token, the client address and the roles on other accounts
// stay here.
func stratCaller(user string, roles map[string]string, jobs map[string]map[string]*strat.StratJob) *strat.ApiCaller {
	caller := &strat.ApiCaller{User: user, Roles: make(map[string]string, len(jobs))}
	for account := range jobs {
		if role, ok := roles[account]; ok {
			caller.Roles[account] = role
		}
	}
	return caller
}

// authenticateStratToken applies the strat_call rate limit and matches the token against the API users.
func (h *Access) authenticateStratToken(c *fiber.Ctx, token string) (*config.UserConfig, string, error) {
	users := h.ApiUsers()
	clientIP := h.ClientIP(c)
	c.Set(fiber.HeaderCacheControl, "no-store")
	guard, guardCfg := h.stratLimiter(), h.guardConfig()
	if wait, global := guard.Allow(guardCfg, clientIP, ""); wait > 0 {
		return nil, clientIP, tooManyAttempts(c, "strat_call", clientIP, "", wait, global)
	}
	var user *config.UserConfig
	for _, u := range users {
		if u != nil && VerifyAPIPassword(u, token) {
			if len(u.AllowIPs) == 0 || utils.ArrContains(u.AllowIPs, clientIP) {
				user = u
			} else {
				guard.Fail(guardCfg, clientIP, "")
				return nil, clientIP, fiber.NewError(fiber.StatusUnauthorized, "unauthorized from ip: "+clientIP)
			}
			break
		}
	}
	if user == nil {
		if lock := guard.Fail(guardCfg, clientIP, ""); lock > 0 {
			log.Warn("strat_call locked after repeated token failures", zap.String("ip", clientIP), zap.Int("lock_sec", lock))
		}
		return nil, clientIP, fiber.NewError(fiber.StatusUnauthorized, "unauthorized token")
	}
	guard.Success(clientIP, "")
	return user, clientIP, nil
}

// stratCallRoles is the user's account roles, narrowed to trade/admin.
func (h *Access) stratCallRoles(user *config.UserConfig) (map[string]string, error) {
	roles := make(map[string]string)
	for account, role := range user.AccRoles {
		if strings.EqualFold(role, "trade") || strings.EqualFold(role, "admin") {
			roles[account] = role
		}
	}
	if len(roles) == 0 {
		return nil, fiber.NewError(fiber.StatusForbidden, "trade or admin account role required")
	}
	return roles, nil
}

// stratJobsByAccount collects the running jobs of the strategy per account, plus the first strategy instance found.
func (h *Access) stratJobsByAccount(accRoles map[string]string, strategy string) (map[string]map[string]*strat.StratJob, *strat.TradeStrat) {
	jobs := make(map[string]map[string]*strat.StratJob)
	var stg *strat.TradeStrat
	for acc := range accRoles {
		jobMap := (&common.Core{Deps: h.depsFor(acc)}).Jobs(acc)
		items := make(map[string]*strat.StratJob)
		for pairTf, m := range jobMap {
			if job, ok := m[strategy]; ok {
				items[pairTf] = job
				if stg == nil {
					stg = job.Strat
				}
			}
		}
		if len(items) > 0 {
			jobs[acc] = items
		}
	}
	return jobs, stg
}

// depsFor is the runtime that owns an account: its own when the server runs one runtime per account, else this
// handler set's.
func (h *Access) depsFor(account string) *biz.RuntimeDeps {
	if deps := h.Fleet.Deps(account); deps != nil {
		return deps
	}
	return h.Deps
}

// refreshStratLatestPrices refreshes the latest price once per instrument of the warmed-up jobs.
func (h *Access) refreshStratLatestPrices(jobs map[string]map[string]*strat.StratJob) {
	seen := make(map[*biz.RuntimeDeps]map[int32]bool)
	for acc, jobMap := range jobs {
		deps := h.depsFor(acc)
		if seen[deps] == nil {
			seen[deps] = make(map[int32]bool)
		}
		for _, job := range jobMap {
			if job == nil || engine.Of(job).IsWarmUpState() {
				continue
			}
			symbol := job.Ins.Symbol
			if seen[deps][job.Ins.ID] {
				continue
			}
			seen[deps][job.Ins.ID] = true
			if deps.Market == nil || deps.Market.Prices == nil {
				continue
			}
			market := deps.Symbols.MarketFor(job.Ins)
			if market == nil {
				log.Warn("refresh latest price skipped: instrument belongs to no market", zap.String("pair", symbol))
				continue
			}
			err := deps.Market.Prices.RefreshLatestPriceAt(h.NowMS(), market.DataExchange(), deps.Symbols, job.Ins)
			if err != nil {
				log.Warn("refresh latest price fail", zap.String("pair", symbol), zap.Error(err))
			}
		}
	}
}

// runOnPostApi invokes the strategy's OnPostApi hook and, when it succeeds, processes the orders of every job.
func (h *Access) runOnPostApi(stg *strat.TradeStrat, caller *strat.ApiCaller, req map[string]interface{}, jobs map[string]map[string]*strat.StratJob, strategy string) error {
	if h.Deps.Core == nil || h.Deps.Market == nil || h.Deps.Market.Prices == nil || h.Deps.Markets.Len() == 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime core, prices, and markets are required")
	}
	if h.Deps.Core.IsLive() {
		h.refreshStratLatestPrices(jobs)
	}
	err_ := stg.OnPostApi(caller, req, jobs)
	if err_ != nil {
		log.Warn("OnPostApi fail", zap.String("strategy", strategy), zap.Any("msg", req), zap.Error(err_))
		return err_
	}
	for acc, jobMap := range jobs {
		deps := h.depsFor(acc)
		if deps.Trading == nil {
			return errs.NewMsg(core.ErrBadConfig, "runtime trading state is required")
		}
		odMgr := deps.Trading.OrderManager(acc)
		if odMgr == nil {
			return errs.NewMsg(core.ErrBadConfig, "runtime order manager is required")
		}
		for _, job := range jobMap {
			_, _, err := odMgr.ProcessOrders(job)
			if err != nil {
				log.Error("process orders fail", zap.String("account", acc), zap.Error(err))
				return err
			}
		}
	}
	return nil
}

// secureEqual compares two strings in constant time (independent of the common prefix length).
func SecureEqual(a, b string) bool {
	ha, hb := sha256.Sum256([]byte(a)), sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}

func VerifyAPIPassword(user *config.UserConfig, supplied string) bool {
	if supplied == "" {
		return false
	}
	if user.PasswordHash != "" {
		return len(supplied) <= 72 && bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(supplied)) == nil
	}
	return user.Password != "" && SecureEqual(user.Password, supplied)
}

// dummyBcrypt burns one bcrypt comparison (at the cost used by configured users) so that unknown
// usernames cost the same as wrong passwords.
func (h *Access) dummyBcrypt(users []*config.UserConfig, supplied string) {
	cost := 0
	for _, u := range users {
		if u != nil && u.PasswordHash != "" {
			if c, err := bcrypt.Cost([]byte(u.PasswordHash)); err == nil {
				cost = c
				break
			}
		}
	}
	if cost == 0 {
		return
	}
	h.dummyHashMu.Lock()
	hash, ok := h.dummyHashes[cost]
	if !ok {
		hash, _ = bcrypt.GenerateFromPassword([]byte("banbot-dummy-password"), cost)
		if h.dummyHashes == nil {
			h.dummyHashes = map[int][]byte{}
		}
		h.dummyHashes[cost] = hash
	}
	h.dummyHashMu.Unlock()
	if len(supplied) > 72 {
		supplied = supplied[:72]
	}
	_ = bcrypt.CompareHashAndPassword(hash, []byte(supplied))
}

func tooManyAttempts(c *fiber.Ctx, scope, ip, user string, wait int, global bool) error {
	c.Set(fiber.HeaderRetryAfter, strconv.Itoa(wait))
	return rateLimited(scope, ip, user, wait, global)
}

// rateLimited logs a rejected attempt and returns the 429 error carrying the Retry-After seconds.
func rateLimited(scope, ip, user string, wait int, global bool) error {
	kind := "locked"
	if global {
		kind = "global limit"
	}
	log.Warn(scope+" attempt rejected", zap.String("kind", kind), zap.String("ip", ip), zap.String("user", user), zap.Int("retry_after", wait))
	return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Retryable: true, RetryAfterMS: int64(wait) * 1000,
		Reason: fmt.Sprintf("too many attempts, retry after %d seconds", wait)}
}

func (h *Access) login(ctx context.Context, req loginIn) (loginOut, error) {
	p, _ := op.PrincipalFrom(ctx)
	clientIP := p.IP
	cfg := h.ConfigView()
	if cfg == nil || cfg.APIServer == nil {
		return loginOut{}, errs.NewMsg(core.ErrBadConfig, "runtime api configuration is required")
	}
	guard, guardCfg := h.LoginLimiter(), cfg.APIServer.LoginGuard
	// Locks are checked before any credential or captcha work, so a locked client learns nothing.
	if wait, global := guard.Allow(guardCfg, clientIP, req.Username); wait > 0 {
		return loginOut{}, rateLimited("login", clientIP, req.Username, wait, global)
	}
	if err := h.checkCaptcha(ctx, cfg.APIServer, req.TurnstileToken, req.PowToken, clientIP); err != nil {
		return loginOut{}, err
	}
	users := h.ApiUsers()
	var matched bool
	for _, u := range users {
		if u == nil || !SecureEqual(u.Username, req.Username) {
			continue
		}
		matched = true
		if !VerifyAPIPassword(u, req.Password) {
			continue
		}
		if len(u.AllowIPs) > 0 && !utils.ArrContains(u.AllowIPs, clientIP) {
			guard.Fail(guardCfg, clientIP, req.Username)
			log.Warn("login rejected: ip not allowed", zap.String("ip", clientIP), zap.String("user", req.Username))
			return loginOut{}, fiber.NewError(fiber.StatusUnauthorized, "unauthorized from ip: "+clientIP)
		}
		expHours := u.ExpireHours
		if expHours == 0 {
			expHours = 168
		}
		token, err := CreateAuthToken(u.Username, cfg.APIServer.JWTSecretKey, expHours)
		if err != nil {
			return loginOut{}, err
		}
		// 只返回有交易历史的账户
		var accRoles = make(map[string]string)
		for acc, role := range u.AccRoles {
			isShow, err := h.accountToShow(ctx, nil, acc)
			if err != nil {
				return loginOut{}, err
			}
			if isShow {
				accRoles[acc] = role
			}
		}
		guard.Success(clientIP, req.Username)
		// the password re-checks of this source are not locked by failures from elsewhere
		recheck, _ := h.RecheckLimiter()
		recheck.Trust(clientIP, u.Username)
		log.Info("login ok", zap.String("ip", clientIP), zap.String("user", u.Username))
		return loginOut{SchemaVersion: common.SchemaLogin, Name: cfg.Name, Token: token, Env: h.RunEnv(), Markets: h.loginMarkets(), Accounts: accRoles}, nil
	}
	if !matched {
		h.dummyBcrypt(users, req.Password)
	}
	lock := guard.Fail(guardCfg, clientIP, req.Username)
	log.Warn("login failed", zap.String("ip", clientIP), zap.String("user", req.Username), zap.Int("lock_sec", lock))
	return loginOut{}, fiber.NewError(fiber.StatusUnauthorized, "invalid username or password")
}

// loginMarkets are the markets the login reports: the union over every attached account runtime.
func (h *Access) loginMarkets() []core.MarketRef {
	if h.Fleet != nil && len(h.Fleet.Accounts()) > 1 {
		return h.Fleet.MarketRefs()
	}
	return h.MarketRefs()
}

func (h *Access) accountToShow(ctx context.Context, sess *ormo.Queries, account string) (bool, error) {
	cfg := h.ConfigView()
	if cfg == nil {
		return false, errs.NewMsg(core.ErrBadConfig, "runtime configuration is required")
	}
	if _, ok := cfg.Accounts[account]; ok || h.Fleet.Active(account) {
		// 活跃账户，直接显示
		return true, nil
	}
	taskID := h.TaskID(account)
	if sess == nil {
		var conn *sqlitex.TrackedDB
		var err *errs.Error
		sess, conn, err = h.OrderConn(false)
		if err != nil {
			return false, err
		}
		defer conn.Close()
	}
	if taskID <= 0 {
		taskName := cfg.Name
		if h.Deps.Core == nil {
			return false, errs.NewMsg(core.ErrBadConfig, "runtime core is required")
		}
		envReal, runMode := h.Deps.Core.IsReal(), h.Deps.Core.Mode().String()
		if envReal {
			taskName += "/" + account
		}
		task, err := sess.FindTask(ctx, ormo.FindTaskParams{
			Mode: runMode,
			Name: taskName,
		})
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		taskID = task.ID
	}
	if taskID <= 0 {
		return false, nil
	}
	orders, err := sess.GetOrders(ctx, ormo.GetOrdersArgs{
		TaskID: taskID,
		Status: 2, // 已完成订单
		Limit:  1,
	})
	if err != nil {
		return false, err
	}
	return len(orders) > 0, nil
}

type AuthClaims struct {
	User string `json:"user"`
	jwt.RegisteredClaims
}

func CreateAuthToken(user string, secret string, expHours float64) (string, error) {
	now := bntp.Now()
	claims := AuthClaims{
		User: user,
		RegisteredClaims: jwt.RegisteredClaims{
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(time.Duration(expHours) * time.Hour)),
		},
	}
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString([]byte(secret))
}

func (h *Access) AuthMiddleware(secret string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		tokenStr := c.Get("X-Authorization")
		if secret == "" {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid token3")
		}
		if tokenStr == "" {
			return fiber.NewError(fiber.StatusUnauthorized, "missing token")
		}
		tokenArr := strings.Split(tokenStr, " ")
		if len(tokenArr) != 2 || tokenArr[0] != "Bearer" {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid token1")
		}
		token, err := jwt.Parse(tokenArr[1], func(token *jwt.Token) (interface{}, error) {
			// Validate the algorithm
			if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fiber.NewError(fiber.StatusUnauthorized, "invalid token2")
			}
			return []byte(secret), nil
		}, jwt.WithValidMethods([]string{"HS256", "HS384", "HS512"}))

		if err != nil || !token.Valid {
			if err != nil {
				log.Warn("invalid token3", zap.Error(err))
			}
			return fiber.NewError(fiber.StatusUnauthorized, "invalid token3")
		}
		if claims, ok := token.Claims.(jwt.MapClaims); ok && token.Valid {
			user, ok := claims["user"].(string)
			if !ok || user == "" {
				return fiber.NewError(fiber.StatusUnauthorized, "invalid token user")
			}
			c.Locals("user", user)
			if expires, _ := claims.GetExpirationTime(); expires != nil {
				c.Locals(common.TokenExpiryKey{}, expires.Time)
			}
			clientIP := h.ClientIP(c)
			users := h.ApiUsers()
			matched := false
			for _, u := range users {
				if u != nil && u.Username == user {
					matched = true
					if len(u.AllowIPs) > 0 && !utils.ArrContains(u.AllowIPs, clientIP) {
						return fiber.NewError(fiber.StatusUnauthorized, "unauthorized from ip: "+clientIP)
					}
					c.Locals("accounts", u.AccRoles)
					c.Locals("mcp_level", u.MCPLevel)
					break
				}
			}
			if !matched {
				return fiber.NewError(fiber.StatusUnauthorized, "unknown token user")
			}
		} else {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid token claims")
		}
		c.Locals(common.JwtVerifiedKey{}, true)
		return c.Next()
	}
}
