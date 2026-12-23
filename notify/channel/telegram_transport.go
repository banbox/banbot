package channel

import (
	"context"

	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

// Telegram 表示Telegram Bot推送渠道，实现了 IWebHook 接口的核心功能
// 其配置继承自 webHookItem，额外支持 token 和 chat_id 字段
// 示例配置（位于 rpc_channels.* 节点下）：
//
//   [rpc_channels.telegram_notice]
//   type = "telegram"                    # 渠道类型，对应 ChlType
//   token = "BOT_TOKEN"                  # 必填，Telegram Bot Token
//   chat_id = "CHAT_ID"                  # 必填，聊天ID（可以是用户ID或群组ID）
//   proxy = "http://127.0.0.1:7897"      # 可选，代理地址
//   msg_types = ["status", "exception"]
//   retry_delay = 30
//   min_intv_secs = 5
//
// 通过 SendMsg -> Queue -> doSendMsgs 的链路实现异步批量发送与失败重试
// 实际发送调用 Telegram Bot API 的 sendMessage 接口。

var reUUID4 = regexp.MustCompile(`^[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-4[a-fA-F0-9]{3}-[89abAB][a-fA-F0-9]{3}-[a-fA-F0-9]{12}$`)

type BotSecret struct {
	Secret string `json:"secret"`
	Pid    int    `json:"pid"`
	Port   int    `json:"port"`
}

const (
	// defaultDashAPIURL is the bansite whose HTTP API issues BanConn keys when a config names none.
	defaultDashAPIURL = "https://www.banbot.site"
	// defaultDashAddr is that bansite's BanConn address.
	defaultDashAddr = "www.banbot.site:6788"
)

// dashEndpoints resolves the bansite a dashboard bot talks to. With neither value set it is the official site. A config
// that names one of them must name both: filling the other in with the official site would send the bot's name and
// secret to a deployment the config did not ask for.
func dashEndpoints(apiURL, addr string) (string, string, *errs.Error) {
	apiURL = strings.TrimRight(strings.TrimSpace(apiURL), "/")
	addr = strings.TrimSpace(addr)
	if apiURL == "" && addr == "" {
		return defaultDashAPIURL, defaultDashAddr, nil
	}
	if apiURL == "" || addr == "" {
		return "", "", errs.NewMsg(errs.CodeParamRequired, "api_url and dash_addr must be set together")
	}
	return apiURL, addr, nil
}

func initDashBot(res *Telegram, name string, item map[string]interface{}) *errs.Error {
	currentBot := res.currentDashboard()
	if currentBot != nil {
		if secretV, ok := currentBot.GetData("secret"); ok {
			res.secret = secretV.(string)
		}
		return nil
	}
	apiURL, dashAddr, err2 := dashEndpoints(utils.GetMapVal(item, "api_url", ""), utils.GetMapVal(item, "dash_addr", ""))
	if err2 != nil {
		return err2
	}
	sessionSecret, err2 := getSessionSecret(apiURL, res.Proxy, res.configView().Name)
	if err2 != nil {
		return err2
	}
	// 创建ClientIO连接
	ioClient, err2 := newDashboardClientIO(res.session, dashAddr, sessionSecret)
	if err2 != nil {
		return err2
	}
	res.mu.Lock()
	res.dashboard = ioClient
	res.mu.Unlock()
	if res.secret != "" {
		if !reUUID4.MatchString(res.secret) {
			log.Warn("rpc_channels." + name + ".secret must be uuid v4 format, reset to random")
			res.secret = ""
		}
	}
	if res.secret == "" {
		res.secret = uuid.New().String()
	}
	ioClient.SetData(res.secret, "secret")
	ioClient.ReInitConn = func() {
		sessionSecret, err2 = getSessionSecret(apiURL, res.Proxy, res.configView().Name)
		if err2 != nil {
			log.Error("re-initDashBot fail, get sess secret fail", zap.Error(err2))
			return
		}
		ioClient.SetAesKey(sessionSecret)
		err2 = ioClient.WriteMsg(&banio.IOMsg{
			Action:    "init",
			Data:      res.configView().Name,
			NoEncrypt: true,
		})
		if err2 != nil {
			log.Error("re-initDashBot fail", zap.Error(err2))
		}
	}
	ioClient.Listens["getSecret"] = func(msg *banio.IOMsgRaw) {
		info := BotSecret{
			Secret: res.secret,
			Pid:    os.Getpid(),
		}
		if res.configView().APIServer != nil {
			info.Port = res.configView().APIServer.Port
		}
		err2 = ioClient.WriteMsg(&banio.IOMsg{
			Action: "onGetSecret",
			Data:   info,
		})
		if err2 != nil {
			log.Error("send onGetSecret fail", zap.Error(err2))
		} else {
			log.Info("Manage Your Bot On https://t.me/trade_banbot?start=<secret>", zap.Int("secret_len", len(res.secret)))
		}
	}
	ioClient.Listens["telegram_cmd"] = func(msg *banio.IOMsgRaw) {
		log.Warn("telegram_cmd", zap.String("str", string(msg.Data)))
		var update models.Update
		err := utils.Unmarshal(msg.Data, &update, utils.JsonNumDefault)
		if err != nil {
			log.Error("parse telegram_cmd fail", zap.Error(err))
			return
		}
		if update.Message == nil && update.CallbackQuery == nil {
			log.Warn("invalid tg msg", zap.String("str", string(msg.Data)))
			return
		}
		if update.Message != nil {
			res.setChatID(update.Message.Chat.ID)
		} else {
			chatID, _, _, _ := callbackMessageTarget(&update)
			if chatID != 0 {
				res.setChatID(chatID)
			} else {
				res.setChatID(update.CallbackQuery.From.ID)
			}
		}
		res.routeUpdate(res.telegramContext(), nil, &update)
	}

	owner := res.lifecycleOwner()
	if owner != nil && owner.startTask() {
		goroutine.Detached("rpc.initDashBot", func() {
			defer owner.doneTask()
			err := ioClient.RunForever()
			if err != nil {
				log.Warn("read client fail", zap.String("remote", ioClient.GetRemote()),
					zap.String("error", err.Message()))
			}
		})
	}
	return ioClient.WriteMsg(&banio.IOMsg{
		Action:    "init",
		Data:      res.configView().Name,
		NoEncrypt: true,
	})
}

func newDashboardClientIO(session *Session, addr, aesKey string) (*banio.ClientIO, *errs.Error) {
	var state *core.State
	if session != nil {
		state = session.Core
	}
	return banio.NewClientIOWithState(state, addr, aesKey)
}

// getSessionSecret asks the bansite at apiURL for the BanConn key of the connection name.
func getSessionSecret(apiURL, proxy, name string) (string, *errs.Error) {
	genUrl := apiURL + "/api/banconn/token"

	// 构建请求体
	reqBody := map[string]string{
		"name": name,
	}
	reqData, err := utils.MarshalString(reqBody)
	if err != nil {
		return "", errs.New(errs.CodeRunTime, err)
	}

	// 发送POST请求
	client, req, err := prepareRequest("POST", genUrl, reqData, proxy)
	if err != nil {
		return "", errs.New(errs.CodeRunTime, err)
	}
	req.Header.Set("Content-Type", "application/json")

	rsp := sysx.DoHttp(client, req)
	if rsp.Error != nil {
		return "", rsp.Error
	}

	if rsp.Status != 200 {
		return "", errs.NewMsg(errs.CodeRunTime, "failed to get banconn token, status: %d", rsp.Status)
	}

	// 解析响应
	var result struct {
		Success bool   `json:"success"`
		Token   string `json:"token"`
		IP      string `json:"ip"`
		Name    string `json:"name"`
		Expires string `json:"expires"`
	}

	if err = utils.UnmarshalString(rsp.Content, &result, utils.JsonNumDefault); err != nil {
		return "", errs.New(errs.CodeRunTime, err)
	}

	if !result.Success {
		return "", errs.NewMsg(errs.CodeRunTime, "failed to get banconn token")
	}
	return result.Token, nil
}

func initCustomTgBot(res *Telegram, name string, item map[string]interface{}) *errs.Error {
	if res.token == "" {
		return errs.NewMsg(errs.CodeParamRequired, "token is required")
	}

	chatIdV, ok := item["chat_id"]
	if !ok {
		return errs.NewMsg(errs.CodeParamRequired, "%s.chat_id is required", name)
	}

	switch v := chatIdV.(type) {
	case int:
		res.setChatID(int64(v))
	case int64:
		res.setChatID(v)
	case string:
		chatId, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return errs.NewMsg(errs.CodeParamInvalid, "%s.chat_id is invalid, must be a number: %v", name, err)
		}
		res.setChatID(chatId)
	default:
		return errs.NewMsg(errs.CodeParamInvalid, "%s.chat_id must be a number", name)
	}

	// 创建bot实例
	httpClient := createWebHookClient(res.Proxy)
	botInstance, err := bot.New(res.token, bot.WithHTTPClient(30*time.Second, httpClient))
	if err != nil {
		return errs.New(errs.CodeRunTime, err)
	}
	res.bot = botInstance
	res.setupCommandHandlers()

	return nil
}

// setupCommandHandlers 设置Telegram Bot命令处理器
func (t *Telegram) setupCommandHandlers() {
	if t.bot == nil {
		return
	}
	t.bot.RegisterHandler(bot.HandlerTypeMessageText, "", bot.MatchTypePrefix, func(ctx context.Context, b *bot.Bot, update *models.Update) {
		t.routeUpdate(ctx, b, update)
	})
	t.bot.RegisterHandler(bot.HandlerTypeCallbackQueryData, "", bot.MatchTypePrefix, func(ctx context.Context, b *bot.Bot, update *models.Update) {
		t.routeUpdate(ctx, b, update)
	})
	// 启动Bot更新监听
	owner := (*rpcOwner)(nil)
	if t.WebHook != nil {
		owner = t.lifecycleOwner()
		if !owner.startTask() {
			return
		}
	}
	goroutine.Detached("rpc.Telegram.setupCommandHandlers", func() {
		if owner != nil {
			defer owner.doneTask()
		}
		log.Info("Starting Telegram bot command listener", zap.Int64("chat_id", t.chatID()))
		t.bot.Start(t.telegramContext())
		log.Info("Telegram bot stopped")
	})
}

func (t *Telegram) routeUpdate(ctx context.Context, b *bot.Bot, update *models.Update) {
	if update == nil {
		return
	}
	if update.Message == nil && update.CallbackQuery != nil {
		update.Message = update.CallbackQuery.Message.Message
	}
	handler := t.findUpdateHandler(update)
	if handler == nil {
		log.Warn("no handler for telegram update")
		return
	}
	handler(ctx, b, update)
}
