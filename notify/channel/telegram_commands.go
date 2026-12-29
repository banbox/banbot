package channel

import (
	"context"
	"fmt"
	"html"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/internal/publictext"

	"github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
	"go.uber.org/zap"

	"github.com/banbox/banexg/log"
)

// updateHandler 消息处理器
type updateHandler struct {
	handlerType handlerType
	matchType   matchType
	pattern     string
	handler     handlerFunc
	re          *regexp.Regexp
}

// handlerType 处理器类型
type handlerType int

const (
	handlerTypeMessageText handlerType = iota
	handlerTypeCallbackQueryData
)

const (
	separatorLine     = "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
	maxTelegramMsgLen = 4096
)

// matchType 匹配类型
type matchType int

const (
	matchTypeExact    matchType = iota // 精确匹配
	matchTypePrefix                    // 前缀匹配
	matchTypeContains                  // 包含匹配
	matchTypeCommand                   // 命令匹配（任意位置）
	matchTypeRegexp                    // 正则匹配
)

// handlerFunc 处理函数类型
type handlerFunc func(ctx context.Context, b *bot.Bot, update *models.Update)

// registerHandler 注册消息处理器
func (t *Telegram) registerHandler(hType handlerType, pattern string, mType matchType, handler handlerFunc) {
	t.mu.Lock()
	defer t.mu.Unlock()

	h := updateHandler{
		handlerType: hType,
		matchType:   mType,
		pattern:     pattern,
		handler:     handler,
	}

	// 如果是正则匹配，编译正则表达式
	if mType == matchTypeRegexp {
		h.re = regexp.MustCompile(pattern)
	}

	t.handlers = append(t.handlers, h)
}

// matchUpdate 检查处理器是否匹配更新
func (h *updateHandler) matchUpdate(update *models.Update) bool {
	var data string
	var entities []models.MessageEntity

	// 根据处理器类型提取数据
	switch h.handlerType {
	case handlerTypeMessageText:
		if update.Message == nil {
			return false
		}
		data = update.Message.Text
		entities = update.Message.Entities
	case handlerTypeCallbackQueryData:
		if update.CallbackQuery == nil {
			return false
		}
		data = update.CallbackQuery.Data
	default:
		return false
	}

	// 根据匹配类型进行匹配
	switch h.matchType {
	case matchTypeExact:
		return data == h.pattern
	case matchTypePrefix:
		return strings.HasPrefix(data, h.pattern)
	case matchTypeContains:
		return strings.Contains(data, h.pattern)
	case matchTypeCommand:
		// 匹配命令实体（任意位置）
		for _, e := range entities {
			if e.Type == models.MessageEntityTypeBotCommand {
				cmd := data[e.Offset+1 : e.Offset+e.Length]
				if cmd == h.pattern {
					return true
				}
			}
		}
		return false
	case matchTypeRegexp:
		if h.re != nil {
			return h.re.MatchString(data)
		}
		return false
	}

	return false
}

// findUpdateHandler 查找匹配的处理器
func (t *Telegram) findUpdateHandler(update *models.Update) handlerFunc {
	t.mu.RLock()
	defer t.mu.RUnlock()

	for _, h := range t.handlers {
		if h.matchUpdate(update) {
			return h.handler
		}
	}

	return nil
}

// botCommand is one row of the command table: how an update is matched and
// which handler serves it.
type botCommand struct {
	kind    handlerType
	match   matchType
	pattern string
	handler handlerFunc
}

// commandTable lists every command of the bot: slash commands, localized
// keyboard-button labels, the inline-keyboard callback and the script
// commands (served by the session's ScriptCommandProvider).
func (t *Telegram) commandTable() []botCommand {
	text := func(pattern string, match matchType, handler handlerFunc) botCommand {
		return botCommand{handlerTypeMessageText, match, pattern, handler}
	}
	label := func(code, fallback string) string { return t.langMsg(code, fallback) }
	return []botCommand{
		text("/orders", matchTypeExact, t.handleOrdersCommand),
		text("/close", matchTypePrefix, t.handleCloseCommand),
		text("/status", matchTypeExact, t.handleStatusCommand),
		text("/wallet", matchTypeExact, t.handleWalletCommand),
		text("/disable", matchTypePrefix, t.handleDisableCommand),
		text("/enable", matchTypeExact, t.handleEnableCommand),
		text("/unfreeze", matchTypeExact, t.handleUnfreezeCommand),
		text("/account", matchTypeExact, t.handleAccountCommand),
		text("/switch", matchTypePrefix, t.handleSwitchCommand),
		text("/help", matchTypeExact, t.handleHelpCommand),
		text("/menu", matchTypeExact, t.handleMenuCommand),
		text("/scripts", matchTypeExact, t.handleScriptsCommand),
		text("/script_off", matchTypePrefix, t.handleScriptOffCommand),

		// keyboard buttons
		text(label("view_orders", "📊 查看订单"), matchTypeExact, t.handleOrdersCommand),
		text(label("trading_status", "📈 开单状态"), matchTypeExact, t.handleStatusCommand),
		text(label("view_wallet", "👛 查看钱包"), matchTypeExact, t.handleWalletCommand),
		text(label("disable_trading", "🚫 禁止开单"), matchTypeExact, t.handleDisableCommand),
		text(label("enable_trading", "✅ 启用开单"), matchTypeExact, t.handleEnableCommand),
		text(label("close_all_orders", "❌ 平仓所有"), matchTypeExact, t.handleCloseAllCommand),
		text(label("switch_account", "🔄 切换账户"), matchTypeExact, t.handleAccountCommand),

		// inline keyboard callbacks (prefix match of every callback)
		{handlerTypeCallbackQueryData, matchTypePrefix, "", t.handleCallbackQuery},
	}
}

// setupUpdateHandlers installs the command table; the official and custom bots share it.
func (t *Telegram) setupUpdateHandlers() {
	for _, cmd := range t.commandTable() {
		t.registerHandler(cmd.kind, cmd.pattern, cmd.match, cmd.handler)
	}
}

// handleOrdersCommand 处理 /orders 命令 - 获取订单列表
func (t *Telegram) handleOrdersCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	response := t.getOrdersList()
	kb := t.buildOrdersInlineKeyboard()

	t.enqueueSend(&bot.SendMessageParams{
		ChatID:      update.Message.Chat.ID,
		Text:        response,
		ParseMode:   models.ParseModeHTML,
		ReplyMarkup: kb,
	})
}

// handleCloseCommand 处理 /close 命令 - 强制平仓订单
func (t *Telegram) handleCloseCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	parts := strings.Fields(update.Message.Text)
	if len(parts) < 2 {
		response, err := t.readLangFile("close_order_tip.txt")
		if err != nil {
			log.Error("read lang file fail: close_order_tip.txt", zap.Error(err))
			response = "/close [OrderID|all]"
		}
		t.sendResponse(update, response)
		return
	}

	orderID := parts[1]
	response := t.closeOrders(orderID)
	t.sendResponse(update, response)
}

// handleCloseAllCommand 处理 /closeall
func (t *Telegram) handleCloseAllCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	response := t.closeAllOrders()
	t.sendResponse(update, response)
}

// handleStatusCommand 处理 /status 命令 - 获取开单状态
func (t *Telegram) handleStatusCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	response := t.getTradingStatus()
	t.sendResponse(update, response)
}

// handleDisableCommand 处理 /disable 命令 - 禁止开单
func (t *Telegram) handleDisableCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	parts := strings.Fields(update.Message.Text)
	hours := 1 // 默认1小时

	if len(parts) >= 2 {
		if h, err := strconv.Atoi(parts[1]); err == nil && h > 0 && h <= 24 {
			hours = h
		}
	}

	response := t.disableTrading(hours)
	t.sendResponse(update, response)
}

// handleEnableCommand 处理 /enable 命令 - 启用开单
func (t *Telegram) handleEnableCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	response := t.enableTrading()
	t.sendResponse(update, response)
}

// handleUnfreezeCommand handles /unfreeze: lift the account's risk freeze after re-verifying it.
func (t *Telegram) handleUnfreezeCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}
	t.sendResponse(update, t.unfreezeRisk())
}

func (t *Telegram) unfreezeRisk() string {
	errorLabel := t.langMsg("error_label", "❌ 错误")
	if t.orders() == nil {
		return fmt.Sprintf("%s: %s", errorLabel, t.langMsg("order_manager_not_initialized", "订单管理器未初始化"))
	}
	if refusal := t.chosenAccountNeeded(); refusal != "" {
		return refusal
	}
	account := t.activeAccountSnapshot()
	if err := t.orders().UnfreezeRisk(account); err != nil {
		return fmt.Sprintf("%s: %s", errorLabel, html.EscapeString(err.Error()))
	}
	return fmt.Sprintf(t.langMsg("risk_unfrozen_message", "✅ <b>风控冻结已解除</b>\n\n🎯 <b>账户:</b> <code>%s</code>"), account)
}

// handleHelpCommand 处理 /help 命令 - 显示帮助信息
func (t *Telegram) handleHelpCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	response, err := t.readLangFile("telegram_help.txt")
	if err != nil {
		log.Error("read lang file fail: telegram_help.txt", zap.Error(err))
		response = "🤖 <b>BanBot Telegram Commands Help</b>"
	}

	t.sendResponse(update, response)
}

// handleMenuCommand 处理 /menu 命令 - 显示主菜单
func (t *Telegram) handleMenuCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	// 创建 Reply Keyboard（显示在键盘上）
	viewOrders := t.langMsg("view_orders", "📊 查看订单")
	tradingStatus := t.langMsg("trading_status", "📈 开单状态")
	viewWallet := t.langMsg("view_wallet", "👛 查看钱包")
	closeAllOrders := t.langMsg("close_all_orders", "❌ 平仓所有")
	disableTrading := t.langMsg("disable_trading", "🚫 禁止开单")
	enableTrading := t.langMsg("enable_trading", "✅ 启用开单")
	switchAccount := t.langMsg("switch_account", "🔄 切换账户")

	kb := &models.ReplyKeyboardMarkup{
		Keyboard: [][]models.KeyboardButton{
			{
				{Text: viewOrders},
				{Text: tradingStatus},
			},
			{
				{Text: viewWallet},
				{Text: closeAllOrders},
			},
			{
				{Text: disableTrading},
				{Text: enableTrading},
			},
			{
				{Text: switchAccount},
			},
		},
		ResizeKeyboard:  true,
		OneTimeKeyboard: false,
	}

	menuText := `🎛️ <b>BanBot Menu</b>`
	t.enqueueSend(&bot.SendMessageParams{
		ChatID:      update.Message.Chat.ID,
		Text:        menuText,
		ParseMode:   models.ParseModeHTML,
		ReplyMarkup: kb,
	})
}

// handleCallbackQuery 处理内联键盘回调
func (t *Telegram) handleCallbackQuery(ctx context.Context, b *bot.Bot, update *models.Update) {
	if update.CallbackQuery == nil {
		return
	}
	if !t.isAuthorized(update) {
		return
	}
	if b != nil {
		_, err := b.AnswerCallbackQuery(ctx, &bot.AnswerCallbackQueryParams{
			CallbackQueryID: update.CallbackQuery.ID,
		})
		if err != nil {
			log.Warn("answer telegram callback fail", zap.Error(err))
		}
	}
	data := update.CallbackQuery.Data
	if data != "action:orders" && update.Message == nil {
		log.Warn("telegram callback message is inaccessible", zap.String("data", data))
		return
	}

	// 处理不同的回调数据
	switch data {
	case "action:orders":
		t.handleOrdersCallback(ctx, b, update)
	case "action:status":
		t.handleStatusCommand(ctx, b, update)
	case "action:disable":
		t.handleDisableCommand(ctx, b, update)
	case "action:enable":
		t.handleEnableCommand(ctx, b, update)
	case "action:wallet":
		t.handleWalletCommand(ctx, b, update)
	case "action:close_all":
		t.handleCloseAllCommand(ctx, b, update)
	case "action:refresh":
		t.handleMenuCommand(ctx, b, update)
	case "action:account":
		t.handleAccountCommand(ctx, b, update)
	default:
		if strings.HasPrefix(data, "close:") {
			update.Message.Text = strings.ReplaceAll(data, ":", " ")
			t.handleCloseCommand(ctx, b, update)
		} else if strings.HasPrefix(data, "switch:") {
			// 处理账户切换回调
			account := strings.TrimPrefix(data, "switch:")
			t.switchAccount(account)
			response := t.langMsg("account_switched", "✅ 已切换到账户: <code>%s</code>")
			t.enqueueSend(&bot.SendMessageParams{
				ChatID:    update.Message.Chat.ID,
				Text:      fmt.Sprintf(response, html.EscapeString(account)),
				ParseMode: models.ParseModeHTML,
			})
		}
	}
}

func (t *Telegram) handleOrdersCallback(ctx context.Context, b *bot.Bot, update *models.Update) {
	response := t.getOrdersList()
	kb := t.buildOrdersInlineKeyboard()
	chatID, messageID, inlineMessageID, ok := callbackMessageTarget(update)
	if b != nil && ok {
		params := &bot.EditMessageTextParams{
			InlineMessageID: inlineMessageID,
			Text:            response,
			ParseMode:       models.ParseModeHTML,
			ReplyMarkup:     kb,
		}
		if chatID != 0 {
			params.ChatID = chatID
			params.MessageID = messageID
		}
		_, err := b.EditMessageText(ctx, params)
		if err == nil || isTelegramMessageNotModified(err) {
			return
		}
		log.Warn("refresh telegram orders in place fail", zap.Error(err))
	}
	if chatID == 0 {
		log.Warn("refresh telegram orders fail: callback has no chat")
		return
	}
	t.enqueueSend(&bot.SendMessageParams{
		ChatID:      chatID,
		Text:        response,
		ParseMode:   models.ParseModeHTML,
		ReplyMarkup: kb,
	})
}

func isTelegramMessageNotModified(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "message is not modified")
}

// sendResponse 发送响应消息
func (t *Telegram) sendResponse(update *models.Update, response string) {
	t.enqueueSend(&bot.SendMessageParams{
		ChatID:    update.Message.Chat.ID,
		Text:      response,
		ParseMode: models.ParseModeHTML,
	})
}

// getOrdersList 获取订单列表
func (t *Telegram) getOrdersList() string {
	account := t.activeAccountSnapshot()
	var response strings.Builder
	title := t.langMsg("current_orders_title", "📊 当前订单列表")
	response.WriteString(title + "\n")
	response.WriteString(separatorLine + "\n\n")

	// 显示当前激活账户
	activeAccountLabel := t.langMsg("active_account_label", "🎯 当前账户:")
	response.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n\n", activeAccountLabel, html.EscapeString(account)))

	if t.orders() == nil {
		notInitialized := t.langMsg("order_manager_not_initialized", "❌ 订单管理器未初始化")
		response.WriteString(notInitialized + "\n")
		response.WriteString(separatorLine)
		return response.String()
	}

	// 提前获取所有语言标签，避免循环中重复获取
	directionLong := t.langMsg("direction_long", "📈 多")
	directionShort := t.langMsg("direction_short", "📉 空")
	priceLabel := t.langMsg("price_label", "💰 价格:")
	quantityLabel := t.langMsg("quantity_label", "数量:")
	pnlLabel := t.langMsg("pnl_label", "📊 盈亏:")
	tagLabel := t.langMsg("tag_label", "标签:")
	calculating := t.langMsg("calculating", "计算中...")

	// 只查询当前激活账户的订单
	orders, err := t.orders().GetActiveOrders(account)
	if err != nil {
		log.Error("Failed to get orders", zap.String("account", account), zap.Error(err))
		errorMsg := t.langMsg("get_orders_failed", "❌ 获取订单失败:")
		response.WriteString(fmt.Sprintf("%s %s\n", errorMsg, htmlError(err)))
		response.WriteString(separatorLine)
		return response.String()
	}

	if len(orders) == 0 {
		noActiveOrders := t.langMsg("no_active_orders", "暂无活跃订单")
		response.WriteString(noActiveOrders + "\n")
	} else {
		for _, order := range orders {
			direction := directionLong
			if order.Short {
				direction = directionShort
			}

			pnl := calculating
			if order.ProfitValid {
				pnl = fmt.Sprintf("%+.2f (%+.2f%%)", order.Profit, order.ProfitRate*100)
			}
			response.WriteString(fmt.Sprintf(
				"• <code>%d</code> %s <code>%s</code>\n"+
					"  %s <code>%.5f</code> | %s <code>%.4f</code>\n"+
					"  %s <code>%s</code> | %s <code>%s</code>\n\n",
				order.ID,
				direction,
				html.EscapeString(order.Symbol),
				priceLabel, order.Price, quantityLabel, order.Amount,
				pnlLabel, pnl, tagLabel, html.EscapeString(order.EnterTag),
			))
		}

		totalLabel := t.langMsg("total_label", "总计")
		activeOrdersCount := t.langMsg("active_orders_count", "个活跃订单")
		response.WriteString(fmt.Sprintf("%s: <b>%d</b> %s", totalLabel, len(orders), activeOrdersCount))
	}

	response.WriteString("\n" + separatorLine)

	return response.String()
}

// buildOrdersInlineKeyboard 构建订单列表对应的内联键盘（每单平仓 + 批量操作）
func (t *Telegram) buildOrdersInlineKeyboard() *models.InlineKeyboardMarkup {
	account := t.activeAccountSnapshot()
	var rows = make([][]models.InlineKeyboardButton, 0)
	if t.orders() != nil {
		// 使用当前激活账户
		orders, err := t.orders().GetActiveOrders(account)
		if err == nil && len(orders) > 0 {
			closePositionFormat := t.langMsg("close_position_format", "❌ 平仓 %d")
			for _, od := range orders {
				rows = append(rows, []models.InlineKeyboardButton{{
					Text:         fmt.Sprintf(closePositionFormat, od.ID),
					CallbackData: fmt.Sprintf("close:%d", od.ID),
				}})
			}
			closeAllOrdersBtn := t.langMsg("close_all_orders_button", "❌ 平仓所有订单")
			refreshOrdersBtn := t.langMsg("refresh_orders", "🔄 刷新订单")
			rows = append(rows, []models.InlineKeyboardButton{
				{Text: closeAllOrdersBtn, CallbackData: "action:close_all"},
				{Text: refreshOrdersBtn, CallbackData: "action:orders"},
			})
		} else {
			refreshOrdersBtn := t.langMsg("refresh_orders", "🔄 刷新订单")
			rows = append(rows, []models.InlineKeyboardButton{
				{Text: refreshOrdersBtn, CallbackData: "action:orders"},
			})
		}
	}
	return &models.InlineKeyboardMarkup{InlineKeyboard: rows}
}

// closeOrders 平仓订单
func (t *Telegram) closeOrders(orderID string) string {
	if orderID == "all" {
		return t.closeAllOrders()
	}

	if t.orders() == nil {
		errorLabel := t.langMsg("error_label", "❌ 错误")
		notInitialized := t.langMsg("order_manager_not_initialized", "订单管理器未初始化")
		return fmt.Sprintf("%s: %s", errorLabel, notInitialized)
	}

	// 解析订单ID
	id, err := strconv.ParseInt(orderID, 10, 64)
	if err != nil || id <= 0 {
		errorLabel := t.langMsg("error_label", "❌ 错误")
		invalidOrderID := t.langMsg("invalid_order_id", "无效的订单ID")
		return fmt.Sprintf("%s: %s", errorLabel, invalidOrderID)
	}

	if refusal := t.chosenAccountNeeded(); refusal != "" {
		return refusal
	}
	// 使用当前激活账户平仓
	account := t.activeAccountSnapshot()
	err = t.orders().CloseOrder(account, id)
	closeTime := time.Now().In(t.session.displayLocation()).Format("15:04:05")
	if err == nil {
		closeSuccessTitle := t.langMsg("close_success_title", "✅ 平仓成功")
		orderIDLabel := t.langMsg("order_id_label", "📊 订单ID:")
		accountTarget := t.langMsg("account_target", "🎯 账户:")
		timeLabel := t.langMsg("time_label", "⏰ 时间:")
		closeRequestSubmitted := t.langMsg("close_request_submitted", "已提交平仓请求，请等待执行完成。")
		return fmt.Sprintf("%s\n\n%s <code>%d</code>\n%s <code>%s</code>\n%s %s\n\n%s",
			closeSuccessTitle, orderIDLabel, id, accountTarget, account,
			timeLabel, closeTime, closeRequestSubmitted)
	}

	orderNotFoundTitle := t.langMsg("order_not_found_title", "❌ 订单未找到")
	orderIDLabel := t.langMsg("order_id_label", "📊 订单ID:")
	timeLabel := t.langMsg("time_label", "⏰ 时间:")
	checkOrderIDTip := t.langMsg("check_order_id_tip", "请检查订单ID是否正确，或使用 <code>/orders</code> 查看当前活跃订单。")
	return fmt.Sprintf("%s\n\n%s <code>%d</code>\n%s %s\n\n%s",
		orderNotFoundTitle, orderIDLabel, id, timeLabel, closeTime, checkOrderIDTip)
}

// closeAllOrders 平仓所有订单
func (t *Telegram) closeAllOrders() string {
	if refusal := t.chosenAccountNeeded(); refusal != "" {
		return refusal
	}
	account := t.activeAccountSnapshot()
	var response strings.Builder
	batchCloseResultTitle := t.langMsg("batch_close_result_title", "🔄 批量平仓结果")
	response.WriteString(batchCloseResultTitle + "\n")
	response.WriteString(separatorLine + "\n\n")

	// 显示当前激活账户
	activeAccountLabel := t.langMsg("active_account_label", "🎯 当前账户:")
	response.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n\n", activeAccountLabel, html.EscapeString(account)))

	if t.orders() == nil {
		notInitialized := t.langMsg("order_manager_not_initialized", "❌ 订单管理器未初始化")
		response.WriteString(notInitialized + "\n")
		response.WriteString(separatorLine)
		return response.String()
	}

	getOrdersFailed := t.langMsg("get_orders_failed", "❌ 获取订单失败:")
	successLabel := t.langMsg("success_label", "✅ 成功:")
	failedLabel := t.langMsg("failed_label", "❌ 失败:")

	// 只平仓当前激活账户的订单
	successCount, failedCount, err := t.orders().CloseAllOrders(account)
	if err != nil {
		response.WriteString(fmt.Sprintf("%s %s\n", getOrdersFailed, htmlError(err)))
		response.WriteString(separatorLine)
		return response.String()
	}

	response.WriteString(fmt.Sprintf("%s %d | %s %d\n", successLabel, successCount, failedLabel, failedCount))
	response.WriteString(separatorLine)

	return response.String()
}

// getTradingStatus 获取交易状态
func (t *Telegram) getTradingStatus() string {
	account := t.activeAccountSnapshot()
	var response strings.Builder
	tradingStatusTitle := t.langMsg("trading_status_title", "📊 交易状态")
	response.WriteString(tradingStatusTitle + "\n")
	response.WriteString(separatorLine + "\n\n")

	// 显示当前激活账户
	activeAccountLabel := t.langMsg("active_account_label", "🎯 当前账户:")
	response.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n\n", activeAccountLabel, html.EscapeString(account)))

	nowMS := t.nowMS()

	// 提前获取所有语言标签
	statusLabel := t.langMsg("status_label", "状态:")
	tradingDisabledStatus := t.langMsg("trading_disabled_status", "开单已禁用")
	tradingNormalStatus := t.langMsg("trading_normal_status", "开单正常")
	remainingLabel := t.langMsg("remaining_label", "剩余:")
	hoursFormat := t.langMsg("hours_format", "%d小时%d分钟")
	minutesFormat := t.langMsg("minutes_format", "%d分钟")
	longOrderLabel := t.langMsg("long_order_label", "多单:")
	shortOrderLabel := t.langMsg("short_order_label", "空单:")

	// 检查当前激活账户是否被禁用
	if untilMS, exists := t.noEnterUntilFor(account); exists && nowMS < untilMS {
		remainingMS := untilMS - nowMS
		remaining := time.Duration(remainingMS) * time.Millisecond
		response.WriteString(fmt.Sprintf("🚫 <b>%s</b> %s\n", statusLabel, tradingDisabledStatus))
		// Inline format duration
		hours := int(remaining.Hours())
		minutes := int(remaining.Minutes()) % 60
		var durationStr string
		if hours > 0 {
			durationStr = fmt.Sprintf(hoursFormat, hours, minutes)
		} else {
			durationStr = fmt.Sprintf(minutesFormat, minutes)
		}
		response.WriteString(fmt.Sprintf("⏰ <b>%s</b> %s\n", remainingLabel, durationStr))
	} else {
		response.WriteString(fmt.Sprintf("✅ <b>%s</b> %s\n", statusLabel, tradingNormalStatus))
	}

	// 获取当前账户的订单数量
	if t.orders() != nil {
		longCount, shortCount, err := t.orders().GetOrderStats(account)
		if err == nil {
			response.WriteString(fmt.Sprintf("📈 <b>%s</b> %d | 📉 <b>%s</b> %d\n", longOrderLabel, longCount, shortOrderLabel, shortCount))
		}
	}

	response.WriteString("\n" + separatorLine)

	return response.String()
}

// disableTrading 禁用交易
func (t *Telegram) disableTrading(hours int) string {
	if t.orders() == nil {
		errorLabel := t.langMsg("error_label", "❌ 错误")
		notInitialized := t.langMsg("order_manager_not_initialized", "订单管理器未初始化")
		return fmt.Sprintf("%s: %s", errorLabel, notInitialized)
	}
	if refusal := t.chosenAccountNeeded(); refusal != "" {
		return refusal
	}
	account := t.activeAccountSnapshot()
	untilMS, err := t.orders().DisableTrading(account, hours)
	if err != nil {
		errorLabel := t.langMsg("error_label", "❌ 错误")
		return fmt.Sprintf("%s: %s", errorLabel, htmlError(err))
	}

	format := t.langMsg("trading_disabled_format", "🚫 <b>开单已禁用</b>\n\n🎯 <b>账户:</b> <code>%s</code>\n⏰ <b>禁用时长:</b> %d 小时\n📅 <b>恢复时间:</b> %s\n\n使用 <code>/enable</code> 可提前恢复开单")
	disabledUntil := time.UnixMilli(untilMS).In(t.session.displayLocation())
	return fmt.Sprintf(format, account, hours, disabledUntil.Format("2006-01-02 15:04:05"))
}

// enableTrading 启用交易
func (t *Telegram) enableTrading() string {
	if t.orders() == nil {
		errorLabel := t.langMsg("error_label", "❌ 错误")
		notInitialized := t.langMsg("order_manager_not_initialized", "订单管理器未初始化")
		return fmt.Sprintf("%s: %s", errorLabel, notInitialized)
	}
	if refusal := t.chosenAccountNeeded(); refusal != "" {
		return refusal
	}
	account := t.activeAccountSnapshot()
	if err := t.orders().EnableTrading(account); err != nil {
		errorLabel := t.langMsg("error_label", "❌ 错误")
		return fmt.Sprintf("%s: %s", errorLabel, htmlError(err))
	}

	format := t.langMsg("trading_enabled_message", "✅ <b>开单已恢复</b>\n\n🎯 <b>账户:</b> <code>%s</code>\n\n该账户的交易功能已重新启用")
	return fmt.Sprintf(format, account)
}

// IsTradingDisabled 检查指定账户是否被禁用交易（供外部调用）
func (t *Telegram) IsTradingDisabled(account string) bool {
	if untilMS, exists := t.noEnterUntilFor(account); exists {
		return t.nowMS() < untilMS
	}
	return false
}

// handleWalletCommand 处理 /wallet 命令 - 显示钱包信息
func (t *Telegram) handleWalletCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	response := t.getWalletSummary()
	t.sendResponse(update, response)
}

// walletFigure renders an amount of the wallet summary, "-" for one that cannot be valued.
func walletFigure(v float64) string {
	if math.IsNaN(v) {
		return "-"
	}
	return fmt.Sprintf("%.2f", v)
}

// getWalletSummary 获取钱包汇总信息
func (t *Telegram) getWalletSummary() string {
	account := t.activeAccountSnapshot()
	var bld strings.Builder
	walletTitle := t.langMsg("wallet_summary_title", "👛 钱包汇总")
	bld.WriteString(fmt.Sprintf("<b>%s</b>\n", walletTitle))
	bld.WriteString(separatorLine + "\n\n")

	// 显示当前激活账户
	activeAccountLabel := t.langMsg("active_account_label", "🎯 当前账户:")
	bld.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n\n", activeAccountLabel, html.EscapeString(account)))

	// 提前获取所有语言标签
	totalAmount := t.langMsg("total_amount", "💼 总额:")
	availableAmount := t.langMsg("available_amount", "💰 可用:")
	unrealizedPnl := t.langMsg("unrealized_pnl", "📊 未实现盈亏:")
	notInitialized := t.langMsg("wallet_provider_not_initialized_full", "❌ 钱包提供者未初始化")

	// 只查询当前激活账户的钱包信息
	var total, ava, upol float64
	if t.wallets() != nil {
		total, ava, upol = t.wallets().GetSummary(account)
		bld.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n", totalAmount, walletFigure(total)))
		bld.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n", availableAmount, walletFigure(ava)))
		bld.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n", unrealizedPnl, walletFigure(upol)))
	} else {
		bld.WriteString(fmt.Sprintf("%s\n", notInitialized))
	}

	bld.WriteString(separatorLine)

	return bld.String()
}

// handleAccountCommand 处理 /account 命令 - 显示账户列表和切换选项
func (t *Telegram) handleAccountCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	response := t.getAccountList()
	kb := t.buildAccountInlineKeyboard()

	t.enqueueSend(&bot.SendMessageParams{
		ChatID:      update.Message.Chat.ID,
		Text:        response,
		ParseMode:   models.ParseModeHTML,
		ReplyMarkup: kb,
	})
}

// handleSwitchCommand 处理 /switch <account> 命令 - 切换账户
func (t *Telegram) handleSwitchCommand(ctx context.Context, b *bot.Bot, update *models.Update) {
	if !t.isAuthorized(update) {
		return
	}

	parts := strings.Fields(update.Message.Text)
	if len(parts) < 2 {
		response := t.langMsg("switch_usage", "用法: <code>/switch [账户名]</code>\n\n使用 <code>/account</code> 查看所有可用账户")
		t.sendResponse(update, response)
		return
	}

	account := parts[1]
	if _, exists := t.accountConfigs()[account]; !exists {
		response := t.langMsg("account_not_found", "❌ 账户 <code>%s</code> 不存在\n\n使用 <code>/account</code> 查看所有可用账户")
		t.sendResponse(update, fmt.Sprintf(response, account))
		return
	}

	t.switchAccount(account)
	response := t.langMsg("account_switched", "✅ 已切换到账户: <code>%s</code>")
	t.sendResponse(update, fmt.Sprintf(response, account))
}

// getAccountList 获取账户列表
func (t *Telegram) getAccountList() string {
	activeAccount := t.activeAccountSnapshot()
	var response strings.Builder
	title := t.langMsg("account_list_title", "📋 账户列表")
	response.WriteString(title + "\n")
	response.WriteString(separatorLine + "\n\n")

	activeAccountLabel := t.langMsg("active_account_label", "🎯 当前账户:")
	response.WriteString(fmt.Sprintf("<b>%s</b> <code>%s</code>\n\n", activeAccountLabel, html.EscapeString(activeAccount)))

	availableAccountsLabel := t.langMsg("available_accounts_label", "可用账户:")
	response.WriteString(fmt.Sprintf("<b>%s</b>\n", availableAccountsLabel))

	for account, cfg := range t.accountConfigs() {
		if cfg.NoTrade {
			continue
		}
		if account == activeAccount {
			response.WriteString(fmt.Sprintf("  ✅ <code>%s</code> (当前)\n", html.EscapeString(account)))
		} else {
			response.WriteString(fmt.Sprintf("  • <code>%s</code>\n", html.EscapeString(account)))
		}
	}

	response.WriteString("\n" + separatorLine)
	return response.String()
}

// buildAccountInlineKeyboard 构建账户切换的内联键盘
func (t *Telegram) buildAccountInlineKeyboard() *models.InlineKeyboardMarkup {
	activeAccount := t.activeAccountSnapshot()
	var rows = make([][]models.InlineKeyboardButton, 0)

	for account, cfg := range t.accountConfigs() {
		if cfg.NoTrade {
			continue
		}
		if account != activeAccount {
			rows = append(rows, []models.InlineKeyboardButton{{
				Text:         fmt.Sprintf("🔄 切换到 %s", account),
				CallbackData: fmt.Sprintf("switch:%s", account),
			}})
		}
	}

	if len(rows) > 0 {
		refreshBtn := t.langMsg("refresh_accounts", "🔄 刷新")
		rows = append(rows, []models.InlineKeyboardButton{
			{Text: refreshBtn, CallbackData: "action:account"},
		})
	}

	return &models.InlineKeyboardMarkup{InlineKeyboard: rows}
}

// switchAccount 切换当前激活账户
func (t *Telegram) switchAccount(account string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if _, exists := t.accountConfigs()[account]; exists {
		t.activeAccount = account
		t.accountChosen = true
		log.Info("Telegram bot switched account", zap.String("account", account))
	}
}

// htmlError is an error as a chat message may show it: without stacks and host paths, escaped for HTML mode.
func htmlError(err error) string { return html.EscapeString(publictext.Error(err)) }
