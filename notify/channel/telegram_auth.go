package channel

import (
	"github.com/banbox/banexg/log"
	"github.com/go-telegram/bot/models"
	"go.uber.org/zap"
)

func (t *Telegram) chatID() int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.chatId
}

func (t *Telegram) setChatID(chatID int64) {
	t.mu.Lock()
	t.chatId = chatID
	t.mu.Unlock()
}

func callbackMessageTarget(update *models.Update) (int64, int, string, bool) {
	if update == nil || update.CallbackQuery == nil {
		return 0, 0, "", false
	}
	query := update.CallbackQuery
	if query.Message.Message != nil {
		return query.Message.Message.Chat.ID, query.Message.Message.ID, "", true
	}
	if query.Message.InaccessibleMessage != nil {
		msg := query.Message.InaccessibleMessage
		return msg.Chat.ID, msg.MessageID, "", true
	}
	if query.InlineMessageID != "" {
		return 0, 0, query.InlineMessageID, true
	}
	return 0, 0, "", false
}

// isAuthorized 检查用户是否有权限使用命令
func (t *Telegram) isAuthorized(update *models.Update) bool {
	if update == nil {
		return false
	}
	authorizedChatID := t.chatID()
	if update.CallbackQuery != nil {
		userID := update.CallbackQuery.From.ID
		chatID, _, _, _ := callbackMessageTarget(update)
		if chatID == authorizedChatID || userID == authorizedChatID {
			return true
		}
		log.Warn("Unauthorized telegram callback attempt",
			zap.Int64("user_id", userID),
			zap.Int64("chat_id", chatID),
			zap.Int64("authorized_chat_id", authorizedChatID))
		return false
	}
	if update.Message == nil || update.Message.From == nil {
		return false
	}

	// 检查是否是配置的chat_id
	userID := update.Message.From.ID
	chatID := update.Message.Chat.ID

	// 如果是私聊，检查用户ID；如果是群聊，检查群ID
	if chatID == authorizedChatID || userID == authorizedChatID {
		return true
	}

	log.Warn("Unauthorized telegram command attempt",
		zap.Int64("user_id", userID),
		zap.Int64("chat_id", chatID),
		zap.Int64("authorized_chat_id", authorizedChatID))
	return false
}
