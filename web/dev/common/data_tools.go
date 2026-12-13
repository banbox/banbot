package common

import (
	"github.com/sasha-s/go-deadlock"
)

// DataToolsManager 数据工具任务管理器
type DataToolsManager struct {
	Running bool
	Mu      deadlock.Mutex
}

// EndTask 结束任务
func (m *DataToolsManager) EndTask() {
	m.Mu.Lock()
	m.Running = false
	m.Mu.Unlock()
}
