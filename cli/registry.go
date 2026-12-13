package cli

import (
	"fmt"
	"sync"

	"github.com/banbox/banbot/internal/registry"
	"github.com/spf13/cobra"
)

type commandGroup struct {
	name string
	help string
}

type registeredCommand struct {
	parent  string
	command *cobra.Command
	factory CommandFactory
}

// CommandFactory constructs a fresh Cobra command for one root tree.
type CommandFactory func() *cobra.Command

var (
	commandGroups = []commandGroup{
		{name: "data", help: "export, import and archive data"},
		{name: "kline", help: "manage kline data"},
		{name: "series", help: "manage custom series data"},
		{name: "instrument", help: "manage the instrument master"},
		{name: "tick", help: "manage tick data"},
		{name: "tool", help: "run maintenance and analysis tools"},
		{name: "live", help: "manage live orders"},
	}
	extraGroups       = registry.New[string, commandGroup]("cli.command-group")
	extraCommands     []registeredCommand
	commandRegistryMu sync.RWMutex
	rootCommandMu     sync.Mutex
)

// AddGroup registers a Cobra command group for applications embedding banbot.
func AddGroup(name, help string) {
	if name == "" {
		panic("command group name must not be empty")
	}
	commandRegistryMu.Lock()
	defer commandRegistryMu.Unlock()
	if hasGroupLocked(name) {
		return
	}
	extraGroups.MustRegister(name, commandGroup{name: name, help: help})
}

// AddCommand registers a Cobra command in the process-wide command registry.
// Command-specific flags should be local variables captured by RunE.
func AddCommand(parent string, command *cobra.Command) {
	registerCommand(parent, command)
}

// AddCommandFactory registers an extension that can be materialized safely in
// multiple root trees. Prefer it when an embedding process builds more than
// one root or builds roots concurrently.
func AddCommandFactory(parent string, factory CommandFactory) {
	if factory == nil {
		panic("command factory must not be nil")
	}
	commandRegistryMu.Lock()
	defer commandRegistryMu.Unlock()
	if parent != "" && !hasGroupLocked(parent) {
		panic(fmt.Sprintf("no command group found: %s", parent))
	}
	extraCommands = append(extraCommands, registeredCommand{parent: parent, factory: factory})
}

func registerCommand(parent string, command *cobra.Command) {
	if command == nil {
		panic("command must not be nil")
	}
	commandRegistryMu.Lock()
	defer commandRegistryMu.Unlock()
	if parent != "" && !hasGroupLocked(parent) {
		panic(fmt.Sprintf("no command group found: %s", parent))
	}
	extraCommands = append(extraCommands, registeredCommand{parent: parent, command: command})
}

func hasGroup(name string) bool {
	commandRegistryMu.RLock()
	defer commandRegistryMu.RUnlock()
	return hasGroupLocked(name)
}

func hasGroupLocked(name string) bool {
	for _, group := range commandGroups {
		if group.name == name {
			return true
		}
	}
	_, ok := extraGroups.Lookup(name)
	return ok
}

func commandRegistrySnapshot() ([]commandGroup, []registeredCommand) {
	commandRegistryMu.RLock()
	defer commandRegistryMu.RUnlock()
	groups := make([]commandGroup, 0, extraGroups.Len())
	for _, name := range extraGroups.Keys() {
		groups = append(groups, extraGroups.Get(name))
	}
	return groups, append([]registeredCommand(nil), extraCommands...)
}

func registerExtraCommands(root *cobra.Command, groups map[string]*cobra.Command, commands []registeredCommand) {
	for _, item := range commands {
		command := item.command
		if item.factory != nil {
			command = item.factory()
		}
		if command == nil {
			panic("command factory returned nil")
		}
		if command.Parent() != nil {
			panic(fmt.Sprintf("command %q is already attached; use AddCommandFactory when building multiple roots", command.Name()))
		}
		if item.parent == "" {
			root.AddCommand(command)
			continue
		}
		groups[item.parent].AddCommand(command)
	}
}
