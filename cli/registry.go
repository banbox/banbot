package cli

import (
	"fmt"
	"sync"

	"github.com/banbox/banbot/entry"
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

var commandGroups = []commandGroup{
	{name: "data", help: "export, import and archive data"},
	{name: "kline", help: "manage kline data"},
	{name: "series", help: "manage custom series data"},
	{name: "instrument", help: "manage the instrument master"},
	{name: "tick", help: "manage tick data"},
	{name: "tool", help: "run maintenance and analysis tools"},
	{name: "live", help: "manage live orders"},
}

// App is one banbot command line: the process owner (entry.Root) every command it runs shares, and the command
// registry of the embedding application. Applications register their groups and commands on their App before
// running it; there is no process-wide registry, so Apps (tests, embedded hosts) are independent.
type App struct {
	root *entry.Root

	registryMu  sync.RWMutex
	extraGroups *registry.Registry[string, commandGroup]
	extra       []registeredCommand
	// treeMu serializes the construction of command trees: a registered *cobra.Command can only be attached once.
	treeMu sync.Mutex
}

// NewApp creates an App with a Root of its own and the built-in command table.
func NewApp() *App {
	return &App{root: entry.NewRoot(), extraGroups: registry.New[string, commandGroup]("cli.command-group")}
}

// Root is the process owner of the App.
func (a *App) Root() *entry.Root { return a.root }

// AddGroup registers a Cobra command group for applications embedding banbot.
func (a *App) AddGroup(name, help string) {
	if name == "" {
		panic("command group name must not be empty")
	}
	a.registryMu.Lock()
	defer a.registryMu.Unlock()
	if a.hasGroupLocked(name) {
		return
	}
	a.extraGroups.MustRegister(name, commandGroup{name: name, help: help})
}

// AddCommand registers a Cobra command in the App's command registry.
// Command-specific flags should be local variables captured by RunE.
func (a *App) AddCommand(parent string, command *cobra.Command) {
	if command == nil {
		panic("command must not be nil")
	}
	a.registryMu.Lock()
	defer a.registryMu.Unlock()
	if parent != "" && !a.hasGroupLocked(parent) {
		panic(fmt.Sprintf("no command group found: %s", parent))
	}
	a.extra = append(a.extra, registeredCommand{parent: parent, command: command})
}

// AddCommandFactory registers an extension that can be materialized safely in
// multiple root trees. Prefer it when an embedding process builds more than
// one root or builds roots concurrently.
func (a *App) AddCommandFactory(parent string, factory CommandFactory) {
	if factory == nil {
		panic("command factory must not be nil")
	}
	a.registryMu.Lock()
	defer a.registryMu.Unlock()
	if parent != "" && !a.hasGroupLocked(parent) {
		panic(fmt.Sprintf("no command group found: %s", parent))
	}
	a.extra = append(a.extra, registeredCommand{parent: parent, factory: factory})
}

func (a *App) hasGroup(name string) bool {
	a.registryMu.RLock()
	defer a.registryMu.RUnlock()
	return a.hasGroupLocked(name)
}

func (a *App) hasGroupLocked(name string) bool {
	for _, group := range commandGroups {
		if group.name == name {
			return true
		}
	}
	_, ok := a.extraGroups.Lookup(name)
	return ok
}

func (a *App) registrySnapshot() ([]commandGroup, []registeredCommand) {
	a.registryMu.RLock()
	defer a.registryMu.RUnlock()
	groups := make([]commandGroup, 0, a.extraGroups.Len())
	for _, name := range a.extraGroups.Keys() {
		groups = append(groups, a.extraGroups.Get(name))
	}
	return groups, append([]registeredCommand(nil), a.extra...)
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
