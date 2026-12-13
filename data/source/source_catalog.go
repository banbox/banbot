package source

import (
	"fmt"
	"sort"
	"sync"

	"github.com/banbox/banbot/orm/series"
)

// DataSourceCatalog owns the data sources available to one runtime.
// The zero value is ready for use.
type DataSourceCatalog struct {
	mu       sync.RWMutex
	sources  map[string]DataSource
	statuses map[string]*DataSourceStatus
}

// DataSourceFactory must return a fresh provider instance for every Runtime.
// Process-level registration accepts factories only.
type DataSourceFactory func() DataSource

// EnvBinder allows runtime-scoped built-in data sources to bind
// explicit Runtime dependencies without consulting process-global state.
type EnvBinder interface {
	BindEnv(env Env)
}

// HistoryDownloadController allows a DataSource to report whether remote
// history backfill is currently disabled (for example NetDisable or
// bt_no_kline_download), so storage readers use existing local data only.
type HistoryDownloadController interface {
	AllowHistoryDownload() bool
}

func NewDataSourceCatalog() *DataSourceCatalog {
	return &DataSourceCatalog{
		sources:  make(map[string]DataSource),
		statuses: make(map[string]*DataSourceStatus),
	}
}

// sourceDefinitions is the process-wide static registration table filled by
// init-time RegisterDataSourceFactory / RegisterFuncDataSource calls. It holds
// only factories (definitions); provider instances, status and subscriptions
// live in the DataSourceCatalog owned by each Runtime.
var sourceDefinitions = struct {
	mu        sync.RWMutex
	factories map[string]DataSourceFactory
}{factories: make(map[string]DataSourceFactory)}

// RegisterDataSourceFactory registers a data source definition for every
// Runtime created afterwards. The factory must return a fresh provider on each
// call; RuntimeCatalogFromRegisteredSources instantiates one per Runtime.
func RegisterDataSourceFactory(name string, factory DataSourceFactory) error {
	if name == "" {
		return fmt.Errorf("data source factory name is required")
	}
	if factory == nil {
		return fmt.Errorf("data source factory is nil")
	}
	src := factory()
	if src == nil || src.Info() == nil || src.Info().Name != name {
		return fmt.Errorf("data source factory returned nil source")
	}
	sourceDefinitions.mu.Lock()
	defer sourceDefinitions.mu.Unlock()
	if _, exists := sourceDefinitions.factories[name]; exists {
		return fmt.Errorf("data source %q already registered", name)
	}
	sourceDefinitions.factories[name] = factory
	return nil
}

// RuntimeCatalogFromRegisteredSources creates the explicit runtime catalog at
// the process-registration boundary. Registrations remain process-scoped
// definitions, while every Runtime receives its own catalog, provider
// instances and status state.
func RuntimeCatalogFromRegisteredSources() (*DataSourceCatalog, error) {
	catalog := NewDataSourceCatalog()
	sourceDefinitions.mu.RLock()
	names := make([]string, 0, len(sourceDefinitions.factories))
	factories := make(map[string]DataSourceFactory, len(sourceDefinitions.factories))
	for name, factory := range sourceDefinitions.factories {
		names = append(names, name)
		factories[name] = factory
	}
	sourceDefinitions.mu.RUnlock()
	sort.Strings(names)
	for _, name := range names {
		source := factories[name]()
		if source == nil || source.Info() == nil || source.Info().Name != name {
			return nil, fmt.Errorf("data source factory %q returned an invalid source", name)
		}
		if err := catalog.RegisterDataSource(source); err != nil {
			return nil, err
		}
	}
	return catalog, nil
}

func (c *DataSourceCatalog) initLocked() {
	if c.sources == nil {
		c.sources = make(map[string]DataSource)
	}
	if c.statuses == nil {
		c.statuses = make(map[string]*DataSourceStatus)
	}
}

// RegisterDataSourceFactory adds one fresh provider built by factory to this
// runtime catalog.
func (c *DataSourceCatalog) RegisterDataSourceFactory(name string, factory DataSourceFactory) error {
	if name == "" {
		return fmt.Errorf("data source factory name is required")
	}
	if factory == nil {
		return fmt.Errorf("data source factory is nil")
	}
	src := factory()
	if src == nil || src.Info() == nil || src.Info().Name != name {
		return fmt.Errorf("data source factory returned nil source")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	if _, exists := c.sources[name]; exists {
		return fmt.Errorf("data source %q already registered", name)
	}
	c.sources[name] = src
	c.statuses[name] = newDataSourceStatus(src, src.Info())
	return nil
}

func (c *DataSourceCatalog) RegisterDataSource(src DataSource) error {
	if c == nil {
		return fmt.Errorf("data source catalog is nil")
	}
	if src == nil {
		return fmt.Errorf("data source is nil")
	}
	info := src.Info()
	if err := series.ValidateSeriesInfo(info); err != nil {
		return err
	}
	if info.Name == "" {
		return fmt.Errorf("data source name is required")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.initLocked()
	if _, ok := c.sources[info.Name]; ok {
		updateDataSourceStatusLocked(c.statuses, info.Name, func(st *DataSourceStatus) {
			st.DuplicateRegistrations++
			st.LastError = dataSourceLastError(st, "duplicate registration")
			st.Health = dataSourceHealth(st)
		})
		return fmt.Errorf("data source %q already registered", info.Name)
	}
	c.sources[info.Name] = src
	c.statuses[info.Name] = newDataSourceStatus(src, info)
	return nil
}

func (c *DataSourceCatalog) GetDataSource(name string) DataSource {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sources[name]
}

// BindEnv binds the runtime environment to every registered
// source in this catalog that implements EnvBinder.
func (c *DataSourceCatalog) BindEnv(env Env) {
	if c == nil {
		return
	}
	c.mu.RLock()
	sources := make([]DataSource, 0, len(c.sources))
	for _, src := range c.sources {
		sources = append(sources, src)
	}
	c.mu.RUnlock()
	for _, src := range sources {
		if binder, ok := src.(EnvBinder); ok {
			binder.BindEnv(env)
		}
	}
}

func (c *DataSourceCatalog) ListDataSources() []string {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	items := make([]string, 0, len(c.sources))
	for name := range c.sources {
		items = append(items, name)
	}
	sort.Strings(items)
	return items
}

func (c *DataSourceCatalog) ListDataSourceStatus() []*DataSourceStatus {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.statuses))
	for name := range c.statuses {
		names = append(names, name)
	}
	sort.Strings(names)
	items := make([]*DataSourceStatus, 0, len(names))
	for _, name := range names {
		if status := c.statuses[name]; status != nil {
			cp := *status
			items = append(items, &cp)
		}
	}
	return items
}

func (c *DataSourceCatalog) markDataSourceBackfill(name string, status DataSourceOpStatus, lastErr string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	updateDataSourceStatusLocked(c.statuses, name, func(st *DataSourceStatus) {
		st.LastBackfill = status
		st.LastError = dataSourceLastError(st, lastErr)
		st.Health = dataSourceHealth(st)
	})
}

func (c *DataSourceCatalog) markDataSourceSubscription(name string, status DataSourceOpStatus, lastErr string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	updateDataSourceStatusLocked(c.statuses, name, func(st *DataSourceStatus) {
		st.Subscription = status
		st.LastError = dataSourceLastError(st, lastErr)
		st.Health = dataSourceHealth(st)
	})
}

// IsolateDefinitions empties the static definition table and returns the function that restores it. Tests that
// register process-level factories use it to stay independent of each other.
func IsolateDefinitions() (restore func()) {
	sourceDefinitions.mu.Lock()
	old := sourceDefinitions.factories
	sourceDefinitions.factories = make(map[string]DataSourceFactory)
	sourceDefinitions.mu.Unlock()
	return func() {
		sourceDefinitions.mu.Lock()
		sourceDefinitions.factories = old
		sourceDefinitions.mu.Unlock()
	}
}
