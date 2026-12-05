// Package inspect polls the live dashboard's read interfaces from a separate process.
package inspect

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/netip"
	"net/url"
	"path/filepath"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Interval           time.Duration `yaml:"interval"`
	Timeout            time.Duration `yaml:"timeout"`
	RepeatAfter        time.Duration `yaml:"repeat_after"`
	OrderAge           time.Duration `yaml:"order_age"`
	DiskMinFreePercent float64       `yaml:"disk_min_free_percent"`
	Nodes              []Node        `yaml:"nodes"`
}

type Node struct {
	ID           string        `yaml:"id"`
	Origin       string        `yaml:"origin"`
	Account      string        `yaml:"account"`
	TokenEnv     string        `yaml:"token_env"`
	ResultsDir   string        `yaml:"results_dir"`
	DiskPath     string        `yaml:"disk_path"`
	SilenceUntil time.Time     `yaml:"silence_until"`
	Series       []SeriesCheck `yaml:"series"`
}

type SeriesCheck struct {
	SID       int32         `yaml:"sid"`
	Timeframe string        `yaml:"timeframe"`
	Bars      int           `yaml:"bars"`
	Lag       time.Duration `yaml:"lag"`
	Period    time.Duration `yaml:"-"`
}

var (
	nodeIDPattern    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
	envPattern       = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	accountPattern   = regexp.MustCompile(`^[^\p{C}\p{Z}]{1,128}$`)
	timeframePattern = regexp.MustCompile(`^(1m|3m|5m|15m|30m|1h|2h|4h|6h|8h|12h|1d)$`)
)

// Parse rejects unknown settings so a misspelled threshold or target fails at startup.
func Parse(data []byte) (Config, error) {
	cfg := Config{
		Interval: 1 * time.Minute, Timeout: 10 * time.Second,
		RepeatAfter: 30 * time.Minute, OrderAge: 10 * time.Minute, DiskMinFreePercent: 10,
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, errors.New("invalid inspector YAML or setting")
	}
	if dec.Decode(new(any)) != io.EOF {
		return Config{}, errors.New("expected one inspector YAML document")
	}
	return cfg, cfg.validate()
}

func (c *Config) validate() error {
	if c.Interval < 30*time.Second || c.Interval > 24*time.Hour ||
		c.Timeout < time.Second || c.Timeout > 30*time.Second ||
		c.RepeatAfter < c.Interval || c.RepeatAfter > 7*24*time.Hour ||
		c.OrderAge < time.Minute || c.OrderAge > 7*24*time.Hour ||
		math.IsNaN(c.DiskMinFreePercent) || c.DiskMinFreePercent <= 0 || c.DiskMinFreePercent >= 100 {
		return errors.New("invalid inspector interval, timeout, repeat_after, order_age or disk_min_free_percent")
	}
	if len(c.Nodes) == 0 || len(c.Nodes) > 16 {
		return errors.New("configure 1 to 16 inspector targets")
	}
	targets, outputs := make(map[[2]string]bool), make(map[[2]string]bool)
	origins := make(map[string]string)
	for i := range c.Nodes {
		node := &c.Nodes[i]
		origin, loopback, err := parseOrigin(node.Origin)
		if err != nil || !nodeIDPattern.MatchString(node.ID) || !accountPattern.MatchString(node.Account) ||
			!envPattern.MatchString(node.TokenEnv) || !absoluteClean(node.ResultsDir) ||
			(node.DiskPath != "" && (!loopback || !absoluteClean(node.DiskPath))) {
			return fmt.Errorf("invalid origin, identity, credential reference, or local directory for target %d", i+1)
		}
		node.Origin = origin.String()
		key := [2]string{node.ID, node.Account}
		output := [2]string{node.ResultsDir, node.Account}
		if targets[key] || outputs[output] {
			return fmt.Errorf("duplicate target identity or report destination for target %d", i+1)
		}
		if previous := origins[node.ID]; previous != "" && previous != node.Origin {
			return fmt.Errorf("node ID has multiple origins at target %d", i+1)
		}
		origins[node.ID] = node.Origin
		targets[key], outputs[output] = true, true
		if len(node.Series) > 8 {
			return fmt.Errorf("configure up to 8 series checks for target %d", i+1)
		}
		for j := range node.Series {
			if err := node.Series[j].validate(); err != nil {
				return fmt.Errorf("invalid series check %d for target %d", j+1, i+1)
			}
		}
	}
	return nil
}

func (c *SeriesCheck) validate() error {
	if c.SID <= 0 || !timeframePattern.MatchString(c.Timeframe) {
		return errors.New("invalid sid or timeframe")
	}
	c.Period, _ = time.ParseDuration(c.Timeframe)
	if c.Timeframe == "1d" {
		c.Period = 24 * time.Hour
	}
	if c.Bars == 0 {
		c.Bars = 20
	}
	if c.Lag == 0 {
		c.Lag = c.Period
	}
	if c.Bars < 2 || c.Bars > 100 || c.Lag < 0 || c.Lag > c.Period*10 {
		return errors.New("invalid bars or lag")
	}
	return nil
}

func absoluteClean(path string) bool {
	return filepath.IsAbs(path) && path == filepath.Clean(path) && path != string(filepath.Separator)
}

func parseOrigin(raw string) (*url.URL, bool, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") ||
		u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawFragment != "" ||
		(u.Scheme != "http" && u.Scheme != "https") {
		return nil, false, errors.New("invalid node origin")
	}
	ip, _ := netip.ParseAddr(u.Hostname())
	loopback := ip.IsLoopback()
	if u.Scheme == "http" && !loopback {
		return nil, false, errors.New("remote nodes require HTTPS")
	}
	u.Path = ""
	return u, loopback, nil
}
