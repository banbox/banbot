package storage

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	qdbVersion    = "9.3.2"
	qdbInstallDir = "/opt/questdb" // linux default
)

// qdbUserDir returns a user-writable install directory as fallback.
func qdbUserDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "questdb")
}

// qdbInstallPath returns a writable install directory for QuestDB.
// Prefers /opt/questdb; falls back to ~/.local/share/questdb if not writable.
func qdbInstallPath() string {
	if runtime.GOOS == "windows" {
		home, _ := os.UserHomeDir()
		return filepath.Join(home, "questdb")
	}
	// Try creating /opt/questdb to test write permission.
	if err := os.MkdirAll(qdbInstallDir, 0755); err == nil {
		return qdbInstallDir
	}
	return qdbUserDir()
}

// startLocalQuestDB starts the QuestDB that is already installed on this machine and waits for its PGWire port.
// It never downloads or installs anything: a missing install is core.ErrStorageBackendMissing, which names the
// explicit step (`bot tool install-questdb`) that provides it. Only a loopback database host reaches this code.
func startLocalQuestDB(dbCfg *config.DatabaseConfig, port uint16, runDataDir string) *errs.Error {
	if runDataDir == "" {
		return errs.NewMsg(core.ErrBadConfig, "a data directory (--datadir or BanDataDir) is required to start the local QuestDB")
	}
	bin, dataDir := qdbPaths(runDataDir)
	if bin == "" {
		return BackendMissingError(port)
	}
	return startAndWait(bin, dataDir, port, dbCfg)
}

// BackendMissingError is the typed error of a local QuestDB that is neither running on port nor installed.
func BackendMissingError(port uint16) *errs.Error {
	return errs.NewMsg(core.ErrStorageBackendMissing,
		"QuestDB is not running on 127.0.0.1:%d and is not installed on this machine; banbot never installs software by itself. "+
			"Install it explicitly with `bot tool install-questdb` (needs network access), or install QuestDB yourself, "+
			"or point database.url at a running server, or set database.db_type: timescale and run TimescaleDB", port)
}

// qdbPaths returns the QuestDB binary path (empty when QuestDB is not installed) and the data directory below
// runDataDir, which does not depend on whether QuestDB is installed.
func qdbPaths(runDataDir string) (bin string, dataDir string) {
	dataDir = filepath.Join(runDataDir, "qdbdata")
	bin = qdbBinPath()
	return bin, dataDir
}

// qdbBinPath finds the installed QuestDB launcher of this OS, or "" when there is none.
func qdbBinPath() string {
	switch runtime.GOOS {
	case "darwin":
		// Homebrew
		if p, err := exec.LookPath("questdb"); err == nil {
			return p
		}
		// Check user dir fallback.
		sh := filepath.Join(qdbUserDir(), "bin", "questdb.sh")
		if _, err := os.Stat(sh); err == nil {
			return sh
		}
	case "linux":
		// Check standard install location.
		for _, dir := range []string{qdbInstallDir, qdbUserDir()} {
			sh := filepath.Join(dir, "bin", "questdb.sh")
			if _, err := os.Stat(sh); err == nil {
				return sh
			}
		}
	case "windows":
		home, _ := os.UserHomeDir()
		exe := filepath.Join(home, "questdb", "bin", "questdb.exe")
		if _, err := os.Stat(exe); err == nil {
			return exe
		}
	}
	return ""
}

// startAndWait starts QuestDB and waits for the PGWire port to become reachable.
func startAndWait(bin, dataDir string, port uint16, dbCfg *config.DatabaseConfig) *errs.Error {
	log.Info("starting QuestDB ...", zap.String("bin", bin), zap.String("dataDir", dataDir))
	if err := waitForPortReady(port, 250*time.Millisecond); err == nil {
		log.Info("QuestDB already reachable, skip start", zap.Uint16("port", port))
		return nil
	}
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return errs.NewMsg(core.ErrDbConnFail, "mkdir dataDir %s: %v", dataDir, err)
	}
	if err := applyQdbMemConfig(dataDir, dbCfg); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		// On Windows, "questdb.exe start" installs a service requiring Administrator.
		// Run interactively as a background process instead; it uses cwd as root dir.
		cmd := exec.Command(bin)
		cmd.Dir = dataDir
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			return errs.NewMsg(core.ErrDbConnFail, "failed to start QuestDB: %v", err)
		}
	} else {
		cmd := exec.Command(bin, "start", "-d", dataDir)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		if err := cmd.Run(); err != nil {
			if readyErr := waitForPortReady(port, 5*time.Second); readyErr == nil {
				log.Info("QuestDB became reachable after start warning, continue", zap.Error(err))
				return nil
			}
			return errs.NewMsg(core.ErrDbConnFail, "failed to start QuestDB: %v", err)
		}
	}
	return waitForPort(port)
}

const (
	qdbMemPctDefault   = 0.3
	qdbMaxMemMBDefault = 16384
	qdbMinMemMB        = 500
)

// applyQdbMemConfig detects system memory and writes QuestDB server.conf with
// appropriate JVM heap and O3 column memory settings.
func applyQdbMemConfig(dataDir string, dbCfg *config.DatabaseConfig) *errs.Error {
	totalMB := sysTotalMemMB()
	if totalMB <= 0 {
		log.Warn("cannot detect system memory, skip QuestDB memory tuning")
		return nil
	}
	memPct := qdbMemPctDefault
	maxMemMB := qdbMaxMemMBDefault
	if dbCfg != nil {
		if dbCfg.QdbMemPct > 0 && dbCfg.QdbMemPct <= 1 {
			memPct = dbCfg.QdbMemPct
		}
		if dbCfg.QdbMaxMemMB > 0 {
			maxMemMB = dbCfg.QdbMaxMemMB
		}
	}
	allocMB := int(float64(totalMB) * memPct)
	if allocMB < qdbMinMemMB {
		allocMB = qdbMinMemMB
	}
	if allocMB > maxMemMB {
		allocMB = maxMemMB
	}
	// JVM heap = 1/3 of allocated memory (rest for off-heap / OS page cache)
	heapMB := allocMB / 3
	if heapMB < 128 {
		heapMB = 128
	}
	// O3 column memory size: scale down on small machines
	o3ColMem := "8M"
	if totalMB <= 4096 {
		o3ColMem = "1M"
	} else if totalMB <= 8192 {
		o3ColMem = "4M"
	}
	// Worker count: limit on small machines
	workers := runtime.NumCPU()
	if workers > 4 && totalMB <= 4096 {
		workers = 2
	}

	confDir := filepath.Join(dataDir, "conf")
	if err := os.MkdirAll(confDir, 0755); err != nil {
		return errs.NewMsg(core.ErrDbConnFail, "mkdir conf %s: %v", confDir, err)
	}
	confPath := filepath.Join(confDir, "server.conf")
	// Read existing config, update only managed keys
	managed := map[string]string{
		"cairo.o3.column.memory.size": o3ColMem,
		"shared.worker.count":         strconv.Itoa(workers),
	}
	existing := readConfFile(confPath)
	for k, v := range managed {
		existing[k] = v
	}
	if err := writeConfFile(confPath, existing); err != nil {
		return errs.NewMsg(core.ErrDbConnFail, "write server.conf: %v", err)
	}
	// Set JVM heap via environment variable
	javaOpts := fmt.Sprintf("-Xms%dm -Xmx%dm", heapMB, heapMB)
	os.Setenv("QDB_JAVA_OPTS", javaOpts)
	log.Info("QuestDB memory config applied",
		zap.Int("totalMB", totalMB), zap.Int("allocMB", allocMB),
		zap.Int("heapMB", heapMB), zap.String("o3ColMem", o3ColMem),
		zap.Int("workers", workers))
	return nil
}

// sysTotalMemMB returns total physical memory in MB. Returns 0 on failure.
func sysTotalMemMB() int {
	switch runtime.GOOS {
	case "linux":
		data, err := os.ReadFile("/proc/meminfo")
		if err != nil {
			return 0
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					kb, _ := strconv.Atoi(fields[1])
					return kb / 1024
				}
			}
		}
	case "darwin":
		out, err := exec.Command("sysctl", "-n", "hw.memsize").Output()
		if err != nil {
			return 0
		}
		b, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
		return int(b / 1024 / 1024)
	case "windows":
		out, err := exec.Command("wmic", "ComputerSystem", "get", "TotalPhysicalMemory").Output()
		if err != nil {
			return 0
		}
		for _, line := range strings.Split(string(out), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "Total") {
				continue
			}
			b, _ := strconv.ParseInt(line, 10, 64)
			if b > 0 {
				return int(b / 1024 / 1024)
			}
		}
	}
	return 0
}

// readConfFile reads a QuestDB server.conf into a key=value map.
func readConfFile(path string) map[string]string {
	result := make(map[string]string)
	f, err := os.Open(path)
	if err != nil {
		return result
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if idx := strings.IndexByte(line, '='); idx > 0 {
			result[strings.TrimSpace(line[:idx])] = strings.TrimSpace(line[idx+1:])
		}
	}
	return result
}

// writeConfFile writes a key=value map to a QuestDB server.conf file.
func writeConfFile(path string, kv map[string]string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	for k, v := range kv {
		fmt.Fprintf(w, "%s=%s\n", k, v)
	}
	return w.Flush()
}

// waitForPort polls the PGWire port until it is reachable or timeout.
func waitForPort(port uint16) *errs.Error {
	log.Info("waiting for QuestDB to be ready ...", zap.String("addr", fmt.Sprintf("127.0.0.1:%d", port)))
	return waitForPortReady(port, 30*time.Second)
}

func waitForPortReady(port uint16, timeout time.Duration) *errs.Error {
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = conn.Close()
			log.Info("QuestDB is ready")
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return errs.NewMsg(core.ErrDbConnFail, "QuestDB did not become ready within %s on %s", timeout, addr)
}
