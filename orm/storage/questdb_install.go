package storage

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/schollz/progressbar/v3"
	"go.uber.org/zap"
)

// InstallOptions are the inputs of InstallQuestDB. The zero value installs the pinned release for this platform.
type InstallOptions struct {
	// NetOff refuses the installation before any request is made (the `--net-off` switch).
	NetOff bool
	// Client downloads the release; nil uses the banexg client that honours the global proxy.
	Client *http.Client
	// URL replaces the release download URL (tests, mirrors); a set URL always installs the tarball and never uses brew.
	URL string
	// Dir replaces the install directory (tests); empty chooses /opt/questdb or ~/.local/share/questdb.
	Dir string
}

// InstallResult describes what InstallQuestDB did.
type InstallResult struct {
	Version          string `json:"version"`
	Dir              string `json:"dir"`
	Method           string `json:"method"` // "tarball", "brew" or "existing"
	AlreadyInstalled bool   `json:"already_installed"`
}

// InstallQuestDB is the only code path of banbot that installs QuestDB. It runs from the explicit command
// `bot tool install-questdb` and never from opening a storage, so an unattended command (trade, hub, backtest,
// spider, servers) cannot download software. With NetOff it fails with errs.CodeNetDisable before any request.
func InstallQuestDB(ctx context.Context, opts InstallOptions) (*InstallResult, *errs.Error) {
	if bin := installedQdbBin(opts.Dir); bin != "" {
		return &InstallResult{Version: qdbVersion, Dir: filepath.Dir(filepath.Dir(bin)), Method: "existing", AlreadyInstalled: true}, nil
	}
	if opts.NetOff {
		return nil, errs.NewMsg(errs.CodeNetDisable, "installing QuestDB needs the network, but --net-off is set: install QuestDB yourself, or rerun `bot tool install-questdb` without --net-off")
	}
	platform := runtime.GOOS
	if opts.URL == "" && opts.Dir == "" && platform == "darwin" {
		if _, err := exec.LookPath("brew"); err == nil {
			if err := installQdbBrew(); err != nil {
				return nil, err
			}
			return &InstallResult{Version: qdbVersion, Dir: "brew", Method: "brew"}, nil
		}
	}
	switch platform {
	case "darwin", "linux", "windows":
	default:
		return nil, errs.NewMsg(core.ErrDbConnFail, "unsupported OS for installing QuestDB: %s", platform)
	}
	dir := opts.Dir
	if dir == "" {
		dir = qdbInstallPath()
	}
	if err := installQdbBinary(ctx, platform, dir, opts); err != nil {
		return nil, err
	}
	return &InstallResult{Version: qdbVersion, Dir: dir, Method: "tarball"}, nil
}

// installedQdbBin is the QuestDB launcher found on this machine ("" when none): in dir when set, else in the
// standard locations (qdbPaths).
func installedQdbBin(dir string) string {
	if dir != "" {
		for _, name := range []string{"questdb.sh", "questdb.exe"} {
			p := filepath.Join(dir, "bin", name)
			if _, err := os.Stat(p); err == nil {
				return p
			}
		}
		return ""
	}
	bin, _ := qdbPaths("")
	return bin
}

// installQdbBrew installs QuestDB through Homebrew (macOS).
func installQdbBrew() *errs.Error {
	log.Info("installing QuestDB via Homebrew ...")
	cmd := exec.Command("brew", "install", "questdb")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return errs.NewMsg(core.ErrDbConnFail, "brew install questdb failed: %v", err)
	}
	return nil
}

// qdbAssetName is the release tarball of a platform.
func qdbAssetName(platform, arch string) string {
	switch {
	case platform == "linux" && arch == "amd64":
		return fmt.Sprintf("questdb-%s-rt-linux-x86-64.tar.gz", qdbVersion)
	case platform == "windows" && arch == "amd64":
		return fmt.Sprintf("questdb-%s-rt-windows-x86-64.tar.gz", qdbVersion)
	default:
		// No official macOS or ARM binary with an embedded JRE: the no-jre variant needs a local Java 17.
		return fmt.Sprintf("questdb-%s-no-jre-bin.tar.gz", qdbVersion)
	}
}

// installQdbBinary downloads the release tarball of the platform and extracts it into dir.
func installQdbBinary(ctx context.Context, platform, dir string, opts InstallOptions) *errs.Error {
	downUrl := opts.URL
	if downUrl == "" {
		downUrl = fmt.Sprintf("https://github.com/questdb/questdb/releases/download/%s/%s", qdbVersion, qdbAssetName(platform, runtime.GOARCH))
	}
	client := opts.Client
	if client == nil {
		client = banexg.NewHttpClient()
		client.Timeout = 300 * time.Second
	}
	proxyUrl := banexg.GetProxy()
	log.Info("downloading QuestDB ...", zap.String("url", downUrl), zap.String("proxy", proxyUrl))
	req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, downUrl, nil)
	if reqErr != nil {
		return errs.NewMsg(core.ErrBadConfig, "bad QuestDB download URL: %v", reqErr)
	}
	resp, err_ := client.Do(req)
	if err_ != nil {
		if proxyUrl == "" {
			return errs.NewMsg(core.ErrNetConnect,
				"failed to download QuestDB: %v\nSet the HTTPS_PROXY environment variable or install QuestDB manually", err_)
		}
		return errs.NewMsg(core.ErrNetConnect, "failed to download QuestDB (proxy=%s): %v", proxyUrl, err_)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return errs.NewMsg(core.ErrNetConnect, "failed to download QuestDB: HTTP %d", resp.StatusCode)
	}
	bar := progressbar.DefaultBytes(resp.ContentLength, "downloading QuestDB")
	if err := extractTarGz(io.TeeReader(resp.Body, bar), dir); err != nil {
		return err
	}
	_ = bar.Close()
	log.Info("QuestDB installed", zap.String("dir", dir))
	return nil
}

// extractTarGz extracts a .tar.gz stream into destDir, stripping the
// top-level directory from the archive (e.g. questdb-9.3.2-rt-linux-x86-64/).
func extractTarGz(r io.Reader, destDir string) *errs.Error {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return errs.NewMsg(core.ErrDbConnFail, "gzip open: %v", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	prefix := "" // will be set from the first entry
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return errs.NewMsg(core.ErrDbConnFail, "tar read: %v", err)
		}

		// Determine and strip the top-level directory prefix.
		if prefix == "" {
			parts := strings.SplitN(hdr.Name, "/", 2)
			if len(parts) > 1 {
				prefix = parts[0] + "/"
			}
		}
		relPath := strings.TrimPrefix(hdr.Name, prefix)
		if relPath == "" || relPath == "." {
			continue
		}
		// an entry such as "../x" or an absolute path must not write outside destDir
		if !filepath.IsLocal(filepath.FromSlash(relPath)) {
			return errs.NewMsg(core.ErrDbConnFail, "unsafe path in archive: %q", hdr.Name)
		}
		target := filepath.Join(destDir, filepath.FromSlash(relPath))

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0755); err != nil {
				return errs.NewMsg(core.ErrDbConnFail, "mkdir %s: %v", target, err)
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
				return errs.NewMsg(core.ErrDbConnFail, "mkdir %s: %v", filepath.Dir(target), err)
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(hdr.Mode))
			if err != nil {
				return errs.NewMsg(core.ErrDbConnFail, "create %s: %v", target, err)
			}
			if _, err := io.Copy(f, tr); err != nil {
				f.Close()
				return errs.NewMsg(core.ErrDbConnFail, "write %s: %v", target, err)
			}
			f.Close()
		}
	}
	return nil
}
