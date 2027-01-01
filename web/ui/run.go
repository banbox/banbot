package ui

import (
	"archive/zip"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const downUrlTpl = "https://github.com/banbox/banbot/releases/download/{tag}/dist.zip"

// Options decide what ServeStaticAt may do when the UI assets are missing or stale.
type Options struct {
	// Download lets ServeStaticAt fetch the assets from the release page. Only the interactive `bot web` sets it;
	// `trade` and every unattended command leave it false and serve what is installed (`tool install-ui` installs).
	Download bool
	// Client downloads the archive; nil uses http.DefaultClient (tests inject a recorder).
	Client *http.Client
	// URL replaces the release URL (tests and mirrors).
	URL string
}

func (o Options) client() *http.Client {
	if o.Client != nil {
		return o.Client
	}
	return http.DefaultClient
}

// assetState reports what the data directory holds: reDown 0 = current, 1 = missing, 2 = stale.
func assetState(uiDistDir string) (reDown int, errMsg string) {
	indexPath := filepath.Join(uiDistDir, "index.html")
	oldVer, err2 := fsx.ReadTextFile(filepath.Join(uiDistDir, "version.txt"))
	if !fsx.Exists(indexPath) {
		return 1, "$uidist/index.html not exists"
	}
	if err2 != nil || strings.TrimSpace(oldVer) != core.UIVersion {
		return 2, "uidist is too old"
	}
	return 0, ""
}

// missingAssetsError builds the typed error of an absent UI distribution that nothing may download.
func missingAssetsError(uiDistDir string) error {
	return errs.NewMsg(core.ErrIOReadFail, "Web UI assets are not installed in %s and this command never downloads them: run `bot tool install-ui` once (needs network)", uiDistDir)
}

const missingPage = `<!doctype html><meta charset="utf-8"><title>Banbot: UI assets not installed</title>
<h1>UI assets not installed</h1>
<p>Run <code>bot tool install-ui</code> (needs network; pass the same <code>--datadir</code>), then restart this server.
The API and the MCP endpoint are running.</p>
<p lang="zh-CN">界面资源未安装。请执行 <code>bot tool install-ui</code>（需要网络，<code>--datadir</code> 与本服务一致）后重启。API 与 MCP 端点正常运行。</p>
`

// ServeMissing answers UI page requests with how to install the assets. /api paths pass through.
func ServeMissing(app *fiber.App) {
	app.Use(func(c *fiber.Ctx) error {
		method := c.Method()
		if p := c.Path(); p == "/api" || strings.HasPrefix(p, "/api/") || method != fiber.MethodGet && method != fiber.MethodHead {
			return c.Next()
		}
		c.Set(fiber.HeaderContentType, fiber.MIMETextHTMLCharsetUTF8)
		return c.Status(fiber.StatusServiceUnavailable).SendString(missingPage)
	})
}

// ServeStaticAt serves UI assets from a runtime-owned data directory. Each caller passes the data directory of
// its own run. Without opts.Download nothing is fetched: stale assets are served with a warning, and missing
// assets are an error the caller may treat as "no UI".
func ServeStaticAt(app *fiber.App, dataDir, sysLang string, opts Options) error {
	uiDistDir := filepath.Join(dataDir, "uidist")
	indexPath := filepath.Join(uiDistDir, "index.html")
	verPath := filepath.Join(uiDistDir, "version.txt")
	if reDown, errMsg := assetState(uiDistDir); reDown > 0 {
		if !opts.Download {
			if reDown == 1 {
				return missingAssetsError(uiDistDir)
			}
			log.Warn("uidist is too old and is not updated by this command; run `bot tool install-ui` to update it")
		} else if err := downNewUI(errMsg, uiDistDir, verPath, dataDir, sysLang, opts); err != nil {
			if fsx.Exists(indexPath) {
				// 有旧的UI，继续使用不中断
				log.Warn("update to new uidist fail", zap.Error(err))
			} else {
				return err
			}
		}
	}
	app.Static("/", uiDistDir, fiber.Static{ModifyResponse: setCachePolicy})
	return nil
}

// setCachePolicy makes browsers revalidate every UI file except the content-hashed build output. Without it a
// browser keeps a page by heuristic freshness after `uidist` is replaced, and the stale page runs the previous
// UI version (or asks for chunks that no longer exist) against the new server.
func setCachePolicy(c *fiber.Ctx) error {
	if strings.HasPrefix(c.Path(), "/_app/immutable/") {
		c.Set(fiber.HeaderCacheControl, "public, max-age=31536000, immutable")
	} else {
		c.Set(fiber.HeaderCacheControl, "no-cache")
	}
	return nil
}

// InstallAt is the explicit installation of the UI assets (`tool install-ui`): it downloads them when they are
// missing or stale and does nothing when they are current. netOff refuses before any request.
func InstallAt(dataDir, sysLang string, netOff bool, opts Options) (installed bool, err error) {
	uiDistDir := filepath.Join(dataDir, "uidist")
	reDown, errMsg := assetState(uiDistDir)
	if reDown == 0 {
		return false, nil
	}
	if netOff {
		return false, errs.NewMsg(errs.CodeNetDisable, "installing the Web UI assets needs the network, but --net-off is set")
	}
	if err = downNewUI(errMsg, uiDistDir, filepath.Join(uiDistDir, "version.txt"), dataDir, sysLang, opts); err != nil {
		return false, err
	}
	return true, nil
}

func downNewUI(errMsg, uiDistDir, verPath, dataDir, sysLang string, opts Options) error {
	downUrl := strings.Replace(downUrlTpl, "{tag}", core.UIVersion, 1)
	if opts.URL != "" {
		downUrl = opts.URL
	} else if sysLang == "zh-CN" {
		// 对简体中文的环境，使用gitee下载，避免访问外网可能失败
		downUrl = strings.Replace(downUrl, "github", "gitee", 1)
	}
	log.Info(errMsg+", downloading", zap.String("url", downUrl))

	// 创建临时目录
	tmpDir := filepath.Join(dataDir, "tmp")
	if err := fsx.EnsureDir(tmpDir, 0755); err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	// 下载zip文件
	zipPath := filepath.Join(tmpDir, "dist.zip")
	resp, err := opts.client().Get(downUrl)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == 404 && !strings.Contains(downUrl, "github") {
			// 非github下载404，尝试从github下载
			downUrl = strings.Replace(downUrl, "gitee", "github", 1)
			log.Warn("download 404, retry from github")
			resp, err = opts.client().Get(downUrl)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("download failed with status: %s", resp.Status)
			}
		} else {
			return fmt.Errorf("download failed with status: %s", resp.Status)
		}
	}

	out, err := os.Create(zipPath)
	if err != nil {
		return err
	}
	defer out.Close()

	written, err := io.Copy(out, resp.Body)
	if err != nil {
		return err
	}
	log.Debug("downloaded ui dist", zap.Int64("size", written))

	if err = out.Sync(); err != nil {
		return err
	}
	out.Close()

	// 解压zip文件
	r, err := zip.OpenReader(zipPath)
	if err != nil {
		return err
	}
	defer r.Close()

	if len(r.File) == 0 {
		return fmt.Errorf("zip file is empty")
	}

	err = os.RemoveAll(uiDistDir)
	if err != nil {
		log.Warn("del old uidist fail", zap.Error(err))
	}
	if err = fsx.EnsureDir(uiDistDir, 0755); err != nil {
		return err
	}

	for _, f := range r.File {
		if f.FileInfo().IsDir() {
			continue
		}

		// 忽略根目录dist
		name := f.Name
		name = strings.TrimPrefix(name, "dist/")
		if name == "" || strings.Contains(name, "..") {
			continue
		}

		rc, err := f.Open()
		if err != nil {
			return err
		}

		path := filepath.Join(uiDistDir, name)
		if err := fsx.EnsureDir(filepath.Dir(path), 0755); err != nil {
			rc.Close()
			return err
		}

		dst, err := os.Create(path)
		if err != nil {
			rc.Close()
			return err
		}

		_, err = io.Copy(dst, rc)
		dst.Close()
		rc.Close()
		if err != nil {
			return err
		}
	}
	verFile, err := os.Create(verPath)
	if err != nil {
		return err
	}
	verFile.WriteString(core.UIVersion)
	verFile.Close()
	log.Info("uidist init successfully")
	return nil
}
