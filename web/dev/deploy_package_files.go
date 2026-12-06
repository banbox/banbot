package dev

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"runtime"
	"strings"
	"text/template"
	"time"

	"github.com/banbox/banbot/core"
)

const packageRoot = "banbot-live"

type packageEntry struct {
	name string // relative to packageRoot, slash separated
	mode fs.FileMode
	data []byte
	src  string // file path streamed into the archive instead of data
}

type packageZipInput struct {
	Req        packageRequest
	Binary     string
	BinaryName string
	Generated  *packageConfigResult
	Built      time.Time
}

type packageManifestFile struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type packageManifest struct {
	Name      string                `json:"name"`
	Version   string                `json:"version"`
	BuiltAt   string                `json:"built_at"`
	OS        string                `json:"os"`
	Arch      string                `json:"arch"`
	GoVersion string                `json:"go_version"`
	Files     []packageManifestFile `json:"files"`
}

// packageZipName validates a fixed in-package name (zip-slip guard) and
// returns the full archive path below the single top-level directory.
func packageZipName(name string) (string, error) {
	clean := path.Clean(name)
	if name == "" || clean != name || path.IsAbs(name) || strings.Contains(name, "\\") ||
		clean == ".." || strings.HasPrefix(clean, "../") || strings.Contains(clean, "\x00") {
		return "", fmt.Errorf("unsafe package entry name %q", name)
	}
	return packageRoot + "/" + name, nil
}

func crlf(text string) []byte {
	return []byte(strings.ReplaceAll(strings.ReplaceAll(text, "\r\n", "\n"), "\n", "\r\n"))
}

type packageDoc struct {
	Version        string
	OS             string
	Arch           string
	Windows        bool
	Port           int
	Address        string
	Username       string
	Role           string
	Accounts       []string
	IncludeSecrets bool
	HasLocal       bool
	Turnstile      bool
	Pow            bool
	TurnstileEnv   bool
	EnvVars        []packageEnvVar
	BuiltAt        string
	EnvFile        string
	Start          string
	Exe            string
}

func renderPackageText(name, text string, doc packageDoc) ([]byte, error) {
	tpl, err := template.New(name).Parse(strings.ReplaceAll(text, "¬", "`"))
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := tpl.Execute(&buf, doc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func packageEnvExample(doc packageDoc) []byte {
	var b strings.Builder
	if doc.Windows {
		b.WriteString("rem Copy this file to env.bat (same folder). start.bat loads it before starting banbot.\n")
		b.WriteString("rem Fill in the values, keep the file private (NTFS permissions: only the service account and administrators).\n")
		b.WriteString("rem Do not put double quotes inside values.\n\n")
		for _, v := range doc.EnvVars {
			fmt.Fprintf(&b, "rem %s\nset \"%s=\"\n", v.Desc, v.Name)
		}
		return crlf(b.String())
	}
	b.WriteString("# Copy this file to banbot.env (chmod 600). start.sh loads it before starting banbot.\n")
	b.WriteString("# Format: NAME='value' (single quotes recommended; no export keyword needed).\n\n")
	for _, v := range doc.EnvVars {
		fmt.Fprintf(&b, "# %s\n%s=''\n", v.Desc, v.Name)
	}
	return []byte(b.String())
}

func packageEntries(in packageZipInput) ([]packageEntry, error) {
	req, gen := in.Req, in.Generated
	doc := packageDoc{
		Version: core.Version, OS: req.OS, Arch: req.Arch, Windows: req.OS == "windows", Port: req.Port,
		Address: gen.Address, Username: req.Username, Role: req.Role, Accounts: gen.Accounts,
		IncludeSecrets: req.IncludeSecrets, HasLocal: gen.Local != nil, Turnstile: req.Turnstile != nil, Pow: req.Captcha == "pow",
		TurnstileEnv: req.Turnstile != nil && req.Turnstile.SecretKey == "", EnvVars: gen.EnvVars,
		BuiltAt: in.Built.UTC().Format(time.RFC3339), Exe: in.BinaryName,
	}
	entries := []packageEntry{
		{name: in.BinaryName, mode: 0o755, src: in.Binary},
		{name: "config.yml", mode: 0o600, data: gen.Config},
		{name: "data/", mode: 0o755 | fs.ModeDir},
	}
	if gen.Local != nil {
		entries = append(entries, packageEntry{name: "config.local.yml", mode: 0o600, data: gen.Local})
	}
	zh, err := renderPackageText("zh", packageReadmeZH, doc)
	if err != nil {
		return nil, err
	}
	en, err := renderPackageText("en", packageReadmeEN, doc)
	if err != nil {
		return nil, err
	}
	entries = append(entries,
		packageEntry{name: "README.zh-CN.md", mode: 0o644, data: zh},
		packageEntry{name: "README.en-US.md", mode: 0o644, data: en})
	if doc.Windows {
		ps1, err := renderPackageText("ps1", packageInstallPS1, doc)
		if err != nil {
			return nil, err
		}
		entries = append(entries,
			packageEntry{name: "start.bat", mode: 0o644, data: crlf(packageStartBat)},
			packageEntry{name: "install-service.ps1", mode: 0o644, data: crlf(string(ps1))},
			packageEntry{name: "env.bat.example", mode: 0o644, data: packageEnvExample(doc)})
	} else {
		entries = append(entries,
			packageEntry{name: "start.sh", mode: 0o755, data: []byte(packageStartSh)},
			packageEntry{name: "banbot.service", mode: 0o644, data: []byte(packageSystemdUnit)},
			packageEntry{name: "install-service.sh", mode: 0o755, data: []byte(packageInstallSh)},
			packageEntry{name: "banbot.env.example", mode: 0o644, data: packageEnvExample(doc)})
	}
	return entries, nil
}

// writePackageZip assembles the archive at dst (atomically via a .part file)
// and returns its size.
func writePackageZip(dst string, in packageZipInput) (int64, error) {
	entries, err := packageEntries(in)
	if err != nil {
		return 0, err
	}
	part := dst + ".part"
	file, err := os.OpenFile(part, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, err
	}
	closed := false
	defer func() {
		if !closed {
			file.Close()
		}
		os.Remove(part)
	}()
	zw := zip.NewWriter(file)
	var manifestFiles []packageManifestFile
	add := func(e packageEntry, data []byte) error {
		name, err := packageZipName(strings.TrimSuffix(e.name, "/"))
		if err != nil {
			return err
		}
		if e.mode.IsDir() {
			name += "/"
		}
		hdr := &zip.FileHeader{Name: name, Method: zip.Deflate, Modified: in.Built}
		hdr.SetMode(e.mode)
		if e.mode.IsDir() {
			hdr.Method = zip.Store
			_, err := zw.CreateHeader(hdr)
			return err
		}
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			return err
		}
		digest := sha256.New()
		var size int64
		if e.src != "" {
			src, err := os.Open(e.src)
			if err != nil {
				return err
			}
			defer src.Close()
			size, err = io.Copy(io.MultiWriter(w, digest), src)
			if err != nil {
				return err
			}
		} else {
			n, err := io.MultiWriter(w, digest).Write(data)
			if err != nil {
				return err
			}
			size = int64(n)
		}
		manifestFiles = append(manifestFiles, packageManifestFile{Path: e.name, Size: size, SHA256: hex.EncodeToString(digest.Sum(nil))})
		return nil
	}
	for _, e := range entries {
		if err := add(e, e.data); err != nil {
			return 0, err
		}
	}
	manifest, err := json.MarshalIndent(packageManifest{
		Name: packageRoot, Version: core.Version, BuiltAt: in.Built.UTC().Format(time.RFC3339),
		OS: in.Req.OS, Arch: in.Req.Arch, GoVersion: runtime.Version(), Files: manifestFiles,
	}, "", "  ")
	if err != nil {
		return 0, err
	}
	manifest = append(manifest, '\n')
	if err := add(packageEntry{name: "MANIFEST.json", mode: 0o644}, manifest); err != nil {
		return 0, err
	}
	var sums strings.Builder
	for _, f := range manifestFiles {
		fmt.Fprintf(&sums, "%s  %s\n", f.SHA256, f.Path)
	}
	if err := add(packageEntry{name: "SHA256SUMS", mode: 0o644}, []byte(sums.String())); err != nil {
		return 0, err
	}
	if err := zw.Close(); err != nil {
		return 0, err
	}
	if err := file.Close(); err != nil {
		return 0, err
	}
	closed = true
	if err := os.Rename(part, dst); err != nil {
		return 0, err
	}
	info, err := os.Stat(dst)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
