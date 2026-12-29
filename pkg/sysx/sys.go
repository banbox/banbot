package sysx

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"

	"io"
	"net/http"
	httppprof "net/http/pprof"
	"os"
	"os/exec"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"

	"github.com/felixge/fgprof"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// isDocker and systemLanguage probe the host once: both are facts of the environment that cannot change
// while the process runs.
var (
	isDocker       = sync.OnceValue(func() bool { return detectDocker() == 1 })
	systemLanguage = sync.OnceValue(func() string { return normalizeLanguageCode(detectLangCode()) })
)

func IsDocker() bool { return isDocker() }

func detectDocker() int {
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return 1
	}
	file, err := os.Open("/proc/1/cgroup")
	if err != nil {
		return -1
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), "docker") {
			return 1
		}
	}
	return -1
}

// IntToBytes convert uint32 to [4]byte
func IntToBytes(n uint32) ([]byte, error) {
	buf := new(bytes.Buffer)
	err := binary.Write(buf, binary.LittleEndian, n)
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

/*
GetSystemLanguage returns the current system language code.
Possible return values (ISO 639-1 with optional ISO 3166-1 country code):
- en-US: English
- zh-CN: Chinese (Simplified)
...
*/
func GetSystemLanguage() string {
	return systemLanguage()
}

func detectLangCode() string {
	if lang := os.Getenv("LANG"); lang != "" {
		return lang
	}
	switch runtime.GOOS {
	case "windows":
		cmd := exec.Command("powershell", "-Command", "Get-Culture | select -exp Name")
		output, err := cmd.Output()
		if err == nil {
			lang := strings.TrimSpace(string(output))
			return strings.Replace(strings.ToLower(lang), "_", "-", -1)
		}
	case "darwin":
		if lang := appleLanguage(); lang != "" {
			return lang
		}
	case "linux":
		// 尝试从环境变量获取
		for _, envVar := range []string{"LANGUAGE", "LC_ALL", "LC_MESSAGES"} {
			if lang := os.Getenv(envVar); lang != "" {
				// 提取语言代码部分
				parts := strings.Split(lang, ".")
				if len(parts) > 0 {
					return strings.Replace(strings.ToLower(parts[0]), "_", "-", -1)
				}
			}
		}
	}

	return "en-US"
}

// appleLanguage returns the first macOS UI language, lower-cased, or "" elsewhere or when it cannot be read.
func appleLanguage() string {
	if runtime.GOOS != "darwin" {
		return ""
	}
	output, err := exec.Command("defaults", "read", ".GlobalPreferences", "AppleLanguages").Output()
	if err != nil {
		return ""
	}
	// 解析输出的第一个语言
	lines := strings.Split(string(output), "\n")
	if len(lines) <= 1 {
		return ""
	}
	// 提取第一个语言代码
	lang := strings.Trim(lines[1], " \t(\")")
	return strings.Replace(strings.ToLower(lang), "_", "-", -1)
}

// PrefersChinese reports whether the user reads Chinese: LC_ALL or LC_MESSAGES decide when they name a
// locale; otherwise a Chinese LANG or a Chinese macOS UI language does (terminals often export an English LANG
// on a Chinese system).
func PrefersChinese() bool { return prefersChinese(os.Getenv, appleLanguage) }

func prefersChinese(getenv func(string) string, appleLang func() string) bool {
	chinese := func(code string) bool { return strings.HasPrefix(strings.ToLower(code), "zh") }
	for _, key := range []string{"LC_ALL", "LC_MESSAGES"} {
		value := getenv(key)
		name, _, _ := strings.Cut(value, ".")
		if value != "" && name != "C" && name != "POSIX" {
			return chinese(value)
		}
	}
	return chinese(getenv("LANG")) || chinese(appleLang())
}

func normalizeLanguageCode(code string) string {
	// 处理形如 "zh_CN.UTF-8" 的格式
	code = strings.Split(code, ".")[0]
	code = strings.Replace(code, "_", "-", -1)

	// 标准化语言代码
	switch strings.ToLower(code) {
	case "zh-cn", "zh-hans", "zh-hans-cn":
		return "zh-CN"
	case "zh-tw", "zh-hant", "zh-hant-tw":
		return "zh-TW"
	case "zh-hk", "zh-hant-hk":
		return "zh-HK"
	case "en", "en-us":
		return "en-US"
	case "en-gb":
		return "en-GB"
	case "ja", "ja-jp":
		return "ja-JP"
	case "ko", "ko-kr":
		return "ko-KR"
	case "fr", "fr-fr":
		return "fr-FR"
	case "de", "de-de":
		return "de-DE"
	case "es", "es-es":
		return "es-ES"
	case "it", "it-it":
		return "it-IT"
	case "ru", "ru-ru":
		return "ru-RU"
	case "pt-br":
		return "pt-BR"
	case "pt", "pt-pt":
		return "pt-PT"
	case "nl", "nl-nl":
		return "nl-NL"
	case "pl", "pl-pl":
		return "pl-PL"
	case "tr", "tr-tr":
		return "tr-TR"
	case "ar", "ar-sa":
		return "ar-SA"
	case "th", "th-th":
		return "th-TH"
	case "vi", "vi-vn":
		return "vi-VN"
	default:
		return "en-US" // 未知语言代码返回美式英语
	}
}

// ProfileHandler serves the pprof endpoints and the fgprof wall-clock profile on a private mux, so the profile
// servers do not depend on (or write to) http.DefaultServeMux.
func ProfileHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", httppprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", httppprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", httppprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", httppprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", httppprof.Trace)
	mux.Handle("/debug/fgprof", fgprof.Handler())
	return mux
}

// StartCpuProfileScoped starts CPU profiling and returns an idempotent cleanup
// callback; the caller registers it with its Runtime's shutdown hooks.
func StartCpuProfileScoped(path string, port int) (func(), *errs.Error) {
	if _, err_ := os.Stat(path); err_ == nil {
		err_ = os.Remove(path)
		if err_ != nil {
			return nil, errs.New(errs.CodeIOWriteFail, err_)
		}
	}
	f, err_ := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err_ != nil {
		return nil, errs.New(errs.CodeIOWriteFail, err_)
	}
	if err_ = pprof.StartCPUProfile(f); err_ != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, errs.New(errs.CodeRunTime, err_)
	}
	server := &http.Server{Addr: fmt.Sprintf(":%d", port), Handler: ProfileHandler()}
	goroutine.Detached("sysx.StartCpuProfileScoped", func() {
		log.Info("cpu profile http started", zap.Int("port", port))
		serveErr := server.ListenAndServe()
		if serveErr != nil && serveErr != http.ErrServerClosed {
			log.Warn("serve fgprof fail", zap.Int("port", port), zap.Error(serveErr))
		}
	})
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			pprof.StopCPUProfile()
			_ = server.Close()
			if closeErr := f.Close(); closeErr != nil {
				log.Error("save cpu.profile fail", zap.Error(closeErr))
			}
		})
	}
	return cleanup, nil
}

func ReadScanner(out io.ReadCloser) *bufio.Scanner {
	scanner := bufio.NewScanner(out)
	buf := make([]byte, 1024*1024)
	scanner.Buffer(buf, 1024*1024)
	return scanner
}

// EncryptData encrypts data using AES-GCM with the provided key
// Key should be 16, 24 or 32 bytes for AES-128, AES-192 or AES-256
func EncryptData(data []byte, keyStr string) ([]byte, error) {
	key, _ := hex.DecodeString(keyStr)
	// Create AES cipher
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	// Create GCM mode
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Generate nonce
	nonce := make([]byte, gcm.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("failed to generate nonce: %w", err)
	}

	// Encrypt data
	ciphertext := gcm.Seal(nonce, nonce, data, nil)
	return ciphertext, nil
}

// DecryptData decrypts data using AES-GCM with the provided key
// Key should be 16, 24 or 32 bytes for AES-128, AES-192 or AES-256
func DecryptData(data []byte, keyStr string) ([]byte, error) {
	key, _ := hex.DecodeString(keyStr)
	// Create AES cipher
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("failed to create cipher: %w", err)
	}

	// Create GCM mode
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCM: %w", err)
	}

	// Extract nonce and ciphertext
	nonceSize := gcm.NonceSize()
	if len(data) < nonceSize {
		return nil, fmt.Errorf("ciphertext too short")
	}

	nonce, ciphertext := data[:nonceSize], data[nonceSize:]

	// Decrypt data
	plaintext, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt: %w", err)
	}

	return plaintext, nil
}
