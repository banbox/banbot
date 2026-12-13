package cliui

import (
	"fmt"

	"os/exec"
	"runtime"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func ReadInput(tips []string) (string, error) {
	for _, l := range tips {
		fmt.Println(l)
	}
	var input string
	_, err_ := fmt.Scanln(&input)
	if err_ != nil {
		return "", err_
	}
	return input, nil
}

func ReadConfirm(tips []string, ok, fail string, exitAny bool) bool {
	input, err_ := ReadInput(tips)
	if err_ != nil {
		log.Warn("read confirm fail", zap.Error(err_))
		return false
	}
	if input == ok {
		return true
	} else if input == fail {
		return false
	} else if exitAny {
		return false
	}
	tip := fmt.Sprintf("unknown, input %s/%s", ok, fail)
	for {
		input, err_ = ReadInput([]string{tip})
		if err_ != nil {
			log.Warn("read confirm fail", zap.Error(err_))
			return false
		}
		if input == ok {
			return true
		} else if input == fail {
			return false
		}
	}
}

func OpenBrowser(url string) error {
	var cmd string
	switch runtime.GOOS {
	case "windows":
		cmd = "cmd"
		return exec.Command(cmd, "/c", "start", url).Start()
	case "darwin":
		cmd = "open"
		return exec.Command(cmd, url).Start()
	case "linux":
		cmd = "xdg-open"
		return exec.Command(cmd, url).Start()
	default:
		return fmt.Errorf("unsupported platform: " + runtime.GOOS)
	}
}

func OpenBrowserDelay(url string, delayMS int) {
	timer := time.NewTimer(time.Duration(delayMS) * time.Millisecond)
	goroutine.Detached("cliui.OpenBrowserDelay", func() {
		<-timer.C
		err_ := OpenBrowser(url)
		if err_ != nil {
			log.Warn("open browser fail", zap.Error(err_))
		}
	})
}
