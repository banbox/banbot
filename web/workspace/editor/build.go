package editor

import (
	"context"
	"net"
	"os"
	"os/exec"
	"time"
)

// GoBuild compiles the project in dir (the one the editor edits) into outputPath for the target platform and
// returns the combined compiler output. Without a GOPROXY of its own and without a route to the
// global internet it falls back to the goproxy.cn mirror.
func GoBuild(ctx context.Context, dir, outputPath, goos, goarch string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "go", "build", "-o", outputPath)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOARCH="+goarch, "GOOS="+goos)
	if os.Getenv("GOPROXY") == "" {
		conn, err := net.DialTimeout("tcp", "google.com:443", 3*time.Second)
		if conn != nil {
			conn.Close()
		}
		if err != nil {
			cmd.Env = append(cmd.Env, "GO111MODULE=on", "GOPROXY=https://goproxy.cn,direct")
		}
	}
	return cmd.CombinedOutput()
}
