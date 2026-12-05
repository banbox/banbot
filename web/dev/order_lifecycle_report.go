package dev

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) getBacktestOrderLifecycle(c *fiber.Ctx) error {
	var args struct {
		TaskID  int64 `query:"task_id" validate:"gt=0"`
		OrderID int64 `query:"order_id" validate:"gt=0"`
		Result  int   `query:"result" validate:"min=0"`
	}
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(c.UserContext(), 5*time.Second)
	defer cancel()
	queries, conn, err := s.Conn()
	if err != nil {
		return err
	}
	task, taskErr := getBacktestTask(ctx, queries, args.TaskID)
	conn.Close()
	if taskErr != nil {
		return taskErr
	}
	if task.Status != ormu.BtStatusDone {
		return fiber.ErrNotFound
	}
	dirs, pathErr := s.taskReportDirs(task)
	if pathErr != nil {
		return pathErr
	}
	if args.Result >= len(dirs) {
		return fiber.ErrNotFound
	}
	rootDir, pathErr := filepath.Abs(s.BacktestDir())
	if pathErr != nil {
		return pathErr
	}
	relative, pathErr := filepath.Rel(rootDir, dirs[args.Result])
	if pathErr != nil {
		return pathErr
	}
	root, openErr := os.OpenRoot(rootDir)
	if os.IsNotExist(openErr) {
		return fiber.ErrNotFound
	}
	if openErr != nil {
		return openErr
	}
	defer root.Close()
	path := filepath.Join(relative, opt.BacktestLifecycleFile)
	info, statErr := root.Stat(path)
	if os.IsNotExist(statErr) {
		return fiber.ErrNotFound
	}
	if statErr != nil {
		return statErr
	}
	if !info.Mode().IsRegular() {
		return fiber.ErrNotFound
	}
	detail, statErr := root.Stat(filepath.Join(relative, "detail.json"))
	if os.IsNotExist(statErr) {
		return fiber.ErrNotFound
	}
	if statErr != nil {
		return statErr
	}
	if !detail.Mode().IsRegular() || info.ModTime().Before(detail.ModTime()) {
		return fiber.ErrNotFound
	}
	file, openErr := root.Open(path)
	if os.IsNotExist(openErr) {
		return fiber.ErrNotFound
	}
	if openErr != nil {
		return openErr
	}
	defer file.Close()

	const maxEvents = 128
	var events []opt.BacktestLifecycleEvent
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return fiber.ErrServiceUnavailable
		}
		var event opt.BacktestLifecycleEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return err
		}
		if event.OrderID != args.OrderID {
			continue
		}
		if len(events) == maxEvents {
			return c.JSON(fiber.Map{"events": events, "truncated": true})
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if len(events) == 0 {
		return fiber.ErrNotFound
	}
	return c.JSON(fiber.Map{"events": events, "truncated": false})
}
