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
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) btOrderLifecycle(ctx context.Context, args btLifecycleIn) (btLifecycleOut, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	queries, conn, err := s.Conn()
	if err != nil {
		return btLifecycleOut{}, err
	}
	task, taskErr := getBacktestTask(ctx, queries, args.TaskID)
	conn.Close()
	if taskErr != nil {
		return btLifecycleOut{}, taskErr
	}
	if task.Status != ormu.BtStatusDone {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	dirs, pathErr := s.taskReportDirs(task)
	if pathErr != nil {
		return btLifecycleOut{}, pathErr
	}
	if args.Result >= len(dirs) {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	rootDir, pathErr := filepath.Abs(s.BacktestDir())
	if pathErr != nil {
		return btLifecycleOut{}, pathErr
	}
	relative, pathErr := filepath.Rel(rootDir, dirs[args.Result])
	if pathErr != nil {
		return btLifecycleOut{}, pathErr
	}
	root, openErr := os.OpenRoot(rootDir)
	if os.IsNotExist(openErr) {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	if openErr != nil {
		return btLifecycleOut{}, openErr
	}
	defer root.Close()
	path := filepath.Join(relative, opt.BacktestLifecycleFile)
	info, statErr := root.Stat(path)
	if os.IsNotExist(statErr) {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	if statErr != nil {
		return btLifecycleOut{}, statErr
	}
	if !info.Mode().IsRegular() {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	detail, statErr := root.Stat(filepath.Join(relative, "detail.json"))
	if os.IsNotExist(statErr) {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	if statErr != nil {
		return btLifecycleOut{}, statErr
	}
	if !detail.Mode().IsRegular() || info.ModTime().Before(detail.ModTime()) {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	file, openErr := root.Open(path)
	if os.IsNotExist(openErr) {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	if openErr != nil {
		return btLifecycleOut{}, openErr
	}
	defer file.Close()

	const maxEvents = 128
	var events []opt.BacktestLifecycleEvent
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return btLifecycleOut{}, fiber.ErrServiceUnavailable
		}
		var event opt.BacktestLifecycleEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return btLifecycleOut{}, err
		}
		if event.OrderID != args.OrderID {
			continue
		}
		if len(events) == maxEvents {
			return btLifecycleOut{Events: events, Truncated: true}, nil
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		return btLifecycleOut{}, err
	}
	if len(events) == 0 {
		return btLifecycleOut{}, fiber.ErrNotFound
	}
	return btLifecycleOut{Events: events}, nil
}
