package dev

import (
	"errors"
	"strconv"

	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) getDownloadTask(c *fiber.Ctx) error {
	id, err := strconv.ParseInt(c.Query("id"), 10, 64)
	if err != nil || id <= 0 {
		return fiber.NewError(fiber.StatusBadRequest, "invalid download task ID")
	}
	task, err := s.mcpTask(c.UserContext(), id, &mcp.Source{}, false)
	if err != nil {
		var toolErr *mcp.ToolError
		if errors.As(err, &toolErr) && toolErr.Stage == "lookup" {
			return fiber.ErrNotFound
		}
		return err
	}
	if task.Mode != mcpDownloadMode {
		return fiber.ErrNotFound
	}
	return c.JSON(fiber.Map{"data": fiber.Map{
		"id": task.ID, "status": task.Status, "progress": task.Progress,
		"pairs": task.Pairs, "periods": task.Periods,
		"createAt": task.CreateAt, "startAt": task.StartAt, "stopAt": task.StopAt,
	}})
}
