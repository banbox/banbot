package ormtest

import (
	"context"
	"time"
)

type TransferShortWriter struct{}

func (TransferShortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

type TransferContextCall struct {
	Name     string
	Ctx      context.Context
	Err      error
	Deadline time.Time
}
