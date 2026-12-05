package dev

import (
	"net/url"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"
)

func sameOriginDevRequest(c *fiber.Ctx) bool {
	header := &c.Request().Header
	fetchSite := header.PeekAll("Sec-Fetch-Site")
	if len(fetchSite) > 1 {
		return false
	}
	if len(fetchSite) == 1 && string(fetchSite[0]) != "same-origin" && string(fetchSite[0]) != "none" {
		return false
	}
	scheme := "http"
	if c.Context().IsTLS() {
		scheme = "https"
	}
	host := string(header.Host())
	target, err := url.Parse(scheme + "://" + host)
	if err != nil || target.User != nil || target.Host != host || target.Hostname() == "" {
		return false
	}
	port := devOriginPort(target)
	if port == 0 {
		return false
	}
	for _, name := range []string{fiber.HeaderOrigin, fiber.HeaderReferer} {
		values := header.PeekAll(name)
		if len(values) == 0 {
			continue
		}
		if len(values) != 1 {
			return false
		}
		value := string(values[0])
		u, err := url.Parse(value)
		if err != nil || u.User != nil || u.Hostname() == "" || u.Scheme != scheme ||
			strings.ContainsAny(value, "#\\") ||
			(name == fiber.HeaderOrigin && (u.Path != "" || strings.Contains(value, "?"))) {
			return false
		}
		if !strings.EqualFold(u.Hostname(), target.Hostname()) || devOriginPort(u) != port {
			return false
		}
	}
	return true
}

func devOriginPort(u *url.URL) int {
	if port := u.Port(); port != "" {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			return 0
		}
		return int(value)
	}
	if strings.HasSuffix(u.Host, ":") {
		return 0
	}
	if u.Scheme == "https" {
		return 443
	}
	return 80
}

func devSameOrigin(c *fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	if !sameOriginDevRequest(c) {
		return fiber.ErrForbidden
	}
	return c.Next()
}

func devCancellationRequest(c *fiber.Ctx) error {
	if !c.Is("json") {
		return fiber.NewError(fiber.StatusUnsupportedMediaType, "expected application/json")
	}
	return c.Next()
}
