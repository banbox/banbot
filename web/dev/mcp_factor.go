package dev

import "regexp"

// mcpFactorJobID is the shape of a factor research job ID.
var mcpFactorJobID = regexp.MustCompile(`^[A-Za-z0-9]{8,64}$`)
