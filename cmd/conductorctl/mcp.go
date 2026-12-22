package main

import (
	"context"

	"github.com/ChinmayNoob/conductor/pkg/mcpserver"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// mcp serves the Model Context Protocol to the program that started it.
func (a *cli) mcp(ctx context.Context) error {
	s, err := mcpserver.New(ctx, a.c, version)
	if err != nil {
		return err
	}
	return s.Run(ctx, &mcp.StdioTransport{})
}
