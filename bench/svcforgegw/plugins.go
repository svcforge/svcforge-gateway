package main

import (
	"github.com/gofiber/fiber/v2"
	"github.com/svcforge/service-forge/core/config"
	"github.com/svcforge/svcforge-gateway/gateway/plugin"
)

// syntheticPluginName is a pass-through plugin that reads one request header
// and calls the next handler: the smallest plugin a user could write, so N of
// them measure what the plugin chain itself costs per request.
const syntheticPluginName = "bench_passthrough"

func registerSyntheticPlugin() {
	plugin.MustRegister(syntheticPluginName, func(plugin.BuildContext) (plugin.Plugin, error) {
		return plugin.Plugin{Handler: func(c *fiber.Ctx) error {
			if len(c.Request().Header.Peek("X-Bench-Reject")) != 0 {
				return fiber.ErrForbidden
			}
			return c.Next()
		}}, nil
	})
}

func syntheticPlugins(n int) []config.GatewayPluginConfig {
	specs := make([]config.GatewayPluginConfig, n)
	for i := range specs {
		specs[i] = config.GatewayPluginConfig{Name: syntheticPluginName}
	}
	return specs
}

func corePlugins() []config.GatewayPluginConfig {
	return []config.GatewayPluginConfig{
		{Name: "recovery"},
		{Name: "access_log", Config: map[string]any{"skip_paths": []any{}}},
		{Name: "rate_limit", Config: map[string]any{"max": 1 << 30, "window": "1m"}},
		{Name: "api_key", Config: map[string]any{"keys": []any{"bench-key"}}},
		{Name: "metrics"},
	}
}
