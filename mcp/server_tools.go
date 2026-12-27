package mcp

func defaultServerTools() []Tool {
	return []Tool{
		{
			Name:        toolRuntimeStatusGetName,
			Description: "Get the status of the gateway process and of its adapter link.",
			InputSchema: map[string]any{"type": "object", "additionalProperties": false},
		},
	}
}
