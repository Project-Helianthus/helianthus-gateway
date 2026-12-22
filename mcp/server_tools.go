package mcp

func defaultServerTools() []Tool {
	return []Tool{
		{
			Name:        toolRuntimeStatusGetName,
			Description: "Get runtime daemon and adapter status.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"consistency": consistencyInputProperty(),
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolSemanticSystemGetName,
			Description: "Get semantic system status snapshot (outdoor temp, water pressure, flow temp, maintenance, config).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"consistency": consistencyInputProperty(),
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolSemanticBoilerSetConfigName,
			Description: "Write a boiler configuration field (B509 BAI00). Accepts the field names of the GraphQL set_boiler_config mutation.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"field": map[string]any{"type": "string", "description": "field name (e.g. installer_phone_number, maximum_heating_flow_temperature_setpoint)"},
					"value": map[string]any{"type": "string", "description": "Value to write (string representation)"},
				},
				"required":             []string{"field", "value"},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolSemanticSnapshotName,
			Description: "Get a consistent semantic snapshot across selected semantic planes.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"planes": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "string",
							"enum": []string{"runtime_status", "zones", "dhw", "energy_totals", "boiler_status", "system", "circuits", "radio_devices", "fm5_mode", "solar", "cylinders", "schedules", "adapter_info"},
						},
					},
					"timeout_ms": map[string]any{"type": "integer", "minimum": 1},
					"allow_partial": map[string]any{
						"type": "boolean",
					},
					"consistency": consistencyInputProperty(),
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolSnapshotCaptureName,
			Description: "Capture a read snapshot for deterministic MCP reads.",
			InputSchema: map[string]any{"type": "object", "additionalProperties": false},
		},
		{
			Name:        toolSnapshotDropName,
			Description: "Drop a previously captured snapshot.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"snapshot_id": map[string]any{"type": "string"},
				},
				"required":             []string{"snapshot_id"},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolDevicesV1Name,
			Description: "List devices discovered on the eBUS, including planes and methods.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"consistency": consistencyInputProperty(),
				},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolDeviceGetV1Name,
			Description: "Get one device by address.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"address":     map[string]any{"type": "integer", "minimum": 0, "maximum": 255},
					"consistency": consistencyInputProperty(),
				},
				"required":             []string{"address"},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolPlanesListV1Name,
			Description: "List registry planes for one device address.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"address":     map[string]any{"type": "integer", "minimum": 0, "maximum": 255},
					"consistency": consistencyInputProperty(),
				},
				"required":             []string{"address"},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolMethodsListV1Name,
			Description: "List registry methods for a device address and plane.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"address":     map[string]any{"type": "integer", "minimum": 0, "maximum": 255},
					"plane":       map[string]any{"type": "string"},
					"consistency": consistencyInputProperty(),
				},
				"required":             []string{"address", "plane"},
				"additionalProperties": false,
			},
		},
		{
			Name:        toolInvokeV1Name,
			Description: "Discover a device with ebus_v1_registry_devices_list, then select its plane with ebus_v1_registry_planes_list and method with ebus_v1_registry_methods_list before invoking it.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"address":         map[string]any{"type": "integer", "minimum": 0, "maximum": 255},
					"plane":           map[string]any{"type": "string", "description": "Plane name returned by ebus_v1_registry_planes_list for this address."},
					"method":          map[string]any{"type": "string", "description": "Method name returned by ebus_v1_registry_methods_list for this address and plane."},
					"params":          map[string]any{"type": "object", "description": "Method-specific parameters. Omit source to use the startup-admitted source; an explicit source overrides it when supplied as a nonzero byte."},
					"intent":          map[string]any{"type": "string", "enum": []string{"READ_ONLY", "MUTATE"}},
					"allow_dangerous": map[string]any{"type": "boolean"},
					"idempotency_key": map[string]any{"type": "string"},
					"timeout_ms":      map[string]any{"type": "integer", "minimum": 1},
				},
				"required":             []string{"address", "plane", "method", "intent", "allow_dangerous"},
				"additionalProperties": false,
			},
		},
	}
}
