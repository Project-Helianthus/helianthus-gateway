package ebusgateway

const echoMismatchErrorSeries = `ebus_errors_total{class="echo_mismatch",phase="request",scope="active"}`

func subclassSeries(name string) string {
	return `ebus_active_echo_mismatch_subclass_total{subclass="` + name + `"}`
}
