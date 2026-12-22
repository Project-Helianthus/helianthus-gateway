package ebusgateway

import (
	"bytes"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

type prometheusWriter struct {
	buffer *bytes.Buffer
	wrote  map[string]bool
}

func newPrometheusWriter(buffer *bytes.Buffer) *prometheusWriter {
	return &prometheusWriter{
		buffer: buffer,
		wrote:  make(map[string]bool),
	}
}

func (writer *prometheusWriter) writeHelp(name string, value string) {
	if writer.wrote[name+"#HELP"] {
		return
	}
	fmt.Fprintf(writer.buffer, "# HELP %s %s\n", name, value)
	writer.wrote[name+"#HELP"] = true
}

func (writer *prometheusWriter) writeType(name string, metricType string) {
	if writer.wrote[name+"#TYPE"] {
		return
	}
	fmt.Fprintf(writer.buffer, "# TYPE %s %s\n", name, metricType)
	writer.wrote[name+"#TYPE"] = true
}

func (writer *prometheusWriter) writeCounterSample(name string, value float64, labels map[string]string) {
	writer.writeSample(name, value, labels)
}

func (writer *prometheusWriter) writeGaugeSample(name string, value float64, labels map[string]string) {
	writer.writeSample(name, value, labels)
}

func (writer *prometheusWriter) writeSample(name string, value float64, labels map[string]string) {
	if len(labels) == 0 {
		fmt.Fprintf(writer.buffer, "%s %s\n", name, formatMetricValue(value))
		return
	}
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	writer.buffer.WriteString(name)
	writer.buffer.WriteByte('{')
	for index, key := range keys {
		if index > 0 {
			writer.buffer.WriteByte(',')
		}
		fmt.Fprintf(writer.buffer, `%s="%s"`, key, escapePrometheusLabel(labels[key]))
	}
	writer.buffer.WriteByte('}')
	writer.buffer.WriteByte(' ')
	writer.buffer.WriteString(formatMetricValue(value))
	writer.buffer.WriteByte('\n')
}

func labelMap(values ...string) map[string]string {
	if len(values) == 0 {
		return nil
	}
	labels := make(map[string]string, len(values)/2)
	for index := 0; index+1 < len(values); index += 2 {
		labels[values[index]] = values[index+1]
	}
	return labels
}

func escapePrometheusLabel(value string) string {
	replacer := strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)
	return replacer.Replace(value)
}

func formatMetricValue(value float64) string {
	return strconv.FormatFloat(value, 'f', -1, 64)
}
