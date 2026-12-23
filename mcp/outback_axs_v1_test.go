package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
)

type outBackAXSV1FixtureProvider struct{}

func (*outBackAXSV1FixtureProvider) OutBackAXSV1(context.Context) (OutBackAXSV1Result, error) {
	return OutBackAXSV1Result{
		Profile:         OutBackAXSV1Profile,
		Qualified:       true,
		FirmwareMajor:   1,
		FirmwareMid:     2,
		FirmwareMinor:   3,
		RawWords:        []uint16{64110, 282},
		OutboundAllowed: true,
	}, nil
}

type outBackAXSV1CorelessProvider struct{ outBackAXSV1FixtureProvider }

func (*outBackAXSV1CorelessProvider) ModbusV1CoreAvailable() bool { return false }

// TestOutBackAXSV1ToolIsWithheldWithoutTheTCPCore: a provider that reports the
// TCP core unavailable registers no status tool.
func TestOutBackAXSV1ToolIsWithheldWithoutTheTCPCore(t *testing.T) {
	server, err := NewServer(&testRegistry{entries: make(map[byte]registry.DeviceEntry)}, &testInvoker{})
	if err != nil {
		t.Fatal(err)
	}
	RegisterModbusV1Tools(server, &outBackAXSV1CorelessProvider{})
	for _, tool := range server.tools {
		if tool.Name == OutBackAXSV1StatusGetTool {
			t.Fatal("the tool is registered without the TCP core")
		}
	}
}

func TestOutBackAXSV1ToolProjectsOnlyReadOnlyFacts(t *testing.T) {
	server, err := NewServer(&testRegistry{entries: make(map[byte]registry.DeviceEntry)}, &testInvoker{})
	if err != nil {
		t.Fatal(err)
	}
	RegisterModbusV1Tools(server, &outBackAXSV1FixtureProvider{})
	request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"`+OutBackAXSV1StatusGetTool+`","arguments":{}}}`))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, request)
	var response struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil || recorder.Code != http.StatusOK || response.Result.IsError || len(response.Result.Content) != 1 {
		t.Fatalf("status=%d body=%s err=%v", recorder.Code, recorder.Body.String(), err)
	}
	var envelope struct {
		Data OutBackAXSV1Result `json:"data"`
	}
	if err := json.Unmarshal([]byte(response.Result.Content[0].Text), &envelope); err != nil {
		t.Fatal(err)
	}
	data := envelope.Data
	if data.Profile != OutBackAXSV1Profile || !data.Qualified || !data.OutboundAllowed {
		t.Fatalf("data=%#v", data)
	}
	if len(data.RawWords) != 2 || data.RawWords[0] != 64110 || data.RawWords[1] != 282 {
		t.Fatalf("raw_words=%#v", data.RawWords)
	}
}
