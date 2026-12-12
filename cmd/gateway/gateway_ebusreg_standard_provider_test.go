package main

import (
	"errors"
	"reflect"
	"testing"
)

type catalogProviderInput struct {
	pb, sb                        uint8
	direction, frameType, payload string
}

type catalogFactoryFixture struct {
	answer map[string]any
	err    error
	kind   string
	filter *uint8
	id     string
	decode catalogProviderInput
}

func (f *catalogFactoryFixture) StandardServicesList() map[string]any { return f.answer }

func (f *catalogFactoryFixture) StandardCommandsList(pb *uint8) (map[string]any, error) {
	f.filter = pb
	return f.answer, f.err
}

func (f *catalogFactoryFixture) StandardCommandGet(id string) (map[string]any, error) {
	f.id = id
	return f.answer, f.err
}

func (f *catalogFactoryFixture) StandardDecode(pb, sb uint8, direction, frameType, payload string) (map[string]any, error) {
	f.decode = catalogProviderInput{pb, sb, direction, frameType, payload}
	return f.answer, f.err
}

func (f *catalogFactoryFixture) StandardErrorKind(err error) string {
	if err == f.err && err != nil {
		return f.kind
	}
	return ""
}

func TestStandardCatalogProvider(t *testing.T) {
	factory := &catalogFactoryFixture{answer: map[string]any{"rows": []string{}}}
	unknown, invalid := errors.New("unknown sentinel"), errors.New("invalid sentinel")
	provider := standardCatalogProvider[catalogProviderInput]{
		factory: factory,
		decodeFields: func(in catalogProviderInput) (uint8, uint8, string, string, string) {
			return in.pb, in.sb, in.direction, in.frameType, in.payload
		},
		unknownCommand: unknown,
		invalidPayload: invalid,
	}
	checkAnswer := func(got map[string]any, err error) {
		t.Helper()
		if err != nil || !reflect.DeepEqual(got, factory.answer) {
			t.Fatalf("answer = (%#v, %v), want %#v", got, err, factory.answer)
		}
	}
	checkAnswer(provider.ServicesList(), nil)
	pb := uint8(29)
	for _, want := range []*uint8{&pb, nil} {
		checkAnswer(provider.CommandsList(want))
		if !reflect.DeepEqual(factory.filter, want) {
			t.Fatalf("filter = %v, want %v", factory.filter, want)
		}
	}
	for _, want := range []string{"fixture.alpha", "fixture.beta"} {
		checkAnswer(provider.CommandGet(want))
		if factory.id != want {
			t.Fatalf("command ID = %q, want %q", factory.id, want)
		}
	}
	for _, tc := range []struct {
		name string
		want catalogProviderInput
	}{
		{"base", catalogProviderInput{3, 4, "request", "addressed", "0102"}},
		{"primary", catalogProviderInput{7, 4, "request", "addressed", "0102"}},
		{"secondary", catalogProviderInput{3, 8, "request", "addressed", "0102"}},
		{"direction", catalogProviderInput{3, 4, "response", "addressed", "0102"}},
		{"frame type", catalogProviderInput{3, 4, "request", "broadcast", "0102"}},
		{"payload", catalogProviderInput{3, 4, "request", "addressed", ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkAnswer(provider.Decode(tc.want))
			if factory.decode != tc.want {
				t.Fatalf("decode = %+v, want %+v", factory.decode, tc.want)
			}
		})
	}
	factory.err = errors.New("detail from factory")
	for _, tc := range []struct {
		kind string
		want error
	}{
		{"UNKNOWN_COMMAND", unknown},
		{"INVALID_PAYLOAD", invalid},
		{"", factory.err},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			factory.kind = tc.kind
			checkError := func(got map[string]any, err error) {
				t.Helper()
				if !reflect.DeepEqual(got, factory.answer) || !errors.Is(err, tc.want) || err.Error() != factory.err.Error() {
					t.Fatalf("answer = (%#v, %v), want %#v with message %q wrapping %v", got, err, factory.answer, factory.err, tc.want)
				}
			}
			checkError(provider.CommandsList(nil))
			checkError(provider.CommandGet("fixture.alpha"))
			checkError(provider.Decode(catalogProviderInput{}))
		})
	}
}
