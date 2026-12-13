package main

type standardCatalogFactory interface {
	StandardServicesList() map[string]any
	StandardCommandsList(pb *uint8) (map[string]any, error)
	StandardCommandGet(id string) (map[string]any, error)
	StandardDecode(pb, sb uint8, direction, frameType, payloadHex string) (map[string]any, error)
	StandardErrorKind(err error) string
}

type standardCatalogProvider[Input any] struct {
	factory        standardCatalogFactory
	decodeFields   func(Input) (uint8, uint8, string, string, string)
	unknownCommand error
	invalidPayload error
}

func (p standardCatalogProvider[Input]) ServicesList() map[string]any {
	return p.factory.StandardServicesList()
}

func (p standardCatalogProvider[Input]) CommandsList(pb *uint8) (map[string]any, error) {
	data, err := p.factory.StandardCommandsList(pb)
	return data, p.catalogError(err)
}

func (p standardCatalogProvider[Input]) CommandGet(id string) (map[string]any, error) {
	data, err := p.factory.StandardCommandGet(id)
	return data, p.catalogError(err)
}

func (p standardCatalogProvider[Input]) Decode(in Input) (map[string]any, error) {
	data, err := p.factory.StandardDecode(p.decodeFields(in))
	return data, p.catalogError(err)
}

func (p standardCatalogProvider[Input]) catalogError(err error) error {
	if err == nil {
		return nil
	}
	switch p.factory.StandardErrorKind(err) {
	case "UNKNOWN_COMMAND":
		return standardCatalogError{err, p.unknownCommand}
	case "INVALID_PAYLOAD":
		return standardCatalogError{err, p.invalidPayload}
	default:
		return err
	}
}

type standardCatalogError struct {
	error
	sentinel error
}

func (e standardCatalogError) Unwrap() error { return e.sentinel }
