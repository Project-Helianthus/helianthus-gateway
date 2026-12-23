package graphql

import "context"

// VaillantB503Errors is the GraphQL view of a current-error or
// current-service payload. Slots that were 0xFFFF on the wire appear as nil
// entries in Slots (rendered as `null` in GraphQL).
type VaillantB503Errors struct {
	FirstActiveError *int
	Slots            []*int
}

// VaillantB503HistoryRecord is the GraphQL view of an error-history or
// service-history record.
type VaillantB503HistoryRecord struct {
	Index            int
	FirstActiveError *int
	Slots            []*int
}

// VaillantB503HistoryFailure identifies the first unsuccessful indexed read
// in a bounded history request. Rows after Index are unknown and omitted.
type VaillantB503HistoryFailure struct {
	Index   int
	Code    string
	Message string
}

// VaillantB503HistoryList preserves the verified ordered record prefix and
// makes an indexed failure explicit instead of discarding earlier evidence.
type VaillantB503HistoryList struct {
	Records []VaillantB503HistoryRecord
	Failure *VaillantB503HistoryFailure
}

// VaillantB503LiveMonitor is the GraphQL view of a live-monitor read/enable
// response. IssuerToken is populated on enable; RawHex on read.
type VaillantB503LiveMonitor struct {
	IssuerToken string
	RawHex      string
	Disabled    bool
}

// VaillantB503Session is the gateway-owned, read-only live-monitor ownership
// view.  It deliberately exposes no token or native session key.  The browser
// can therefore render ownership truthfully without acquiring authority.
type VaillantB503Session struct {
	State string
	Owned bool
}

// VaillantB503Provider is the B503 read contract that the gateway composition
// installs. No field of the schema reads it.
type VaillantB503Provider interface {
	Errors(ctx context.Context, target *byte) (VaillantB503Errors, error)
	ErrorHistory(ctx context.Context, target *byte, index *byte) (VaillantB503HistoryRecord, error)
	ErrorsHistory(ctx context.Context, target *byte, limit int) (VaillantB503HistoryList, error)
	ServiceCurrent(ctx context.Context, target *byte) (VaillantB503Errors, error)
	ServiceHistory(ctx context.Context, target *byte, index *byte) (VaillantB503HistoryRecord, error)
	LiveMonitor(ctx context.Context, action string, issuerToken *string, target *byte) (VaillantB503LiveMonitor, error)
	Availability(ctx context.Context, target *byte) string // returns string rendering of B503Availability
	LiveMonitorSession(ctx context.Context, target *byte) (VaillantB503Session, error)
}

// SetVaillantB503Provider installs a provider.
func (b *Builder) SetVaillantB503Provider(provider VaillantB503Provider) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.vaillant_b503 = provider
	b.mu.Unlock()
}
