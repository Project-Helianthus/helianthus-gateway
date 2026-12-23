# Adapter arbitration selection

SYN bid selection is a pure decision over copied state: owner presence, bus
idleness, and the ordered gateway and external bids with their eligibility.
The gateway, when present, precedes external bids in pending-list order.
The decision returns a winner index, ordered eligible loser indices, and
ordered retained indices. It neither mutates its snapshot nor performs I/O.

The arbitrator holds its existing mutex while copying state, deciding, and
applying the result. Request pointers and notification channels stay in the
arbitrator. A nil SYN admission snapshot admits every current request. A
non-nil snapshot admits only a matching request pointer and notification
channel. Same-address replacement retains the request pointer but changes its
channel; a stale boundary cannot admit the new waiter. Later arrivals and
cancelled or replaced requests cannot cross that boundary.

An owner or a busy bus prevents selection and retains all pending bids.
Otherwise the lowest initiator low nibble wins, followed by the lowest high
nibble, then lowest session identity. Equal priority keeps the first bid.
Eligible losers keep gateway-first and external-list order. Ineligible bids
keep their pending order for a later boundary.

A waiting external bid has no age limit: there is no software fairness rotation
or request-age suppression, and only the gateway's own bid is bounded by its
admission wait. While the mux and its upstream adapter connection stay up, a
waiting external bid is withdrawn only by its client: a SYN cancel, a newer
request of the same session with a different initiator, or the session
closing. A repeat START with the same initiator replaces the waiting
notification but keeps the queued bid, its position and its age. An adapter disconnect or
reset, or mux shutdown, fails every pending bid regardless of its client. A bid
whose client stopped waiting is still selected at its SYN boundary and costs
one START request and one grant held for at most the abandon deadline (75 ms
after STARTED reached the client); the abandon-watchdog release fences
admission, and the next waiting bid gets its START request at the next SYN.
While active arbitration is held for an out-of-step adapter, no START request
is written for a waiting bid. The tests that pin this bound are
`TestStaleExternalBidSelectedAtSYNAfterStartDeadline`,
`TestStaleExternalBidAbandonedGrantRecoversAtNextSYN`,
`TestStaleExternalBidWithdrawnOnlyByItsClient` and
`TestStaleExternalBidNotStartedDuringHold` in
`adaptermux/stale_external_bid_test.go` of `helianthus-ebusgo`.

Selection does not confirm ownership or send results. Deferred gateway loser
tracking, cancellation, replacement, ownership tokens, and exactly-once result
delivery remain responsibilities of the arbitrator and existing callers.
No new asynchronous work is introduced.

The maintained tests compare the selection with the original algorithm across
small synthetic bid sets, both admission-snapshot forms, owner and idle states,
and address/session ties. Boundary cases cover request and channel replacement,
cancellation, late arrivals, retained waiters, and deferred gateway losers.
Copied-state tests check explicit output ordering and input immutability.
These are software characterization results, not native protocol qualification.

This structural change affects gateway build inputs and potentially all gateway
binaries containing AdapterMux. It does not establish binary neutrality.
Release artifact evidence and applicable security and hardware validation must
be renewed. Full repository CI, independent review, and applicable transport and
conformance gates remain shipping requirements. Offline fixtures do not prove
physical qualification or deployed acceptance. The broader Mux lifecycle,
recovery, and transition state machine remain outside this selection boundary.
