package ebusgateway

// BaselineTopologySeed is the set of addresses protected from LRU eviction.
// Operators MAY override via config; validation
// enforces responder-range [0x03, 0xFE] excluding 0xAA (SYN) and 0xFE (broadcast).
var VaillantBaselineTopologySeed = []byte{0x08, 0x15, 0x26, 0x04, 0xF6, 0xEC}
