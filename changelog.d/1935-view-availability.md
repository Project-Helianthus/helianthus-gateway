## Unavailable view members are not malformed JSON

A GraphQL query over a driver view no longer reports `invalid_value` ("view member is not JSON") when a member has no available observation, for example after the driver instance stops. A nullable field answers null. A required field answers an `unavailable` error that names the field and the tree's read status, so GraphQL null propagation applies. A malformed value that the tree reports as current still answers `invalid_value`.
