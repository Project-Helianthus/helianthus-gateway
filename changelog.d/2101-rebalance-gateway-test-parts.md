## Refreshed timing hints for the gateway CI test parts

Update `scripts/ci_test_weights.json` with times measured on the hosted
`cmd/gateway` legs, so that the long composed lifecycle tests are spread over
the four parts again. Entries that name no test are removed. The jobs, tests,
build flags, timeouts and part count are unchanged.
