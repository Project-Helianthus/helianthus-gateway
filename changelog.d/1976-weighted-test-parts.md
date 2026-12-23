## Gateway CI test parts dealt by measured time

Assign `cmd/gateway` tests to the four CI parts by measured weight, longest
first, each to the least loaded part. A test without a weight counts as one
second and still runs in exactly one part. Each race leg now saves and restores
the build cache of its own configuration.
