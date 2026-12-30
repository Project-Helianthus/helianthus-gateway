## Semantic snapshot reads do not start again while a driver publishes

A semantic snapshot read captured the driver host in a way that started again whenever a driver committed before the
capture ended. After a restart a driver commits often, and the read could spend its time on captures that it discarded.
The MCP and GraphQL snapshot reads now capture one frozen view of the host once. Host reads also share the immutable
metadata of the accepted packs instead of building and validating it for every read. The five-second read deadline and
the served content are unchanged.
