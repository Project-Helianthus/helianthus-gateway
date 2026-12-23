## Serve every driver namespace on the local GraphQL endpoints

The GraphQL endpoint serves the complete namespace of every hosted driver:
`tree_list`, `<namespace>_describe`, `<namespace>_read`, the declared views and
`<namespace>_call`. `tree_list` without a node starts at the installation root and
lists streams too. The subscription endpoint serves `<namespace>_subscribe` over
WebSocket and SSE; a subscription continues when the driver generation is
replaced. A namespace that cannot be served is reported with its cause instead of
being dropped silently, and it no longer hides the other drivers. The objects
`method` and `attribute` of the tree are now `tree_method` and `tree_attribute`.
`tree_call` accepts a semantic operation over HTTP only from a JSON POST body, as
`semantic_operation` does. The service pane of the Portal finds its methods
through the tree and no longer sends the protocol-specific GraphQL fields. Those
fields are unchanged.
