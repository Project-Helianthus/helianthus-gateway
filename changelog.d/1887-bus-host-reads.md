## The gateway reads bus observability only from the running driver

The bus summary, messages, periodicity, protocol specimens, identification
evidence and the native metrics on `/metrics` come from the store of the running
eBUS driver. The second collector inside the gateway and its buffers are
removed. When the driver does not answer, the native families are absent from
`/metrics` and the gateway's own families remain.
