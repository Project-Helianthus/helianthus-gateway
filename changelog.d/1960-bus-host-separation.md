## Separate bus observability from the gateway collector

Bus summaries and metrics compose gateway-owned status with observations from the active route. The driver-owned and lent routes each supply their own identification evidence, while preserving the existing summary JSON and Prometheus series.
