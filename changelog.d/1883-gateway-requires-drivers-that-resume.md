## Automatic recovery of declared instances

A running CAN instance now waits and retries after losing its interface. A
running Wall Connector Gen 3 instance also waits and retries after losing its
serial device or charger. The runtime list shows the retry schedule during
backoff, and each instance can return to running without a gateway restart.
