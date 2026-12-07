## Modbus driver readback fixes

Updated the Modbus driver so the gateway can confirm Wall Connector Gen 3 current limits from documented replies, publish the allocated current from readback, and read the configured current from installation settings. A matching SunSpec setting is reported as verified even when a periodic acquisition completes during the write.
