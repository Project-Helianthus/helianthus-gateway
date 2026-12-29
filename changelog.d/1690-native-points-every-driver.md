## Prometheus shows the native values of Modbus and CAN devices

The `helianthus_native_*` series that exist for eBUS devices now exist in the
same form for every driver that declares retained points, with the protocol of
the driver in the `protocol` label. This adds the Modbus battery, SunSpec and
Huawei points and the CAN battery points. A scrape reads retained values only,
and the eBUS series are unchanged.
