## The Portal's register Explorer and standard-service page work through the driver

The register Explorer and the L7 Standard Catalog page now call the methods of
the driver that serves them and follow a scan on the driver's progress stream.
The driver describes its Portal page; the gateway publishes that description
while the instance runs and withdraws it when the instance stops, so both pages
are in the navigation only while a driver describes them. The device list of the
Explorer comes from the driver, and Quick Read now reads the selected device
(the removed route took its decimal address as hexadecimal).

The routes `/portal/api/v1/explorer/*` and `/portal/api/v1/ebus-standard/*`, the
bootstrap capabilities `explorer` and `ebus_standard` and the `explorer_*`
endpoints are removed. A client of those routes uses the driver's members in the
GraphQL namespace instead. The MCP tools are unchanged.
