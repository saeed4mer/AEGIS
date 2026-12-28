# AEGIS handoff

Review the [M1 completion report](docs/M1_COMPLETION.md) in the AEGIS master conversation. The [README](README.md) gives the Windows commands for the original regression, all verifier tests and the five CLI scenarios. The CLI creates a temporary Iceberg warehouse and removes it on exit.

The verifier's input boundary is the logical snapshot inventory and a separate source of expected rows for each version. The source's completeness declaration and the inventory's business commit mapping are the points a future integration must substantiate. The [completion report](docs/M1_COMPLETION.md) describes how to connect durable evidence and streaming data to those interfaces.

The [M0 report](docs/M0_COMPLETION.md) records the baseline. M2 requires separate authorization from the AEGIS master conversation.
