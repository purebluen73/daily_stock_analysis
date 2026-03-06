# ARCH DECISIONS (V9)
## ADR-001 DataProvider
Use DataProviderManager with circuit breaker and unified error codes.

## ADR-002 Config Layering
Use .env + config/*.toml + runtime validation.

## ADR-003 Memory Guard
Pattern/Memory writes must pass schema validation; invalid payload goes to quarantine.
