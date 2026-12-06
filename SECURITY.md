# Security Policy

## Reporting a vulnerability

Do not open a public issue containing credentials, customer data, or an exploitable vulnerability. Contact the repository maintainers privately with a description, affected revision, impact, and reproduction steps. The repository does not currently publish a response-time SLA.

## Secret handling

- Supply Tiingo and FRED credentials through `TIINGO_API_KEY` and `FRED_API_KEY` environment variables.
- Do not commit `.env` files, local configuration containing credentials, DuckDB databases, Parquet output, or logs with sensitive data.
- HTTP adapter errors omit request URLs because FRED API requests carry the key as a query parameter.
- Rotate any credential that may have appeared in a terminal transcript or log.

## Runtime exposure

The runtime's HTTP endpoints default to loopback. Review bind addresses and firewall policy before exposing them to a network. The bundled runtime currently uses a no-op S3 transport and a logging-only replay client; it does not provide durable remote archival or closed-loop exchange replay.
