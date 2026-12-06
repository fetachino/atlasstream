# Security policy

## Supported versions

Security fixes are applied to the latest tagged release on `main`. Older tags are not maintained.

## Reporting a vulnerability

Please report suspected vulnerabilities privately through GitHub Security Advisories for this repository:

https://github.com/fetachino/atlasstream/security/advisories/new

Do not open a public issue with exploit details, credentials, or tenant data. Include the affected version/commit, a reproduction, and the impact you believe is possible. You will receive an acknowledgement as soon as the report is reviewed.

## Scope and deployment assumptions

- The API-key, tenant-isolation, quota, SQL, and event-ingestion paths are in scope.
- AtlasStream is not a hosted service. Reports must identify the deployment configuration and whether an attacker already has a valid key, database access, or network access to an internal port.
- Tenant isolation is enforced by application/store queries. PostgreSQL row-level security is not enabled, so direct database credentials bypass the API boundary by design.
- API keys are static, loaded at startup, and must be protected as secrets. TLS is optional at the Go server; do not transmit keys over plaintext outside local development.
- The failure laboratory and replay endpoints are administrative surfaces. They are not intended for untrusted networks, and the lab is rejected in production by configuration.
- Denial-of-service reports based only on unbounded traffic against a deliberately local Compose stack are out of scope. Include measured impact and a realistic deployment.

## No bug bounty

This project does not currently offer a paid bug bounty. Good-faith reports are welcome and will be credited if you ask to be named.
