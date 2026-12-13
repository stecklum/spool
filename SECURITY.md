# Security policy

## Supported releases

Check the latest stable SPOOL release when testing whether a vulnerability is still present. If the affected feature is available in an active release candidate, include that version in the report. Older versions may require an upgrade to receive a fix. [GitHub Releases](https://github.com/stecklum/spool/releases)

Reports are welcome for the broker, including HTTP and AMQP, the container image, the administration console, and the .NET SDK. Include the affected version even if you have only reproduced the issue on an older release.

## Reporting a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/stecklum/spool/security/advisories/new). Keep vulnerability details in the private report while maintainers investigate. Use public issues for ordinary bugs and feedback.

Include the affected component and version, relevant deployment and access settings, prerequisites, steps to reproduce in an isolated environment, and the impact you observed. Share redacted examples with test data. Remove credentials, tokens, private keys, production payloads, and customer data before attaching any material.

Maintainers use the private advisory to discuss reproduction, impact, and remediation. When a fix is available, check the [published advisories](https://github.com/stecklum/spool/security/advisories) and release notes for affected and fixed versions.

For deployment guidance, see [Authentication and authorization](docs/security.md) and [Authentication profiles](docs/auth-profiles.md).
