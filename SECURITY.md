# Security policy

## Supported releases

Check [GitHub Releases](https://github.com/stecklum/spool/releases) for the latest published SPOOL version. The current stable release and the latest active release candidate are the versions to use when checking whether a vulnerability is still present. During the prerelease phase, use the latest published release candidate. Older releases and superseded candidates may require an upgrade to receive a fix.

Reports are welcome for the broker, container image, administration console, and .NET packages, including the experimental AMQP features. Include the affected version even if you have only reproduced the issue on an older release.

## Reporting a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/stecklum/spool/security/advisories/new). Keep vulnerability details in the private report while maintainers investigate. Use public issues for ordinary bugs and feedback.

Include the affected component and version, relevant deployment and access settings, prerequisites, steps to reproduce in an isolated environment, and the impact you observed. Share redacted examples with test data. Remove credentials, tokens, private keys, production payloads, and customer data before attaching any material.

Maintainers use the private advisory to discuss reproduction, impact, and remediation. When a fix is available, check the [published advisories](https://github.com/stecklum/spool/security/advisories) and release notes for affected and fixed versions.

For deployment guidance, see [Authentication and authorization](docs/security.md) and [Authentication profiles](docs/auth-profiles.md).
