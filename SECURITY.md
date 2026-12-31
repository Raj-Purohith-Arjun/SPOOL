# Security Policy

## Reporting a vulnerability

Please do not open a public issue or pull request for a vulnerability.

Report it privately through GitHub:
[Report a vulnerability](https://github.com/Raj-Purohith-Arjun/SPOOL/security/advisories/new).

Include the affected version or commit, the steps to reproduce and the impact you expect.

## Scope notes

These are documented limits rather than vulnerabilities (see [README.md](README.md)):

- Authentication is a single static API key, and it is off when `GATEWAY_API_KEY` is empty.
- The gRPC port is plaintext and has no rate limiting.
