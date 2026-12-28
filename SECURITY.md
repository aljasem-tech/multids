# Security policy

## Report a vulnerability

Please do not describe a vulnerability in a public issue, discussion or pull request.

[Report it privately on GitHub](https://github.com/aljasem-tech/multids/security/advisories/new). Only the maintainers can
read the report. If that page is not available to you, open an [issue](https://github.com/aljasem-tech/multids/issues/new) that
only asks for a private contact, without any details.

These details help:

- the versions of multids and Python, and the connector
- what an attacker could do, and what they need for it
- the smallest code or job file that shows the problem, without real passwords or data

We confirm the problem with you, fix it, publish a new version, and then describe it in a public advisory. We name you there
if you want. Please keep the details private until the new version is available.

## Supported versions

Security fixes are made for the latest release on [PyPI](https://pypi.org/project/multids/). Please update to it first.

## What counts as a vulnerability

Examples:

- passwords or other secrets appear in logs, error messages or output
- a value that is passed as a query parameter, or a value in a record, is executed as SQL
- encryption or the check of a certificate is switched off without being asked for

These are not vulnerabilities:

- Queries and job files are run as they are written. Do not take them from people you do not trust, and pass values as parameters.
- `base_path` of a local connector is where relative paths start, not a limit. Absolute paths and `..` lead outside of it, so
  check paths that come from other people.

A problem in another package, such as a database driver, is best reported to that project. Tell us too if multids has to change
for it.
