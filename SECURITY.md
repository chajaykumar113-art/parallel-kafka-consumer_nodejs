# Security policy

## Supported versions

The project is in early development (0.x). Security fixes go into the latest release only.

| Version         | Supported |
| --------------- | --------- |
| Latest 0.x      | ✅        |
| Older than that | ❌        |

## Reporting a vulnerability

Please **do not open a public issue** for a security problem.

Report it privately through GitHub instead:

1. Open the repository's **Security** tab.
2. Click **Report a vulnerability**.
3. Describe the problem, how to reproduce it, and what an attacker could do with it.

You will get a reply within 7 days. Once the problem is confirmed, a fix is prepared in private
and released, and the report is published as a security advisory with credit to you, unless you
prefer to stay anonymous.

## Scope

In scope: the code of this package, for example a way to make it lose or skip messages, commit
offsets past unprocessed messages, or leak message contents.

Out of scope: vulnerabilities in Kafka itself or in the Kafka client libraries (report those to
their own projects), and problems in example or benchmark code that is not part of the package.
