# Contributing

Thanks for helping. This page covers the setup, the branch flow, the commit format and what every
change must pass.

## Setup

Requires Node.js 22 or newer.

```bash
npm install   # also installs the commit-message hook
npm test      # unit tests, no Kafka needed
```

All scripts are listed in the [README](README.md#development); what each check does and how a
release reaches npm is explained in [docs/development.md](docs/development.md).

## How to contribute

1. **Fork** the repository and clone your fork.
2. Create a branch from `dev`: `git switch -c fix/short-description origin/dev`.
3. Make your change with tests, and run the checks below.
4. Push to your fork and open a **pull request into `dev`**. Pull requests into `staging` or
   `main` from anything else are rejected automatically.
5. A maintainer reviews it. Every change needs an approving review from a code owner, all review
   conversations resolved, and all checks green before it can be merged.

Use a Conventional Commit title for the pull request (for example `fix(core): commit after retry`):
it becomes the subject of the merge commit.

## Branch flow

```
your fork ──PR──► dev ──PR──► staging ──PR──► main
```

| Branch    | Purpose                                             | How changes get in                                  |
| --------- | --------------------------------------------------- | --------------------------------------------------- |
| `dev`     | Integration of all changes                          | Pull request (maintainers may also commit directly) |
| `staging` | Release candidate, checked before it reaches `main` | **Only** a pull request from `dev`                  |
| `main`    | Stable; releases are cut from here                  | **Only** a pull request from `staging`              |

Enforced by GitHub rulesets on every branch:

- No force pushes and no branch deletion.
- A pull request needs an approving review from a code owner (see `.github/CODEOWNERS`); a new
  push dismisses earlier approvals, and every review conversation must be resolved.
- Merged with **"Create a merge commit"** only. Squash and rebase are disabled: every commit must
  reach `main` unchanged, because the changelog is built from them.
- Required checks:

  | Check                                  | What it verifies                                                      |
  | -------------------------------------- | --------------------------------------------------------------------- |
  | `checks (node 22)`, `checks (node 24)` | Format, lint, types, unit tests, build, package checks, smoke test    |
  | `commit-messages`                      | Every commit (and, into `dev`, the PR title) is a Conventional Commit |
  | `branch-flow`                          | PRs into `staging` come from `dev`; PRs into `main` from `staging`    |

- Release tags (`v*`) cannot be moved or deleted.

After a merge into `main`, maintainers bring `dev` up to date:

```bash
git switch dev
git pull origin main
git push
```

`staging` receives it with the next `dev → staging` pull request.

## Commit messages

Commits follow [Conventional Commits](https://www.conventionalcommits.org). A git hook
(commitlint) rejects messages that don't, and release-please reads them to write the changelog and
choose the next version.

```
<type>(<optional scope>): <short summary>

<optional body: what changed and why>

<optional footer, e.g. BREAKING CHANGE: ...>
```

| Type                                            | Use it for                            | In the changelog | Version bump (before 1.0) |
| ----------------------------------------------- | ------------------------------------- | ---------------- | ------------------------- |
| `feat`                                          | A new feature users can use           | ✅ Features      | minor                     |
| `fix`                                           | A bug fix users notice                | ✅ Bug Fixes     | patch                     |
| `perf`                                          | A change that makes it faster         | ✅               | patch                     |
| `feat!` / `fix!` or a `BREAKING CHANGE:` footer | A change that breaks existing users   | ✅ Breaking      | minor (major after 1.0)   |
| `docs`                                          | Documentation only                    | ❌               | none                      |
| `test`                                          | Tests only                            | ❌               | none                      |
| `refactor`                                      | Code change with no behaviour change  | ❌               | none                      |
| `style`                                         | Formatting only                       | ❌               | none                      |
| `build`                                         | Build tools, dependencies             | ❌               | none                      |
| `ci`                                            | GitHub Actions and other CI config    | ❌               | none                      |
| `chore`                                         | Anything else that is not user-facing | ❌               | none                      |

Scopes name the part of the code: `core`, `adapters`. They are optional.

Writing rules:

- Lowercase type and summary, imperative mood: `feat(core): add offset tracker`, not
  `Added offset tracker.`
- Summary line at most 100 characters, no full stop at the end.
- One logical change per commit. Formatting-only changes get their own `style:` commit.

Examples:

```
feat(core): add per-key queue
fix(adapters): commit explicit offsets only
docs: describe the branch flow
ci: run checks on pull requests into staging
feat(core)!: rename start() to run()
```

## What every change must pass

```bash
npm run format:check
npm run lint
npm run typecheck
npm test
npm run build
npm run check:package
npm run test:package
```

CI runs all of these on Node 22 and 24 for every push to `dev` and every pull request.

New behaviour needs unit tests, including the edge cases. Code in `src/core` must not import any
Kafka client: it talks to clients only through the `ClientAdapter` contract.

## Integration tests and benchmarks

These need a running Kafka cluster. Connection settings come from environment variables:

| Variable                                          | Meaning                                                                                                                                                        |
| ------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `KAFKA_BROKERS`                                   | Comma-separated brokers, default `localhost:9092,localhost:9094,localhost:9096`                                                                                |
| `KAFKA_SSL_CA`, `KAFKA_SSL_CERT`, `KAFKA_SSL_KEY` | PEM file paths, for clusters that require mutual TLS                                                                                                           |
| `KAFKA_DELETE_TEST_TOPICS`                        | `true` to delete test topics afterwards. Leave it off on Windows: deleting topics there crashes Kafka brokers                                                  |
| `KAFKA_STOP_BROKER_CMD`, `KAFKA_START_BROKER_CMD` | Shell commands that stop and start one broker, for example `docker kill kafka2` and `docker start kafka2`. The broker failure test runs only when both are set |

```bash
npm run test:integration
npm run bench:preview -- results.json
npm run bench:charts -- results.json charts.html
```

## Releasing (maintainers)

Releases are published from GitHub Actions with npm trusted publishing, so no npm token exists
anywhere. Everything is in [.github/workflows/release-please.yml](.github/workflows/release-please.yml).

- **Pre-release** (for testing): Actions → release → Run workflow → branch `staging`, version such
  as `1.1.0-beta.1`. It is published under the `next` tag; users only get it with
  `npm install parallel-kafka-consumer@next`.
- **Release**: merge the release-please pull request on `main`. It updates `CHANGELOG.md` and the
  version, tags the release, and the same workflow publishes it under `latest`.

Both run the full checks and the package smoke test before `npm publish`.

## Security

Please report vulnerabilities privately, see [SECURITY.md](SECURITY.md).
