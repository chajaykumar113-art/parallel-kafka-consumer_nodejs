# Contributing

Thanks for helping. This page covers the setup, the branch flow, the commit format and what every
change must pass.

## Setup

Requires Node.js 22 or newer.

```bash
npm install   # also installs the commit-message hook
npm test      # unit tests, no Kafka needed
```

All scripts are listed in the [README](README.md#development).

## Branch flow

```
dev ──PR──► staging ──PR──► main
```

| Branch    | Purpose                                             | How changes get in                        |
| --------- | --------------------------------------------------- | ----------------------------------------- |
| `dev`     | Daily work                                          | Direct commits (no force push, no delete) |
| `staging` | Release candidate, checked before it reaches `main` | **Only** a pull request from `dev`        |
| `main`    | Stable; releases are cut from here                  | **Only** a pull request from `staging`    |

Rules, enforced by GitHub rulesets and the `branch-flow` check:

- No direct pushes to `staging` or `main`.
- Pull requests are merged with **"Create a merge commit"**. Squash and rebase are disabled: every
  commit must reach `main` unchanged, because the changelog is built from them.
- A pull request needs `checks (node 22)`, `checks (node 24)` and `branch-flow` to pass.

After a merge into `main`, bring `dev` up to date:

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

| Variable                                          | Meaning                                                                                                       |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `KAFKA_BROKERS`                                   | Comma-separated brokers, default `localhost:9092,localhost:9094,localhost:9096`                               |
| `KAFKA_SSL_CA`, `KAFKA_SSL_CERT`, `KAFKA_SSL_KEY` | PEM file paths, for clusters that require mutual TLS                                                          |
| `KAFKA_DELETE_TEST_TOPICS`                        | `true` to delete test topics afterwards. Leave it off on Windows: deleting topics there crashes Kafka brokers |

```bash
npm run test:integration
npm run bench:preview -- results.json
npm run bench:charts -- results.json charts.html
```

## Security

Please report vulnerabilities privately, see [SECURITY.md](SECURITY.md).
