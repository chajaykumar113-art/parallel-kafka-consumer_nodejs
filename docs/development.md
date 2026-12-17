# Development guide

What the project's commands do, the order to run them in, and how a release reaches npm. For the
branch flow, commit messages and review rules, see [CONTRIBUTING.md](../CONTRIBUTING.md).

## What the checks do

An npm package is a zip file (`.tgz`) of the built code plus `package.json`. The checks below make
sure the code is right, that it builds, and that the zip works when someone installs it.

| Command                 | What it does                                                                     | Why                                                              |
| ----------------------- | -------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| `npm run format:check`  | Prettier checks that every file is formatted the same way                        | Keeps diffs small and reviews about the change, not the style    |
| `npm run lint`          | ESLint reads the code for bugs and bad patterns, such as a promise nobody awaits | Catches mistakes before they run                                 |
| `npm run typecheck`     | TypeScript checks every type without writing any files                           | Catches wrong types, such as text where a number belongs         |
| `npm test`              | Runs the unit tests with Vitest                                                  | Proves the logic still works after a change                      |
| `npm run build`         | tsup turns `src/*.ts` into `dist/`: ESM, CommonJS and `.d.ts` type files         | Users get `dist/`, not the TypeScript source                     |
| `npm run check:package` | publint and arethetypeswrong inspect the packed package                          | A package can build and still fail to import; this catches that  |
| `npm run test:package`  | Packs the package, installs it in a fresh project, uses it from ESM, CJS and TS  | The closest thing to a real user installing it                   |
| `npm pack --dry-run`    | Lists exactly which files would go into the zip, without creating it             | Last check that no tests, notes or secrets end up in the package |

`npm run <name>` runs the script with that name from the `"scripts"` block in `package.json`.

## Before opening a pull request

Run the checks in this order:

```bash
npm run format:check && npm run lint && npm run typecheck && npm test && npm run test:package
```

Windows PowerShell 5.1 has no `&&`. Run one command per line there, or chain them like this:

```powershell
npm run format:check; if ($?) { npm run lint }; if ($?) { npm run typecheck }; if ($?) { npm test }; if ($?) { npm run test:package }
```

CI runs the same checks on Node 22 and 24 for every pull request.

## How a release reaches npm

```
feat/fix commits ──► dev ──► staging ──► main ──► release-please PR ──► merge ──► tag v1.2.3 ──► npm
```

1. Commits flow `dev → staging → main` through pull requests.
2. On `main`, release-please opens a release pull request. It sets the version and writes
   `CHANGELOG.md` from the commit messages (`fix:` gives a patch, `feat:` a minor, a breaking change
   a major).
3. Merging that pull request tags the release (`v1.2.3`) and creates a GitHub Release.
4. GitHub Actions then runs `npm ci` (a clean install of the exact versions in `package-lock.json`)
   and `npm publish`.
5. `npm publish` first runs the `prepublishOnly` script (lint, typecheck, tests, build and
   `check:package`), so a broken build cannot be published.

Publishing uses npm trusted publishing: npm trusts this repository's workflow directly, so no npm
token exists anywhere. A published version number can never be reused, even after it is removed, so
a mistake is fixed with a new patch release.

Pre-releases for testing are published from `staging` under the `next` tag; see
[Releasing](../CONTRIBUTING.md#releasing-maintainers).
