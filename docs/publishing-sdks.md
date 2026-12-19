# Publishing the SDKs

Four packages, one version (1.0.0): PyPI `ostro` (`sdks/python`) and `ostro-client`
(`clients/python`); npm `ostro` (`sdks/ts`) and `ostro-client` (`clients/ts`). The
`publish-sdks.yml` workflow publishes them. PyPI uses trusted publishing (no token). npm needs
a token for the first publish of each package only.

The WIT version (`ostro:runtime@0.1.0`) is the frozen interface version, not the package version.

## One-time setup

PyPI (pypi.org, Account settings, Publishing, "Add a new pending publisher"), once for each of
`ostro` and `ostro-client`:

- Owner: `lspecian`
- Repository: `ostro`
- Workflow name: `publish-sdks.yml`
- Environment name: `pypi`

GitHub (repository Settings, Environments):

1. Create environment `pypi`.
2. Create environment `npm`.
3. In `npm`, add the secret `NPM_TOKEN`: an npmjs.com granular access token with read and write
   on packages, 2FA bypass allowed (needed for CI). The packages do not exist yet, so scope it
   to all packages.

Optionally add required reviewers to both environments so a run waits for approval.

## Publish

```bash
gh workflow run publish-sdks.yml -f target=all -f dry_run=true -f version=1.0.0
gh run watch   # verify versions, tests, builds and `npm publish --dry-run`
gh workflow run publish-sdks.yml -f target=all -f dry_run=false -f version=1.0.0
```

`target` is `all`, `pypi` or `npm`. The run fails before publishing if the four package versions
are not all equal to `version`, or if any package test fails. A PyPI or npm version can be
published only once: bump all four versions before the next release.

## After the first npm publish

On npmjs.com, for each of `ostro` and `ostro-client` (package Settings, Trusted Publisher):

- Provider: GitHub Actions
- Organization or user: `lspecian`
- Repository: `ostro`
- Workflow filename: `publish-sdks.yml`
- Environment: `npm`

Then delete the `NPM_TOKEN` secret in the GitHub `npm` environment and revoke the token on
npmjs.com. The workflow detects the missing token and publishes through OIDC.

## Packaging checks

`docs/sdk-builds.md` lists the expected wheel, sdist and npm tarball contents. To build locally:

```bash
(cd sdks/python && uv build --out-dir /tmp/dist/ostro)
(cd clients/python && uv build --out-dir /tmp/dist/ostro-client)
(cd sdks/ts && npm pack --dry-run --json)
(cd clients/ts && npm pack --dry-run --json)
```
