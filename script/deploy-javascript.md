# Releasing the Node.js binding

## Release from CI

Run **JavaScript Package** (`release.javascript.yml`) on the version tag.
The default dry run builds optimized native images, tests all four platforms
and collects the packages in `npm-release`. Enable **publish** on the
matching tag to build, test and publish. CI checks each platform tarball
against the registry integrity hash before publishing the loader. If a
publish fails, rerun the failed publish job with the original artifacts.

Configure npm trusted publishing for the loader and each native package
using this repository, workflow `release.javascript.yml` and GitHub
environment `npm`. Restrict the environment to release tags.

## First npm release

Trusted publishing requires existing packages. For the first release,
start a tagged publish run and hold the `npm` environment for approval.
Download `npm-release` from that run. With an authenticated maintainer
account, run `npm publish <tarball> --access public --ignore-scripts` once
for each missing platform package.

- [ ] `datalevin-node-linux-x64`
- [ ] `datalevin-node-linux-arm64`
- [ ] `datalevin-node-darwin-arm64`
- [ ] `datalevin-node-win32-x64`

Check each with `npm view <name>@<version> dist.integrity`, configure its
trusted publisher, then approve the waiting job. If it already failed,
rerun only that job. CI compares the original tarballs with the registry
before publishing `datalevin-node`. Rebuilding can change the hashes.

## Local verification

The loader package `datalevin-node` depends on a version-matched native
package for each supported platform. Each native package contains the
Node-API addon and the GraalVM image. Build each target on its own runner
with Node.js 20+, Python 3, Rust, Clojure CLI, GraalVM 25 and a native
toolchain. Set `GRAALVM_HOME` to the build JDK.

```sh
clojure -T:build native-library
./script/deploy-javascript --dry-run
```

The script runs the tests and produces two tarballs under
`bindings/javascript`. It installs both into a temporary project offline,
with install scripts disabled, and runs Datalog and KV operations.
To repeat the smoke test, pass the loader tarball path to
`./script/test-javascript-package`. Keep the platform tarball beside it.

Use the CI workflow for releases. The local script without `--dry-run`
publishes only the host binary and checks registry availability of the
remaining platforms before attempting to publish the loader.
