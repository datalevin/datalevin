# Package Release

This document covers the release flow for packages outside the existing
Clojars embedded/core deploy script:

- `org.datalevin/datalevin-java` and `org.datalevin/datalevin-java-server` to
  Maven Central
- `datalevin-node` to npm
- `datalevin` to PyPI or TestPyPI

The embedded/core Clojars release remains handled by `script/deploy` or
`script/deploy-embedded`.

Use the [Python](deploy-python.md) and [Node.js](deploy-javascript.md)
release workflows to publish the full platform matrix.

## Native release checklist

- [ ] Release `dtlvnative` first. Confirm both Linux JNI jobs passed on
  manylinux 2.28 and both new platform JARs are available from Clojars.
- [ ] Update the platform dependencies together in `deps.edn` and
  `project.clj`. Verify the optimized package builds on all four platforms.
- [ ] For the first npm release, [create the four platform packages](deploy-javascript.md#first-npm-release)
  and configure trusted publishing before releasing the loader.
- [ ] Verify the repaired wheels and npm tarballs from the tagged builds.
  Publish through the language workflows.

## Local Orchestration

Python wheels and Node.js native packages are platform-specific. Build the
release image first with `clojure -T:build native-library`. Follow the
[Python](deploy-python.md) and [Node.js](deploy-javascript.md) instructions
for each target. The Java artifacts have their own release workflow.

Dry-run all packages:

```bash
./script/deploy-packages --dry-run
```

Publish local artifacts only:

```bash
./script/deploy-packages
```

Useful variants:

```bash
./script/deploy-packages --java-user-managed
./script/deploy-packages --python-testpypi
./script/deploy-packages --npm-tag next
./script/deploy-packages --skip-java
```

The script forwards credentials and package-specific options to the underlying
scripts:

- `script/deploy-java` uses `SONATYPE_CENTRAL_*` and optional `JAVA_GPG_*`.
- `script/deploy-javascript` uses npm auth, usually `NODE_AUTH_TOKEN` or an
  existing `npm login`.
- `script/deploy-python` uses `TWINE_USERNAME` and `TWINE_PASSWORD`.
