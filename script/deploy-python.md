# Releasing the Python binding

## Release from CI

Run **Python Package** (`release.python.yml`) on the version tag. The default
dry run builds optimized images for all four platforms, repairs the Linux
wheels with `auditwheel` in manylinux 2.28 containers, tests the packages
and collects the wheels in `pypi-release`. Review the sizes in the prepare
job. Enable **publish** on the same tag to build, test and publish all four
wheels together. A tag must match the package version exactly.

Configure a PyPI trusted publisher for this repository, workflow
`release.python.yml` and GitHub environment `pypi`. Restrict the environment
to release tags. The prepare job estimates storage from PyPI's public
file list and warns at 8 GB. Check the actual limit on the project settings
page. At 89 MB per wheel, four wheels add about 356 MB per release. Request a
[project storage limit increase](https://docs.pypi.org/project-management/storage-limits/)
well before the remaining allowance drops below the next few releases.

## Local verification

Build a wheel for the host OS and CPU with CPython 3.10+, Rust, Clojure
CLI, GraalVM 25 and a native toolchain. Set `GRAALVM_HOME` to the build JDK.
Use an image built from the release checkout.

```sh
clojure -T:build native-library
./script/deploy-python --dry-run
```

The script creates a CPython stable ABI wheel in `bindings/python/dist`.
It installs the wheel into a new virtual environment without dependency
downloads, clears engine overrides and runs Datalog and KV operations.
Use `--python <path>` to select an interpreter. To repeat the smoke test,
pass the exact wheel path to `./script/test-python-package`.

Build release images without `:quick true`. For Linux distribution, verify
the wheel's shared-library dependencies and manylinux tag with `auditwheel`
and run `./script/test-python-package` on the repaired wheel. This also
checks the glibc versions of the libraries JavaCPP extracts on first open.
Install binutils for `readelf`. A plain `linux_*` wheel is suitable for
local testing. Follow the [native release checklist](deploy-packages.md#native-release-checklist)
before uploading.

Run `./script/deploy-python --testpypi` for TestPyPI or
`./script/deploy-python --pypi` for PyPI on platforms with a publishable
wheel tag. Provide credentials through `TWINE_USERNAME` and `TWINE_PASSWORD`.
The script uploads only wheels created by that invocation.
