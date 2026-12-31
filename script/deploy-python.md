# Releasing the Python binding

Build a wheel on each target OS and CPU with CPython 3.10+, Rust, Clojure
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

The package workflow builds and tests platform artifacts without publishing.
Build release images without `:quick true`. For Linux distribution, verify
the wheel's shared-library dependencies and manylinux tag with `auditwheel`
before uploading. A plain `linux_*` wheel is suitable for local testing.

Run `./script/deploy-python --testpypi` for TestPyPI or
`./script/deploy-python --pypi` for PyPI on platforms with a publishable
wheel tag. Provide credentials through `TWINE_USERNAME` and `TWINE_PASSWORD`.
The script uploads only wheels created by that invocation.
