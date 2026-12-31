# Releasing the Node.js binding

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

For a release, configure npm credentials and run the deploy script on
each target without `--dry-run`. Each invocation publishes the platform
package first. The last invocation publishes the loader once all of its
optional dependencies are available in the registry. Run the final publish
step on one machine to avoid races. If registry visibility is delayed,
verify the dependencies before publishing the loader tarball manually.
Use `--tag`, `--otp` and `--provenance` as appropriate for the registry.
