"""Check Java release polling without contacting Central or building jars."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


DEPLOYMENT = "00000000-1111-2222-3333-444444444444"


class DeploymentPollingTest(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        root = Path(workspace.name)
        tools = root / "script"
        tools.mkdir()
        self.script = tools / "deploy-java"
        shutil.copy(Path(__file__).with_name("deploy-java"), self.script)
        self.log = root / "calls"
        self.log.touch()
        self.responses = root / "responses"
        (root / "project.clj").write_text('(def version "1.0")\n')
        curl = tools / "curl"
        curl.write_text(r"""#!/bin/bash
read -r header
[[ "$header" == "Authorization: Bearer fixture" ]] || exit 1
case "${!#}" in
  */upload?publishingType=AUTOMATIC)
    echo upload >> calls
    echo "$DEPLOYMENT"
    exit 0 ;;
  */status?id="$DEPLOYMENT") echo status >> calls ;;
  *) echo unexpected >> calls; exit 1 ;;
esac
response=$(sed -n "$(grep -c status calls)p" responses)
case "$response" in
  dns) exit 6 ;;
  timeout) exit 28 ;;
  [0-9]*) printf '\n%s' "$response"; exit 22 ;;
  *) printf '{"deploymentState":"%s"}\n200' "$response" ;;
esac
""")
        curl.chmod(0o755)
        build = tools / "clojure"
        build.write_text("""#!/bin/bash
echo build >> calls
mkdir -p target/java-central
touch target/java-central/datalevin-java-1.0-central-bundle.zip
""")
        build.chmod(0o755)

    def poll(self, *responses, resume=True):
        self.responses.write_text("\n".join(responses) + "\n")
        args = ["--status", DEPLOYMENT] if resume else []
        return subprocess.run(
            [self.script, *args],
            env={
                "PATH": f"{self.script.parent}:/usr/bin:/bin",
                "DEPLOYMENT": DEPLOYMENT,
                "SONATYPE_CENTRAL_BEARER_TOKEN": "fixture",
                "SONATYPE_CENTRAL_POLL_INTERVAL": "0",
                "SONATYPE_CENTRAL_MAX_POLLS": str(len(responses)),
            },
            capture_output=True, text=True, timeout=10,
        )

    def test_dns_failure_after_upload_does_not_repeat_upload(self):
        result = self.poll("PUBLISHING", "dns", "PUBLISHED", resume=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.log.read_text().splitlines(),
                         ["build", "upload", "status", "status", "status"])

    def test_resume_after_transient_failures(self):
        result = self.poll("PUBLISHING", "dns", "timeout", "503", "PUBLISHED")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("PUBLISHED", result.stdout)
        self.assertEqual(self.log.read_text().splitlines(), ["status"] * 5)

    def test_exhausted_polls_include_resume_command(self):
        result = self.poll("dns", "429")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"--status {DEPLOYMENT}", result.stderr)
        self.assertEqual(self.log.read_text().splitlines(), ["status"] * 2)

    def test_permanent_errors_stop_immediately(self):
        for error in ("401", "FAILED"):
            with self.subTest(error=error):
                self.log.write_text("")
                result = self.poll(error, "PUBLISHED")
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.log.read_text().splitlines(), ["status"])
