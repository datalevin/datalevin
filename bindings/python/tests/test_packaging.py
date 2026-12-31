from pathlib import Path
import runpy
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]


def test_wheel_has_an_abi3_native_extension():
    with patch("setuptools.setup") as setup:
        runpy.run_path(str(ROOT / "setup.py"))
    config = setup.call_args.kwargs
    [extension] = config["ext_modules"]
    assert extension.name == "datalevin._rust"
    assert extension.py_limited_api
    assert config["options"]["bdist_wheel"]["py_limited_api"] == "cp310"


def test_no_bridge_dependency_or_jar_package_data():
    project = (ROOT / "pyproject.toml").read_text()
    assert "jpype" not in project.lower()
    assert ".jar" not in project
