"""Build a platform wheel containing the ABI3 extension and native engine."""

from pathlib import Path
import subprocess
import sys

from setuptools import Extension, setup
from setuptools.command.build_ext import build_ext

ROOT = Path(__file__).resolve().parents[2]


class NativeExtension(build_ext):
    def build_extension(self, ext):
        dest = Path(self.get_ext_fullpath(ext.name)).resolve()
        subprocess.run([
            sys.executable, str(ROOT / "script/build-native-bindings"),
            "python", "--output", str(dest),
        ], check=True)

    def copy_extensions_to_source(self):
        # Editable installs load both files from the source package.
        from runpy import run_path
        install = run_path(str(ROOT / "script/build-native-bindings"))["install"]
        package = Path(self.build_lib) / "datalevin"
        dest = ROOT / "bindings/python/src/datalevin"
        for ext in self.extensions:
            name = Path(self.get_ext_filename(ext.name)).name
            install(package / name, dest / name)
        for image in package.glob("libdatalevin.*"):
            install(image, dest / image.name)


setup(
    ext_modules=[Extension("datalevin._rust", sources=[], py_limited_api=True)],
    cmdclass={"build_ext": NativeExtension},
    options={"bdist_wheel": {"py_limited_api": "cp310"}},
)
