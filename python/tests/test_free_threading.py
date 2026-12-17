"""The driver must load on a free-threaded interpreter without turning the GIL back on.

CPython re-enables the GIL for the whole process when it imports an extension module that does not
declare free-threading support, and only says so with a RuntimeWarning.
"""

import os
import subprocess
import sys
import sysconfig

import pytest
from test_imports import PUBLIC_MODULES


@pytest.mark.skipif(not sysconfig.get_config_var("Py_GIL_DISABLED"), reason="needs a free-threaded build")
def test_import_keeps_the_gil_disabled() -> None:
    # A fresh interpreter: this one may already have the GIL on, or the modules imported.
    imports = "; ".join(f"import {name}" for name in PUBLIC_MODULES)
    code = f"import sys; {imports}; assert not sys._is_gil_enabled(), 'the GIL was enabled'"
    proc = subprocess.run(
        [sys.executable, "-W", "error:The global interpreter lock:RuntimeWarning", "-c", code],
        check=False,
        capture_output=True,
        text=True,
        # PYTHON_GIL=1 or 0 would hide the problem either way.
        env={k: v for k, v in os.environ.items() if k != "PYTHON_GIL"},
    )
    assert proc.returncode == 0, proc.stderr
