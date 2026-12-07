import json
import subprocess
import sys
import aetherdata

def test_diagnostic():
    result = aetherdata.doctor()
    assert result["diagnostic"]["rows"] == 2
    assert result["diagnostic"]["observed_count"] == 1
    assert result["diagnostic"]["fields"][1]["type"] == "int64"
    assert result["diagnostic"]["numpy_sum"] == 1

def test_cli():
    p = subprocess.run([sys.executable, "-m", "aetherdata.cli", "doctor", "--json"],
                       check=True, capture_output=True, text=True)
    assert json.loads(p.stdout)["diagnostic"] == aetherdata.doctor()["diagnostic"]
