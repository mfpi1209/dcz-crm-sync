"""Executa o harness Node do consultor interno em "Editar consultores" (bwipo_comercial.js)."""

import os
import shutil
import subprocess
import unittest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@unittest.skipUnless(shutil.which("node"), "node não instalado")
class ConsultorInternoJsTest(unittest.TestCase):
    def test_harness(self):
        r = subprocess.run(["node", os.path.join(RAIZ, "tests", "js", "consultor_interno_harness.js")],
                           capture_output=True, text=True, timeout=60, encoding="utf-8")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)


if __name__ == "__main__":
    unittest.main()
