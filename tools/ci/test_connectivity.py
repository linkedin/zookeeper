# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class ConnectivityTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.server = self.root / "server"
        self.client = self.root / "client"
        self.env = dict(os.environ, TEST_SYNC_OUTPUT="Sync is OK\n",
                        TEST_SYNC_EXIT="0", TEST_SERVER_START_EXIT="0",
                        TEST_SERVER_STOP_EXIT="0",
                        ZOO_LOG_DIR=str(self.root / "ambient-logs"))
        self.attempt = 0
        self.write_launcher(self.server, "zkServer.sh", """#!/usr/bin/env python3
import os
import sys
from pathlib import Path
logs = Path(os.environ["ZOO_LOG_DIR"])
logs.mkdir(parents=True, exist_ok=True)
with (logs / "server.log").open("a") as output:
    print(sys.argv[1], file=output)
sys.exit(int(os.environ["TEST_SERVER_" + sys.argv[1].upper() + "_EXIT"]))
""")
        self.write_launcher(self.client, "zkCli.sh", """#!/usr/bin/env python3
import os
import sys
assert sys.argv[1:] == ["sync", "/"]
sys.stdout.write(os.environ["TEST_SYNC_OUTPUT"])
sys.stderr.write("client stderr\\n")
sys.exit(int(os.environ["TEST_SYNC_EXIT"]))
""")

    def write_launcher(self, base, name, source):
        path = base / "bin" / name
        path.parent.mkdir(parents=True)
        path.write_text(source)
        path.chmod(0o755)

    def run_connectivity(self):
        self.attempt += 1
        logs = self.root / f"logs {self.attempt}"
        result = subprocess.run(
            [sys.executable, str(Path(__file__).with_name("test-connectivity.py")),
             "--server", str(self.server), "--client", str(self.client),
             "--log-dir", str(logs)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            env=self.env, timeout=10)
        return result, logs

    def assert_logs_and_stop(self, result, logs):
        client_output = (logs / "client.log").read_text()
        self.assertIn(self.env["TEST_SYNC_OUTPUT"], client_output)
        self.assertIn("client stderr", client_output)
        self.assertIn(client_output, result.stdout)
        self.assertEqual("start\nstop\n", (logs / "server" / "server.log").read_text())

    def test_success_preserves_logs_and_stops_server(self):
        result, logs = self.run_connectivity()
        self.assertEqual(0, result.returncode, result.stdout)
        self.assert_logs_and_stop(result, logs)

    def test_rejects_failed_missing_or_conflicting_sync_with_zero_exit(self):
        for output in ("Sync has failed. rc=-4\n", "",
                       "Sync is OK\nSync has failed. rc=-4\n"):
            with self.subTest(output=output):
                self.env["TEST_SYNC_OUTPUT"] = output
                result, logs = self.run_connectivity()
                self.assertNotEqual(0, result.returncode)
                self.assertIn("sync did not report success", result.stdout)
                self.assert_logs_and_stop(result, logs)

    def test_nonzero_client_exit_is_not_masked_by_success_output(self):
        self.env["TEST_SYNC_EXIT"] = "7"
        result, logs = self.run_connectivity()
        self.assertNotEqual(0, result.returncode)
        self.assert_logs_and_stop(result, logs)

    def test_start_failure_preserves_server_log(self):
        self.env["TEST_SERVER_START_EXIT"] = "8"
        result, logs = self.run_connectivity()
        self.assertNotEqual(0, result.returncode)
        self.assertEqual("start\n", (logs / "server" / "server.log").read_text())
        self.assertFalse((logs / "client.log").exists())

    def test_stop_failure_is_not_masked_by_successful_sync(self):
        self.env["TEST_SERVER_STOP_EXIT"] = "9"
        result, logs = self.run_connectivity()
        self.assertNotEqual(0, result.returncode)
        self.assert_logs_and_stop(result, logs)


if __name__ == "__main__":
    unittest.main()
