#!/usr/bin/env python3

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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import os
import subprocess

from pathlib import Path

class Server():
    def __init__(self, binpath, log_dir):
        self.binpath = binpath
        self.log_dir = log_dir / "server"
        self.env = dict(os.environ, ZOO_LOG_DIR=str(self.log_dir))
    def __enter__(self):
        self.log_dir.mkdir(parents=True, exist_ok=True)
        subprocess.run([f'{self.binpath}', 'start'], check=True, env=self.env)
        return self
    def __exit__(self, type, value, traceback):
        subprocess.run([f'{self.binpath}', 'stop'], check=True, env=self.env)

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--server', help="basepath to zk server", required=True)
    parser.add_argument('--client', help="basepath to zk client", required=True)
    parser.add_argument('--log-dir', help="directory for client and server logs",
                        type=Path, default=Path("connectivity-logs"))

    args = parser.parse_args()
    
    server_basepath = Path(args.server).absolute()
    server_binpath = server_basepath / "bin" / "zkServer.sh"
    assert server_binpath.exists(), f"server binpath not exist: {server_binpath}"
    client_basepath = Path(args.client).absolute()
    client_binpath = client_basepath / "bin" / "zkCli.sh"
    assert client_binpath.exists(), f"client binpath not exist: {client_binpath}"

    log_dir = args.log_dir.absolute()
    with Server(server_binpath, log_dir):
        client_log = log_dir / "client.log"
        with client_log.open("w") as output:
            result = subprocess.run([f'{client_binpath}', 'sync', '/'],
                                    stdout=output, stderr=subprocess.STDOUT)
        output = client_log.read_text()
        print(output, end="", flush=True)
        result.check_returncode()
        lines = output.splitlines()
        if "Sync is OK" not in lines or any(line.startswith("Sync has failed.") for line in lines):
            raise RuntimeError(f"ZooKeeper sync did not report success; see {client_log}")
