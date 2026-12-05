# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Test publish_snapshot.yml credential boundary and artifact verification."""

import hashlib
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

WORKFLOW = Path(".github/workflows/publish_snapshot.yml")
VARIANTS = (
    "comet-spark-spark3.5_2.12",
    "comet-spark-spark4.0_2.13",
    "comet-spark-spark4.1_2.13",
    "comet-spark-spark4.2_2.13",
)
VERSION = "1.3.0-SNAPSHOT"


def load_checker():
    spec = importlib.util.spec_from_file_location("ci_config", "dev/ci/check-ci-config.py")
    checker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(checker)
    return checker


def extract_step_script(workflow_text, step_name):
    marker = f"      - name: {step_name}\n"
    after = workflow_text.split(marker, 1)[1]
    run_body = after.split("        run: |\n", 1)[1]
    lines = []
    for line in run_body.splitlines():
        if line == "" or line.startswith("          "):
            lines.append(line[10:] if line.startswith("          ") else "")
        else:
            break
    return "\n".join(lines) + "\n"


def make_pom(artifact_id, version, extra=""):
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<project xmlns="http://maven.apache.org/POM/4.0.0">\n'
        "  <modelVersion>4.0.0</modelVersion>\n"
        "  <groupId>org.apache.datafusion</groupId>\n"
        f"  <artifactId>{artifact_id}</artifactId>\n"
        f"  <version>{version}</version>\n"
        f"{extra}"
        "</project>\n"
    )


def write_valid_bundle(root, version=VERSION, extra_pom=""):
    staged = root / "staged-artifacts"
    staged.mkdir(parents=True, exist_ok=True)
    sums = []
    for artifact_id in VARIANTS:
        vdir = staged / artifact_id
        vdir.mkdir()
        base = f"{artifact_id}-{version}"
        files = {
            f"{base}.jar": f"jar-bytes-{artifact_id}".encode(),
            f"{base}.pom": make_pom(artifact_id, version, extra_pom).encode(),
            f"{base}-sources.jar": f"sources-bytes-{artifact_id}".encode(),
            f"{base}-test-sources.jar": f"test-sources-bytes-{artifact_id}".encode(),
        }
        for name, data in files.items():
            (vdir / name).write_bytes(data)
            rel = f"{artifact_id}/{name}"
            digest = hashlib.sha256(data).hexdigest()
            sums.append(f"{digest}  {rel}")
    sums.sort(key=lambda line: line.split("  ", 1)[1])
    (staged / "SHA256SUMS").write_text("\n".join(sums) + "\n", encoding="utf-8", newline="\n")
    return staged


def test_permission_boundary_mutations():
    checker = load_checker()
    original = WORKFLOW.read_text(encoding="utf-8")
    mutations = [
        original.replace(
            "      - name: Build and verify snapshot artifacts\n",
            "      - name: Build and verify snapshot artifacts\n"
            "        env:\n"
            "          NEXUS_USER: ${{ secrets.NEXUS_USER }}\n",
        ),
        original.replace(
            "          NEXUS_USER: ${{ secrets.NEXUS_USER }}\n",
            "          NEXUS_USER: ${{ inputs.dry_run && '' || secrets.NEXUS_USER }}\n",
        ),
        original.replace(
            "    if: ${{ !inputs.dry_run && github.repository == 'apache/datafusion-comet' }}\n",
            "    if: ${{ github.repository == 'apache/datafusion-comet' }}\n",
        ),
        original.replace(
            "    if: ${{ !inputs.dry_run && github.repository == 'apache/datafusion-comet' }}\n",
            "    if: ${{ !inputs.dry_run }}\n",
        ),
        original.replace(
            "            /mvnw\n",
            "            /mvnw\n            /pom.xml\n",
        ),
        original.replace(
            "          sparse-checkout-cone-mode: false\n",
            "",
        ),
        original.replace(
            "      - name: Download verified snapshot artifacts\n",
            "      - name: Cache Maven\n        uses: actions/cache@v6\n"
            "      - name: Download verified snapshot artifacts\n",
        ),
        original.replace(
            "          (cd staged-artifacts && sha256sum -c --strict SHA256SUMS)\n",
            "          true\n",
        ),
        original.replace(
            "      - name: Verify staged artifact bundle\n",
            "      - name: Verify staged artifact bundle\n"
            "        env:\n"
            "          NEXUS_USER: ${{ secrets.NEXUS_USER }}\n",
        ),
        original.replace(
            "              org.apache.maven.plugins:maven-deploy-plugin:3.1.2:deploy-file \\\n",
            "              deploy -DskipTests \\\n",
        ),
        original.replace(
            "        comet-spark-spark4.2_2.13\n",
            "",
        ),
        original.replace(
            "          persist-credentials: false\n",
            "",
            1,
        ),
        original.replace(
            "          path: staged-artifacts\n",
            "          path: .\n",
        ),
    ]
    with tempfile.TemporaryDirectory() as tmp:
        checker.WORKFLOWS = Path(tmp)
        path = checker.WORKFLOWS / "publish_snapshot.yml"
        path.write_text(original, encoding="utf-8")
        assert checker.check_snapshot_permission_boundary(), "original workflow must pass"
        for idx, mutation in enumerate(mutations):
            assert mutation != original, f"mutation {idx} did not modify workflow"
            path.write_text(mutation, encoding="utf-8")
            assert not checker.check_snapshot_permission_boundary(), (
                f"mutation {idx} should have been rejected"
            )


def test_verify_staged_bundle():
    bash = shutil.which("bash")
    if os.name == "nt":
        git_bash = Path(r"C:\Program Files\Git\bin\bash.exe")
        if git_bash.exists():
            bash = str(git_bash)
    assert bash, "bash is required"

    workflow_text = WORKFLOW.read_text(encoding="utf-8")
    verify_script = extract_step_script(workflow_text, "Verify staged artifact bundle")
    env = os.environ.copy()
    env["SNAPSHOT_VARIANTS"] = " ".join(VARIANTS)
    shim_dir = None
    if os.name == "nt":
        shim_dir = tempfile.TemporaryDirectory()
        py = Path(sys.executable).as_posix()
        shim = Path(shim_dir.name) / "python3"
        shim.write_text(f'#!/usr/bin/env bash\nexec "{py}" "$@"\n', encoding="utf-8", newline="\n")
        env["PATH"] = f"{shim_dir.name}{os.pathsep}{env.get('PATH', '')}"

    def run_verify(cwd):
        return subprocess.run(
            [bash, "-c", verify_script],
            cwd=cwd,
            env=env,
            text=True,
            capture_output=True,
        )

    try:
        # 1. Valid 4-variant bundle passes.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_valid_bundle(root)
            res = run_verify(root)
            assert res.returncode == 0, f"expected pass: {res.stdout}\n{res.stderr}"

        # 2. Workspace with pom.xml is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_valid_bundle(root)
            (root / "pom.xml").write_text("<project/>", encoding="utf-8")
            assert run_verify(root).returncode != 0

        # 3. Tampered JAR checksum is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            staged = write_valid_bundle(root)
            jar = staged / VARIANTS[0] / f"{VARIANTS[0]}-{VERSION}.jar"
            jar.write_bytes(b"tampered")
            assert run_verify(root).returncode != 0

        # 4. Unexpected extra file is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            staged = write_valid_bundle(root)
            (staged / "evil.sh").write_text("echo pwned\n", encoding="utf-8")
            assert run_verify(root).returncode != 0

        # 5. Non-SNAPSHOT version is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_valid_bundle(root, version="1.3.0")
            assert run_verify(root).returncode != 0

        # 6. POM declaring <parent> is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_valid_bundle(root, extra_pom="  <parent><groupId>x</groupId></parent>\n")
            assert run_verify(root).returncode != 0

        # 7. POM referencing unpublished comet-common is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_valid_bundle(
                root,
                extra_pom=(
                    "  <dependencies><dependency>"
                    "<groupId>org.apache.datafusion</groupId>"
                    "<artifactId>comet-common-spark4.1_2.13</artifactId>"
                    "</dependency></dependencies>\n"
                ),
            )
            assert run_verify(root).returncode != 0

        # 8. Missing variant is rejected.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            staged = write_valid_bundle(root)
            shutil.rmtree(staged / VARIANTS[-1])
            assert run_verify(root).returncode != 0
    finally:
        if shim_dir is not None:
            shim_dir.cleanup()


if __name__ == "__main__":
    test_permission_boundary_mutations()
    test_verify_staged_bundle()
    print("Snapshot publish boundary and verification checks passed")
