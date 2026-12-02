#!/usr/bin/env python3
"""Provision the disposable ClusterIT metadata service before any IGinX node starts."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess


def configure(backend, root=Path(".")):
    homes = sorted((root / "core/target").glob("iginx-core-*/conf/config.properties"))
    if not homes:
        raise RuntimeError("No packaged nodes")
    secret = "cluster-ci-metadata-test-secret"
    common = "internal.secret=cluster-ci-internal-test-secret-32\ninternal.auth=required\nreserved.prefixes=indagent,bigfile,sys.blob\nreserved.accounts=indagent_data_*\n"
    metadata = ("zookeeper.user=cluster_ci\nzookeeper.password=" + secret + "\nzookeeper.acl=creator\n"
                if backend == "zookeeper" else "etcd.user=cluster_ci\netcd.password=" + secret + "\n")
    for config in homes:
        security = config.with_name("security.properties")
        security.write_text(metadata + common, encoding="utf-8")
        if os.name != "nt":
            security.chmod(0o600)
    if backend == "etcd":
        ctl = shutil.which("etcdctl")
        if not ctl:
            raise RuntimeError("etcdctl is required for authenticated ClusterIT")
        environment = dict(os.environ, ETCDCTL_API="3", ETCDCTL_ENDPOINTS="http://127.0.0.1:2379")
        def run(*args):
            subprocess.run([ctl, *args], env=environment, check=True, timeout=30, stdout=subprocess.DEVNULL)
        run("user", "add", "root", "--new-user-password=" + secret)
        run("user", "grant-role", "root", "root")
        run("auth", "enable")
        home = homes[0].parent.parent.resolve()
        environment.update(IGINX_HOME=str(home), IGINX_CONF=str(homes[0].resolve()), IGINX_ETCD_ROOT_PASSWORD=secret)
        for action in ("apply", "check"):
            subprocess.run(["bash", str(home / "sbin/etcd_auth_migrate.sh"), action],
                           env=environment, check=True, timeout=90)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("backend", choices=("zookeeper", "etcd"))
    configure(parser.parse_args().backend)
