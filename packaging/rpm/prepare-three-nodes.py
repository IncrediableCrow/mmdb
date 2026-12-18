#!/usr/bin/env python3
"""Готовит согласованные конфиги и отдельные сертификаты для A, B и C."""

import argparse
import base64
import ipaddress
import json
import os
import re
import secrets
import shutil
import subprocess
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("directory", type=Path)
parser.add_argument("cluster")
parser.add_argument("hosts", nargs=3, metavar="HOST")
args = parser.parse_args()

if shutil.which("openssl") is None:
    parser.error("установите OpenSSL CLI")
if not re.fullmatch(r"[a-z][a-z0-9_-]{0,47}", args.cluster):
    parser.error("недопустимый cluster_id")
if len(set(args.hosts)) != 3:
    parser.error("нужны три разных DNS-имени или IPv4-адреса")

san_entries = []
for host in args.hosts:
    try:
        san_entries.append(f"IP:{ipaddress.IPv4Address(host)}")
    except ipaddress.AddressValueError:
        if not re.fullmatch(r"[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?", host):
            parser.error(f"недопустимый DNS или IPv4: {host}")
        san_entries.append(f"DNS:{host}")

os.umask(0o077)
root = args.directory.resolve()
root.mkdir(mode=0o700)


def openssl(*arguments):
    subprocess.run(["openssl", *arguments], check=True, cwd=root)


openssl("req", "-x509", "-newkey", "ed25519", "-noenc", "-days", "30",
        "-keyout", "ca.key", "-out", "ca.pem", "-subj", f"/CN=MMDB lab {args.cluster}",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign")
password = base64.b32encode(secrets.token_bytes(20)).decode("ascii")
(root / "bootstrap-password").write_text(password + "\n")
principal = secrets.token_hex(16)
members = [{"id": i, "port": 56430+i, "peer": f"{host}:57431"}
           for i, host in enumerate(args.hosts, 1)]
config_dir = "/etc/mmdb-preview"
for i, san in enumerate(san_entries, 1):
    node = root / f"node-{i}"
    node.mkdir()
    (node / "ca.pem").write_bytes((root / "ca.pem").read_bytes())
    (node / "extensions.cnf").write_text(
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
        "extendedKeyUsage=serverAuth,clientAuth\n"
        f"subjectAltName={san},URI:urn:mmdb:{args.cluster}:{i}\n"
    )
    relative = node.name
    openssl("req", "-new", "-newkey", "ed25519", "-noenc",
            "-keyout", f"{relative}/node.key", "-out", f"{relative}/node.csr",
            "-subj", f"/CN=MMDB member {i}")
    openssl("x509", "-req", "-in", f"{relative}/node.csr", "-CA", "ca.pem",
            "-CAkey", "ca.key", "-CAcreateserial", "-days", "30",
            "-extfile", f"{relative}/extensions.cnf", "-out", f"{relative}/node.pem")
    for role in ("sslclient", "sslserver"):
        openssl("verify", "-purpose", role, "-CAfile", "ca.pem", f"{relative}/node.pem")
    san_type, host = san.split(":", 1)
    selector = "-verify_ip" if san_type == "IP" else "-verify_hostname"
    openssl("verify", selector, host, "-CAfile", "ca.pem", f"{relative}/node.pem")
    config = {
        "profile": "p10-local",
        "cluster_id": args.cluster,
        "dynamic_membership": True,
        "long_history": True,
        "read_trial": True,
        "database": "probe",
        "state_dir": "/var/lib/mmdb-preview/state",
        "ipc_dir": "/var/lib/mmdb-preview/ipc",
        "postgres_prefix": "/opt/mmdb-preview/pg",
        "members": members,
        "tick_ms": 100,
        "operation_ms": 8000,
        "log_level": "info",
        "node": {
            "member": i,
            "ca": f"{config_dir}/ca.pem",
            "certificate": f"{config_dir}/node.pem",
            "key": f"{config_dir}/node.key",
            "principal": principal,
        },
    }
    (node / "config.json").write_text(json.dumps(config, indent=2) + "\n")
