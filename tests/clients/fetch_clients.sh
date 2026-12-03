#!/usr/bin/env bash
set -euo pipefail
[[ $# == 1 ]] || { echo "用法: $0 <dir>" >&2; exit 2; }
mkdir -p -- "$1"
cd -- "$1"
mkdir -p dl

fetch() {
  local file=$1 sha=$2 url=$3
  if [[ ! -f "dl/$file" ]]; then
    curl --fail --location --retry 2 --output "dl/$file.part" "$url$file"
    printf '%s  %s\n' "$sha" "dl/$file.part" | sha256sum --check
    mv -- "dl/$file.part" "dl/$file"
  fi
  printf '%s  %s\n' "$sha" "dl/$file" | sha256sum --check
}

mysql84=mysql-8.4.13.1-linux-glibc2.28-x86_64-minimal.tar.xz
mysql97=mysql-9.7.4.1-linux-glibc2.28-x86_64-minimal.tar.xz
jdk=OpenJDK25U-jdk_x64_linux_hotspot_25.0.5.1_2.tar.gz
fetch "$mysql84" 88a70ec3dd9b55a79c0767b352022de95ff9b6ba7db439b6a7577544b4dce160 https://cdn.mysql.com/Downloads/MySQL-8.4/
fetch "$mysql97" ff0efe8e5eb17d9f1b59efcac34bb6037c98244e32d61624d1b4eb20f9ea676c https://cdn.mysql.com/Downloads/MySQL-9.7/
fetch "$jdk" 760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0 https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5.1%2B2/
maven=https://repo1.maven.org/maven2/com/mysql/mysql-connector-j
fetch mysql-connector-j-8.4.0.jar d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5 "$maven/8.4.0/"
fetch mysql-connector-j-9.7.0.jar 0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44 "$maven/9.7.0/"
fetch mysql-connector-j-26.10.0.jar cef70caf532833c9ab8f41f74773ce22c08bf503fad215c9c2ee1e9db87e759e "$maven/26.10.0/"

python3 - "dl/$mysql84" "dl/$mysql97" "dl/$jdk" <<'PY'
import sys
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory

for archive in sys.argv[1:]:
    with tarfile.open(archive) as tar, TemporaryDirectory(dir=".") as staging:
        tar.extractall(staging, filter="data")
        (root,) = Path(staging).iterdir()
        if Path(root.name).exists():
            print(f"已存在 {root.name}，保留现有目录；下载包的校验已通过")
        else:
            root.rename(root.name)
PY
