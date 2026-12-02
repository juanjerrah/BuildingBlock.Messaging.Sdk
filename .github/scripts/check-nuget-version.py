#!/usr/bin/env python3
"""Decide se uma versão deve ser publicada no NuGet.

Uso: check-nuget-version.py <versão> <PackageId> [<PackageId> ...]

Consulta todas as versões já publicadas (listadas ou não) de cada pacote no nuget.org
e só aprova a publicação se <versão> for maior (SemVer 2.0) que a maior delas.
Escreve `publish=true|false` e `latest=<versão>` em $GITHUB_OUTPUT.
"""

import json
import os
import re
import sys
import urllib.error
import urllib.request

FEED = "https://api.nuget.org/v3-flatcontainer"
SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)(?:\.(\d+))?(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$")


def parse(version: str):
    match = SEMVER.match(version)
    if not match:
        raise ValueError(f"Versão inválida: {version!r}")
    major, minor, patch, revision, prerelease = match.groups()
    core = (int(major), int(minor), int(patch), int(revision or 0))
    if prerelease is None:
        # Estável é maior que qualquer pré-release da mesma versão
        return core, (1,)
    identifiers = tuple(
        (0, int(part), "") if part.isdigit() else (1, 0, part.lower())
        for part in prerelease.split(".")
    )
    return core, (0, identifiers)


def published_versions(package_id: str) -> list[str]:
    url = f"{FEED}/{package_id.lower()}/index.json"
    try:
        with urllib.request.urlopen(url, timeout=30) as response:
            return json.load(response)["versions"]
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return []
        raise


def main() -> int:
    if len(sys.argv) < 3:
        print(__doc__, file=sys.stderr)
        return 2

    version, package_ids = sys.argv[1], sys.argv[2:]
    candidate = parse(version)

    latest = None
    for package_id in package_ids:
        versions = published_versions(package_id)
        top = max(versions, key=parse, default=None)
        print(f"{package_id}: última versão publicada = {top or '(nenhuma)'}")
        if top and (latest is None or parse(top) > parse(latest)):
            latest = top

    publish = latest is None or candidate > parse(latest)
    if publish:
        print(f"::notice::Versão {version} será publicada (atual: {latest or 'nenhuma'}).")
    else:
        print(f"::notice::Versão {version} não é maior que a publicada ({latest}); publicação ignorada.")

    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as file:
            file.write(f"publish={str(publish).lower()}\n")
            file.write(f"latest={latest or ''}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
