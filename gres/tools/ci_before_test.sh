#!/usr/bin/env bash
# Install a matched server and extensions for the disposable test database.
set -euo pipefail
# Development and ASan sync the local gometry source for the PostGIS extra.
# Ordinary Gres builds and profile training do not build that extra.
if [[ ${1:-} == --from-source ]]; then
  bash "$(dirname "$0")/../../gometry/tools/ci_before_build.sh"
fi
postgres=19.0
postgis=3.7.1
major=${postgres%%.*}
case "${RUNNER_OS:?}" in
  Linux)
    # Ubuntu snapshots older releases. Use the signed PGDG archive for the server,
    # its headers, and extensions on both runner architectures.
    # shellcheck source=/dev/null
    codename=$(. /etc/os-release; printf '%s' "$VERSION_CODENAME")
    key=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc
    sudo install -d "$(dirname "$key")"
    sudo curl -fsSLo "$key" https://www.postgresql.org/media/keys/ACCC4CF8.asc
    sudo tee /etc/apt/sources.list.d/pgdg.sources >/dev/null <<EOF
Types: deb
URIs: https://apt.postgresql.org/pub/repos/apt
Suites: $codename-pgdg
Components: main
Signed-By: $key
EOF
    bindir="/usr/lib/postgresql/$major/bin"
    extensiondir="/usr/share/postgresql/$major/extension"
    packages=("postgresql-$major" "postgresql-$major-postgis-3")
    if [[ ${1:-} != --training ]]; then
      packages+=("postgresql-server-dev-$major" "postgresql-$major-pgvector" libkrb5-dev libssl-dev openssl pgbouncer)
    fi
    sudo apt-get update -qq
    sudo apt-get install -y --no-install-recommends "${packages[@]}"
    if [[ ${1:-} != --training ]]; then
      # Build the disposable OAuth validator against the exact server under test.
      validator="$RUNNER_TEMP/gres-test-oauth.so"
      read -r -a cppflags <<< "$("$bindir/pg_config" --cppflags)"
      cc -shared -fPIC "${cppflags[@]}" -isystem "$("$bindir/pg_config" --includedir-server)" \
        "$(dirname "$0")/../tests/fixtures/oauth_validator.c" -o "$validator"
      echo "GRES_TEST_OAUTH_VALIDATOR=$validator" >> "$GITHUB_ENV"
    fi
    ;;
  macOS)
    # Runner images can carry a formula catalog older than the required PostGIS bottle.
    brew update
    brew install "postgresql@$major" postgis pgvector openssl@3 pgbouncer
    bindir="$(brew --prefix "postgresql@$major")/bin"
    extensiondir="$("$bindir/pg_config" --sharedir)/extension"
    echo "$(brew --prefix openssl@3)/bin" >> "$GITHUB_PATH"
    ;;
  Windows)
    # OSGeo still distributes 3.7.0 for PostgreSQL 19 on Windows.
    postgis=3.7.0
    # Keep the opening tests on one worker: work stealing starts overlapping
    # pg_basebackup copies even with a module-scoped standby fixture.
    echo "PYTEST_ADDOPTS=${PYTEST_ADDOPTS:+$PYTEST_ADDOPTS }--dist=loadfile" >> "$GITHUB_ENV"
    # Use the EDB server and its matching Windows PostGIS distribution.
    root="$(cygpath -u "$RUNNER_TEMP")/gres-pg$major"
    mkdir -p "$root"
    (
      cd "$root"
      curl -fsSLo postgres.zip "https://get.enterprisedb.com/postgresql/postgresql-$postgres-1-windows-x64-binaries.zip"
      curl -fsSLo postgis.zip "https://download.osgeo.org/postgis/windows/pg$major/postgis-bundle-pg$major-${postgis}x64.zip"
      sha256sum -c <<'HASHES'
bc397f1e58f018e364262074c2e9d960f6169e7436892dbe6e73313d1bb201ff  postgres.zip
a5a3d6b6085cd3cb014e76eb8c91b7b53b11353c126e320a31b1c968d18e9a19  postgis.zip
HASHES
      # Extract the server last so its own TLS and compression DLLs win.
      /c/Windows/System32/tar.exe -xf postgis.zip --strip-components 1 '*/bin/*' '*/lib/*' '*/share/*'
      /c/Windows/System32/tar.exe -xf postgres.zip --strip-components 1 'pgsql/bin/*' 'pgsql/lib/*' 'pgsql/share/*'
      rm postgres.zip postgis.zip
    )
    bindir="$root/bin"
    extensiondir="$root/share/extension"
    for file in "$bindir/"{postgres,initdb,pg_ctl}.exe "$root/lib/postgis-3.dll"; do
      [[ -f $file ]] || { echo "Missing archive member: $file" >&2; exit 1; }
    done
    ;;
  *) echo "Unsupported runner: $RUNNER_OS" >&2; exit 1 ;;
esac
version="$("$bindir/initdb" --version)"
version=${version%$'\r'}
printf '%s\n' "$version"
# Verify the exact server and extension supplied by each package source.
if [[ $version != "initdb (PostgreSQL) $postgres" && $version != "initdb (PostgreSQL) $postgres "* ]]; then
  echo "Expected PostgreSQL $postgres, got $version" >&2
  exit 1
fi
if ! awk -F "'" -v version="$postgis" '/^default_version[[:space:]]*=/ { found = $2 == version } END { exit !found }' \
  "$extensiondir/postgis.control"; then
  echo "Expected PostGIS $postgis in $extensiondir/postgis.control" >&2
  exit 1
fi
if [[ $RUNNER_OS != Windows && ${1:-} != --training ]]; then
  echo 'GRES_TEST_REQUIRE_PGVECTOR=1' >> "$GITHUB_ENV"
fi
if [[ $RUNNER_OS == Windows ]]; then cygpath -w "$bindir"; else printf '%s\n' "$bindir"; fi >> "$GITHUB_PATH"
