#!/usr/bin/env bash
# Install a matched server and extensions for the disposable test database.
set -euo pipefail
# Development and ASan sync the local gometry source for the PostGIS extra.
# Ordinary Gres builds and profile training do not build that extra.
if [[ ${1:-} == --from-source ]]; then
  bash "$(dirname "$0")/../../gometry/tools/ci_before_build.sh"
fi
case "${RUNNER_OS:?}" in
  Linux)
    # Use the packaged server's binaries, not a separately selected libpq client.
    major=18
    bindir="/usr/lib/postgresql/$major/bin"
    packages=("postgresql-$major" "postgresql-$major-postgis-3")
    install=false
    if [[ ! -x $bindir/initdb || ! -f /usr/share/postgresql/$major/extension/postgis.control ]]; then install=true; fi
    if [[ ${1:-} != --training ]]; then
      packages+=("postgresql-server-dev-$major" "postgresql-$major-pgvector" libkrb5-dev libssl-dev openssl pgbouncer)
      if [[ ! -f /usr/include/postgresql/$major/server/libpq/oauth.h || ! -f /usr/share/postgresql/$major/extension/vector.control || ( ! -f /usr/include/gssapi/gssapi.h && ! -f /usr/include/mit-krb5/gssapi/gssapi.h ) ]] || ! command -v pgbouncer >/dev/null; then install=true; fi
    fi
    if "$install"; then
      sudo apt-get update -qq
      if [[ ${1:-} != --training ]]; then
        # Ubuntu runners may preinstall PostgreSQL from PGDG while leaving only the
        # distro archive enabled; align the binary packages to server-dev's candidate.
        pg_ver="$(apt-cache policy "postgresql-server-dev-$major" | awk '/Candidate:/ { print $2 }')"
        if [[ -n $pg_ver && $pg_ver != "(none)" ]]; then
          aligned=()
          for pkg in "postgresql-$major" "postgresql-client-$major" "postgresql-server-dev-$major" libpq5 libpq-dev; do
            if apt-cache madison "$pkg" | awk '{ print $3 }' | grep -Fxq "$pg_ver"; then
              aligned+=("$pkg=$pg_ver")
            fi
          done
          packages=("${aligned[@]}" "postgresql-$major-postgis-3" "postgresql-$major-pgvector" libkrb5-dev libssl-dev openssl pgbouncer)
        fi
      fi
      sudo apt-get install -y --allow-downgrades --no-install-recommends "${packages[@]}"
    fi
    if [[ ${1:-} == --training ]]; then
      echo "$bindir" >> "$GITHUB_PATH"
      exit 0
    fi
    # Build the disposable OAuth validator against the exact server under test.
    validator="$RUNNER_TEMP/gres-test-oauth.so"
    read -r -a cppflags <<< "$("$bindir/pg_config" --cppflags)"
    cc -shared -fPIC "${cppflags[@]}" -isystem "$("$bindir/pg_config" --includedir-server)" \
      "$(dirname "$0")/../tests/fixtures/oauth_validator.c" -o "$validator"
    echo "GRES_TEST_OAUTH_VALIDATOR=$validator" >> "$GITHUB_ENV"
    ;;
  macOS)
    brew install postgresql@18 postgis pgvector openssl@3 pgbouncer
    bindir="$(brew --prefix postgresql@18)/bin"
    echo "$(brew --prefix openssl@3)/bin" >> "$GITHUB_PATH"
    ;;
  Windows)
    # Use the EDB server and its matching Windows PostGIS distribution.
    root="$(cygpath -u "$RUNNER_TEMP")/gres-pg18"
    mkdir -p "$root"
    (
      cd "$root"
      curl -fsSLo postgres.zip https://get.enterprisedb.com/postgresql/postgresql-18.7-1-windows-x64-binaries.zip
      curl -fsSLo postgis.zip https://download.osgeo.org/postgis/windows/pg18/postgis-bundle-pg18-3.7.0x64.zip
      sha256sum -c <<'HASHES'
ead0bbc27fb678fa24dcf86b738981323042abd073c744103bf7f3aed23f9a33  postgres.zip
c24d2407b4a5b8a7511d8e6f400de0bac8c214d93323b409516eab89bb474077  postgis.zip
HASHES
      # Extract the server last so its own TLS and compression DLLs win.
      /c/Windows/System32/tar.exe -xf postgis.zip --strip-components 1 '*/bin/*' '*/lib/*' '*/share/*'
      /c/Windows/System32/tar.exe -xf postgres.zip --strip-components 1 'pgsql/bin/*' 'pgsql/lib/*' 'pgsql/share/*'
      rm postgres.zip postgis.zip
    )
    bindir="$root/bin"
    ;;
  *) echo "Unsupported runner: $RUNNER_OS" >&2; exit 1 ;;
esac
if [[ $RUNNER_OS == Linux || $RUNNER_OS == macOS ]]; then
  echo 'GRES_TEST_REQUIRE_PGVECTOR=1' >> "$GITHUB_ENV"
fi
"$bindir/initdb" --version
if [[ $RUNNER_OS == Windows ]]; then cygpath -w "$bindir"; else printf '%s\n' "$bindir"; fi >> "$GITHUB_PATH"
