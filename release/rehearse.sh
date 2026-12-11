#!/bin/sh
# Tries a published version of the @hhs3 packages the way their users get them. RELEASING.md
# says when to run it.
#
#   sh release/rehearse.sh <version> [<registry>] [<folder>]
#
# <registry> is the local one, http://localhost:4873, unless given: give
# https://registry.npmjs.org/ to check a release. Everything goes in <folder>, by default
# ~/hhs3-rehearsal/<version>. It must not exist yet, and no folder above it may have a
# node_modules, where Node would find packages that the installs lack. Keep its path short:
# a host's socket goes in it, and macOS limits a socket path to 103 bytes.
#
# Each check prints ok or FAILED with its log, and the script exits 1 if any failed.

set -u
if [ $# -lt 1 ] || [ $# -gt 3 ]; then
    echo 'usage: sh release/rehearse.sh <version> [<registry>] [<folder>]' >&2
    exit 2
fi
version=$1
registry=${2:-http://localhost:4873}
dir=${3:-$HOME/hhs3-rehearsal/$version}
case $dir in /*) ;; *) dir=$PWD/$dir ;; esac

if [ -e "$dir" ]; then
    echo "rehearse: $dir exists; remove it, or name another folder" >&2
    exit 2
fi
socket=$dir/app/hosts/default/run/rhost.sock
if [ ${#socket} -gt 103 ]; then
    echo "rehearse: the host's socket would be $socket, ${#socket} bytes; name a folder with a shorter path" >&2
    exit 2
fi
up=$(dirname "$dir")
while :; do
    if [ -e "$up/node_modules" ]; then
        echo "rehearse: $up has a node_modules; use a folder outside it" >&2
        exit 2
    fi
    [ "$up" = / ] && break
    up=$(dirname "$up")
done
mkdir -p "$dir/logs" || exit 2

export RDB_HOME="$dir/rdbhome"   # a scratch keystore, never ~/.rdb
tools=$dir/tools/bin
failures=0

# check <what it shows> <log name> <command...>
check() {
    what=$1
    log=$dir/logs/$2.log
    shift 2
    if "$@" >"$log" 2>&1; then
        echo "ok      $what"
    else
        echo "FAILED  $what (see $log)"
        failures=$((failures + 1))
    fi
}

# The tools, installed globally into a folder of their own: a plain npm install -g would
# replace the commands of a checkout's npm link, or refuse to.
install_tools() {
    out=$(npm install -g --prefix "$dir/tools" --registry "$registry" --no-audit --no-fund "@hhs3/rdb_tools@$version" 2>&1)
    code=$?
    printf '%s\n' "$out"
    [ $code -eq 0 ] || return 1
    case $out in
        *install-scripts* | *allow-scripts*) echo 'an install script ran or was blocked'; return 1 ;;
    esac
}

same_versions() {
    npm ls -g --prefix "$dir/tools" --all --json | node -e '
        let text = "";
        process.stdin.on("data", (d) => { text += d; }).on("end", () => {
            const want = process.argv[1];
            let count = 0;
            const other = [];
            const walk = (deps) => {
                for (const [name, dep] of Object.entries(deps ?? {})) {
                    if (name.startsWith("@hhs3/")) {
                        count++;
                        if (dep.version !== want) other.push(`${name}@${dep.version}`);
                    }
                    walk(dep.dependencies);
                }
            };
            walk(JSON.parse(text).dependencies);
            console.log(`${count} @hhs3 packages; ${other.length ? `not at ${want}: ${other.join(", ")}` : `all at ${want}`}`);
            process.exit(count && !other.length ? 0 : 1);
        });' "$version"
}

run_tools() {
    "$tools/rdb" --help && "$tools/rkeys" list
}

# A key, a catalog release, an app and a host, which starts, reports and stops: rhost start
# relaunches itself, which a global install has to allow.
release_and_host() (
    export PATH="$tools:$PATH" REHEARSAL_PASSPHRASE=rehearsal
    cd "$dir" || exit 1
    stop_host() { rhost --app app stop default; }
    echo rehearsal | rkeys create dev --passphrase-stdin &&
        mkdir repo &&
        (cd repo && rpack init editor --key dev && rpack new 1.0.0) &&
        (cd repo/work/1.0.0 && rpack build && echo rehearsal | rpack release --passphrase-stdin) &&
        rhost --app app init --release repo/releases/editor-1.0.0-*.rpack &&
        rhost --app app create --key dev --mesh '{"scope":"localhost"}' --passphrase-env REHEARSAL_PASSPHRASE &&
        rhost --app app start || exit 1
    rhost --app app status | grep '^running   pid ' || { stop_host; exit 1; }
    stop_host && rhost --app app status | grep '^running   stopped'
)

# An app's repository with the tools as a devDependency and the allowScripts entry the
# docs ask for, installed again from its lockfile with neither Python nor make on the PATH.
app_lockfile_install() (
    mkdir "$dir/nodebin" "$dir/app-repo" || exit 1
    ln -s "$(command -v node)" "$dir/nodebin/node" && ln -s "$(command -v npm)" "$dir/nodebin/npm" || exit 1
    cd "$dir/app-repo" &&
        npm init -y >/dev/null &&
        npm pkg set allowScripts.better-sqlite3=false --json &&
        npm install --save-dev --registry "$registry" --no-audit --no-fund "@hhs3/rdb_tools@$version" &&
        rm -rf node_modules &&
        PATH="$dir/nodebin:/bin" npm ci --no-audit --no-fund &&
        ./node_modules/.bin/rdb --help
)

# One package installed alone, then imported: an undeclared dependency that a full install
# brings anyway shows up here.
import_alone() (
    package=$1
    mkdir "$dir/import-$package" && cd "$dir/import-$package" &&
        npm init -y >/dev/null &&
        npm pkg set type=module &&
        npm install --registry "$registry" --no-audit --no-fund "@hhs3/$package@$version" &&
        node -e "import('@hhs3/$package').then((m) => console.log(Object.keys(m).length + ' exports'))"
)

# One package installed alone, then its type declarations compiled the strict way an app
# may: skipLibCheck false, so a declaration that imports an undeclared package fails.
# types_alone <package> <compiler options> [<more packages>]
types_alone() (
    package=$1
    options=$2
    shift 2
    mkdir "$dir/types-$package" && cd "$dir/types-$package" &&
        npm init -y >/dev/null &&
        npm pkg set type=module &&
        npm install --registry "$registry" --no-audit --no-fund "@hhs3/$package@$version" typescript "$@" &&
        printf '%s\n' "{\"compilerOptions\": {\"strict\": true, \"skipLibCheck\": false, \"module\": \"nodenext\", \"moduleResolution\": \"nodenext\", \"target\": \"es2022\", \"noEmit\": true, $options}, \"files\": [\"index.ts\"]}" >tsconfig.json &&
        printf '%s\n' "import * as pkg from '@hhs3/$package';" 'export type Pkg = typeof pkg;' >index.ts &&
        ./node_modules/.bin/tsc -p .
)

node_types='"lib": ["es2022"], "types": ["node"]'
browser_types='"lib": ["es2022", "dom"], "types": []'

echo "rehearsing @hhs3 $version from $registry in $dir"
check 'the tools install globally, with no install script' tools-install install_tools
check "their @hhs3 dependencies are all at $version" tools-versions same_versions
check 'rdb --help and rkeys list run' tools-run run_tools
check 'rkeys, rpack and rhost: a key, a release, a host started, queried and stopped' release-and-host release_and_host
check 'an app repository with the allowScripts entry installs from its lockfile without Python' app-lockfile-install app_lockfile_install
for package in mesh_tracker_client mesh_tracker rdb_react; do
    check "$package, installed alone, imports" "import-$package" import_alone "$package"
done
check 'mesh_ws, installed alone, type-checks' types-mesh_ws types_alone mesh_ws "$node_types" @types/node
check 'rhost_client_node, installed alone, type-checks' types-rhost_client_node types_alone rhost_client_node "$node_types" @types/node
check 'rhost_browser, installed alone, type-checks' types-rhost_browser types_alone rhost_browser "$browser_types"

if [ $failures -gt 0 ]; then
    echo "$failures checks failed"
    exit 1
fi
echo 'all checks passed'
