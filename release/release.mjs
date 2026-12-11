// Publishes the @hhs3 packages. How to release: RELEASING.md.
//
//   npm run release -- <version> [--registry <url>] [--otp <code>] [--dry-run]
//   npm run release -- set-version <version>
//
// A version with a suffix, such as 0.1.0-pre1, is a prerelease: it goes only to the
// registry --registry names, a local one (npm run registry, release/verdaccio.yaml),
// never to npmjs. A version without one, such as 0.1.0, goes to npmjs, from a commit
// that is on origin/main and was prereleased (it carries a tag v0.1.0-pre*).
//
// Run it in a clean checkout after `npm ci`. It builds, tests, checks every published
// package's imports, packs each one and checks what the tarball holds, tags the commit
// (v<version>; a prerelease's tag stays local) and publishes in dependency order,
// skipping packages the registry already has at <version>, so a failed run can be run
// again. A release pushes its tag. --dry-run stops before tagging and publishing.
//
// set-version gives every workspace module <version> and every internal dependency
// range ^<version>, moves README links pinned to the last release's tag to v<version>,
// and regenerates package-lock.json; the result is committed, and a release of that
// version follows.

import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { builtinModules, createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const NPMJS = 'https://registry.npmjs.org/';
const VERSION = /^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?$/;
const DEP_FIELDS = ['dependencies', 'devDependencies', 'peerDependencies', 'optionalDependencies'];
const RUNTIME_FIELDS = ['dependencies', 'peerDependencies'];
const TARBALL_FILES = new Set(['package.json', 'README.md', 'LICENSE']);

class Stop extends Error {}
let interrupted = false;
const fail = (message) => { throw new Stop(message); };
// The script runs synchronously, so Node handles a Ctrl-C only when its event loop gets a
// turn: each step, publish and promote gives it one, and stops if Ctrl-C came meanwhile.
const checkpoint = async () => {
    await new Promise((resolve) => setImmediate(resolve));
    if (interrupted) fail('interrupted');
};
const step = async (name) => {
    await checkpoint();
    console.log(`\n== ${name}`);
};
const note = (message) => console.log(`   ${message}`);

function run(cmd, args, { cwd = ROOT, capture = false, allowFail = false } = {}) {
    const result = spawnSync(cmd, args, { cwd, encoding: 'utf8', stdio: capture ? ['ignore', 'pipe', 'pipe'] : 'inherit' });
    if (result.error) throw result.error;
    if (result.signal === 'SIGINT' || result.status === 130) {
        interrupted = true;
        fail('interrupted');
    }
    if (result.status !== 0 && !allowFail) {
        const output = capture ? `\n${result.stderr || result.stdout}` : '';
        fail(`${cmd} ${args.join(' ')} failed (${result.signal ?? `exit ${result.status}`})${output}`);
    }
    return result;
}

const git = (...args) => run('git', args, { capture: true }).stdout.trim();

function parseVersion(version) {
    const m = VERSION.exec(version ?? '');
    if (!m) fail(`not a version: ${version} (expected 0.1.0, or 0.1.0-pre1 for a prerelease)`);
    return { version, base: `${m[1]}.${m[2]}.${m[3]}`, prerelease: m[4] !== undefined };
}

function registryUrl(url) {
    try {
        const u = new URL(url);
        return u.href.endsWith('/') ? u.href : `${u.href}/`;
    } catch {
        fail(`not a registry URL: ${url}`);
    }
}

function readModules() {
    const dir = path.join(ROOT, 'modules');
    return fs.readdirSync(dir).sort()
        .filter((folder) => fs.existsSync(path.join(dir, folder, 'package.json')))
        .map((folder) => {
            const file = path.join(dir, folder, 'package.json');
            return { folder, dir: path.join(dir, folder), file, pkg: JSON.parse(fs.readFileSync(file, 'utf8')) };
        });
}

// Rewrites the "version" line and every internal "^<from>" range line of each manifest
// as text, so each file keeps its formatting, then checks the result by parsing it.
function setVersion(modules, from, to) {
    const internal = new Set(modules.map((m) => m.pkg.name));
    const edits = modules.map((m) => {
        let versionLines = 0;
        const lines = fs.readFileSync(m.file, 'utf8').split('\n').map((line) => {
            if (line === `  "version": "${from}",`) {
                versionLines++;
                return `  "version": "${to}",`;
            }
            const dep = /^(\s*)"([^"]+)": "\^([^"]+)"(,?)$/.exec(line);
            if (dep && internal.has(dep[2]) && dep[3] === from) return `${dep[1]}"${dep[2]}": "^${to}"${dep[4]}`;
            return line;
        });
        if (versionLines !== 1) fail(`${m.folder}: expected one top-level line "version": "${from}"`);
        const text = lines.join('\n');
        const pkg = JSON.parse(text);
        for (const field of DEP_FIELDS) {
            for (const [name, range] of Object.entries(pkg[field] ?? {})) {
                if (internal.has(name) && range !== `^${to}`) fail(`${m.folder}: ${field} has ${name} at ${range}, expected ^${from}`);
            }
        }
        return { file: m.file, text };
    });
    for (const { file, text } of edits) fs.writeFileSync(file, text);
    return edits.map((e) => e.file);
}

// Dependencies and peerDependencies come first.
function publishOrder(published) {
    const byName = new Map(published.map((m) => [m.pkg.name, m]));
    const state = new Map();
    const order = [];
    const visit = (m, trail) => {
        if (state.get(m.pkg.name) === 'done') return;
        if (state.get(m.pkg.name) === 'visiting') fail(`dependency cycle: ${[...trail, m.pkg.name].join(' -> ')}`);
        state.set(m.pkg.name, 'visiting');
        for (const field of RUNTIME_FIELDS) {
            for (const name of Object.keys(m.pkg[field] ?? {})) {
                if (byName.has(name)) visit(byName.get(name), [...trail, m.pkg.name]);
            }
        }
        state.set(m.pkg.name, 'done');
        order.push(m);
    };
    for (const m of published) visit(m, []);
    return order;
}

// Every bare import in a published package's dist is a Node builtin, the package itself,
// or one of its dependencies or peerDependencies. In a .d.ts, an imported dependency
// that ships no declarations also needs its @types package among the dependencies; a
// peerDependency doesn't, since the app installs a peer and its types.
function checkImports(modules, published) {
    const ts = createRequire(path.join(ROOT, 'package.json'))('typescript');
    const builtins = new Set([...builtinModules, ...builtinModules.map((b) => `node:${b}`)]);
    const byName = new Map(modules.map((m) => [m.pkg.name, m]));
    const packageName = (spec) => spec.split('/').slice(0, spec.startsWith('@') ? 2 : 1).join('/');
    const typesName = (name) => `@types/${name.startsWith('@') ? name.slice(1).replace('/', '__') : name}`;
    const hasTypesCondition = (x) => !!x && typeof x === 'object' && Object.entries(x).some(([k, v]) => k === 'types' || hasTypesCondition(v));
    const shipsTypes = (m, name) => {
        const dir = [path.join(m.dir, 'node_modules', name), path.join(ROOT, 'node_modules', name)].find((d) => fs.existsSync(path.join(d, 'package.json')));
        if (!dir) fail(`${m.folder}: ${name} is not installed; run npm ci`);
        const pkg = JSON.parse(fs.readFileSync(path.join(dir, 'package.json'), 'utf8'));
        return !!(pkg.types || pkg.typings || hasTypesCondition(pkg.exports) || fs.existsSync(path.join(dir, 'index.d.ts')));
    };
    const walk = (dir, out = []) => {
        for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
            const p = path.join(dir, e.name);
            if (e.isDirectory()) walk(p, out);
            else if (p.endsWith('.js') || p.endsWith('.d.ts')) out.push(p);
        }
        return out;
    };

    const problems = new Set();
    let files = 0;
    for (const m of published) {
        for (const field of RUNTIME_FIELDS) {
            for (const name of Object.keys(m.pkg[field] ?? {})) {
                if (byName.get(name)?.pkg.private) problems.add(`${m.folder}: its ${field} name ${name}, which is private`);
            }
        }
        const runtime = new Set(RUNTIME_FIELDS.flatMap((field) => Object.keys(m.pkg[field] ?? {})));
        const dependencies = new Set(Object.keys(m.pkg.dependencies ?? {}));
        const dist = path.join(m.dir, 'dist');
        if (!fs.existsSync(dist)) fail(`${m.folder} has no dist; the build should have made it`);
        for (const file of walk(dist)) {
            files++;
            const declaration = file.endsWith('.d.ts');
            const info = ts.preProcessFile(fs.readFileSync(file, 'utf8'), true, true);
            const specs = [...info.importedFiles.map((f) => f.fileName), ...info.typeReferenceDirectives.map((t) => `@types/${t.fileName}`)];
            for (const spec of specs) {
                if (spec.startsWith('.') || spec.startsWith('/') || builtins.has(spec) || builtins.has(spec.split('/')[0])) continue;
                const name = packageName(spec);
                const where = path.relative(m.dir, file);
                if (name === m.pkg.name) continue;
                if (!runtime.has(name)) {
                    problems.add(`${m.folder}: ${where} imports ${name}, which is not among its dependencies or peerDependencies`);
                } else if (declaration && dependencies.has(name) && !name.startsWith('@types/') && !shipsTypes(m, name) && !dependencies.has(typesName(name))) {
                    problems.add(`${m.folder}: ${where} imports ${name}, which ships no declarations, and ${typesName(name)} is not among its dependencies`);
                }
            }
        }
    }
    return { problems: [...problems], files };
}

// Each tarball holds only dist/, package.json, the README and LICENSE.
function packAll(published, outDir, version) {
    const tarballs = new Map();
    for (const m of published) {
        const result = run('npm', ['pack', '--json', '--ignore-scripts', '--pack-destination', outDir], { cwd: m.dir, capture: true });
        const info = JSON.parse(result.stdout)[0];
        const files = new Set(info.files.map((f) => f.path));
        const extra = [...files].filter((f) => !f.startsWith('dist/') && !TARBALL_FILES.has(f));
        if (extra.length) fail(`${m.folder}: its tarball would hold ${extra.join(', ')}; only dist/, package.json, README.md and LICENSE may go in`);
        const needed = ['package.json', 'LICENSE', m.pkg.main, ...Object.values(m.pkg.bin ?? {})]
            .filter(Boolean).map((f) => f.replace(/^\.\//, ''));
        const missing = needed.filter((f) => !files.has(f));
        if (missing.length) fail(`${m.folder}: its tarball lacks ${missing.join(', ')}`);
        if (info.version !== version) fail(`${m.folder}: its tarball says version ${info.version}, expected ${version}`);
        if (!files.has('README.md')) note(`${m.folder} has no README (its npm page will be empty)`);
        tarballs.set(m.pkg.name, path.join(outDir, info.filename));
    }
    return tarballs;
}

function notFound(result) {
    return /E404|404 Not Found|is not in this registry/.test(`${result.stderr}\n${result.stdout}`);
}

function registryHas(name, version, registry) {
    const result = run('npm', ['view', `${name}@${version}`, 'version', '--registry', registry], { capture: true, allowFail: true });
    if (result.status === 0) return result.stdout.trim() !== '';
    if (notFound(result)) return false;
    fail(`npm view ${name}@${version} failed:\n${result.stderr}`);
}

function latestOf(name, registry) {
    const result = run('npm', ['view', name, 'dist-tags.latest', '--registry', registry], { capture: true, allowFail: true });
    if (result.status === 0) return result.stdout.trim() || undefined;
    if (notFound(result)) return undefined;
    fail(`npm view ${name} failed:\n${result.stderr}`);
}

function tagCommit(tag) {
    const found = git('tag', '--list', tag);
    return found ? git('rev-list', '-n', '1', tag) : undefined;
}

async function release(target, opts, cleanup) {
    const { version, base, prerelease } = parseVersion(target);
    const registry = registryUrl(opts.registry ?? NPMJS);
    const toNpmjs = new URL(registry).hostname === new URL(NPMJS).hostname;
    const tag = `v${version}`;

    await step('check');
    if (prerelease && toNpmjs) fail(`${version} is a prerelease: give --registry, a local registry (npm run registry), never npmjs`);
    if (!prerelease && !toNpmjs) fail(`${version} is a release, which goes to npmjs; leave out --registry`);
    if (git('status', '--porcelain') !== '') fail('the checkout has changes or untracked files; release from a clean checkout');
    const head = git('rev-parse', 'HEAD');
    if (!prerelease) {
        run('git', ['fetch', '--quiet', 'origin']);
        if (run('git', ['merge-base', '--is-ancestor', 'HEAD', 'origin/main'], { allowFail: true }).status !== 0) {
            fail('HEAD is not on origin/main; release a commit that is on GitHub');
        }
        if (git('tag', '--points-at', 'HEAD', '--list', `v${base}-pre*`) === '') {
            fail(`HEAD has no tag v${base}-pre*; release a commit after a prerelease of it has passed`);
        }
    }
    const tagged = tagCommit(tag);
    if (tagged && tagged !== head) fail(`tag ${tag} exists on another commit (${tagged.slice(0, 7)})`);
    const modules = readModules();
    const declared = [...new Set(modules.map((m) => m.pkg.version))];
    if (declared.length > 1) fail(`the workspace modules declare different versions: ${modules.filter((m) => m.pkg.version !== base).map((m) => `${m.folder} ${m.pkg.version}`).join(', ')}`);
    if (declared[0] !== base) fail(`the workspace modules declare ${declared[0]}, not ${base}; a new version is first committed with npm run release -- set-version ${base}`);
    const published = modules.filter((m) => !m.pkg.private);
    const order = publishOrder(published);
    if (!opts.dryRun) {
        const who = run('npm', ['whoami', '--registry', registry], { capture: true, allowFail: true });
        if (who.status !== 0) fail(`not logged in to ${registry}; run npm ${prerelease ? 'adduser' : 'login'} --registry ${registry}`);
        note(`logged in to ${registry} as ${who.stdout.trim()}`);
    }
    note(`${version} from ${head.slice(0, 7)}: ${published.length} packages to ${registry}`);

    await step('build');
    run('npm', ['run', 'build']);
    await step('test');
    run('npm', ['test']);

    await step('imports');
    const { problems, files } = checkImports(modules, published);
    if (problems.length) fail(`imports that an install from npm would not satisfy:\n${problems.map((p) => `   ${p}`).join('\n')}`);
    note(`${files} files of ${published.length} packages`);

    if (prerelease) {
        await step('version');
        const changed = setVersion(modules, base, version);
        cleanup.push(() => run('git', ['checkout', '--', ...changed]));
        note(`${changed.length} manifests say ${version}, internal ranges ^${version}`);
    }

    await step('license');
    const license = path.join(ROOT, 'LICENSE');
    for (const m of published) {
        const copy = path.join(m.dir, 'LICENSE');
        if (fs.existsSync(copy)) fail(`${m.folder} already has a LICENSE`);
        fs.copyFileSync(license, copy);
        cleanup.push(() => fs.rmSync(copy, { force: true }));
    }

    await step('pack');
    const outDir = fs.mkdtempSync(path.join(os.tmpdir(), 'hhs3-release-'));
    cleanup.push(() => fs.rmSync(outDir, { recursive: true, force: true }));
    const tarballs = packAll(readModules().filter((m) => !m.pkg.private), outDir, version);
    note(`${tarballs.size} tarballs hold only dist/, package.json, the README and LICENSE`);

    const pending = order.filter((m) => !registryHas(m.pkg.name, version, registry));
    note(`${registry} already has ${order.length - pending.length} of them at ${version}`);
    if (opts.dryRun) {
        await step('dry run: stops here');
        note(`would tag ${tag}${prerelease ? ' (local)' : ' and push it'}, and publish ${pending.length} packages:`);
        for (const m of pending) note(`  ${m.pkg.name}`);
        return;
    }

    await step('tag');
    if (tagged) note(`${tag} is already on HEAD`);
    else if (prerelease) git('tag', tag);
    else git('tag', '-a', tag, '-m', `Release ${version}`);

    await step('publish');
    const otp = opts.otp ? ['--otp', opts.otp] : [];
    for (const m of pending) {
        await checkpoint();
        // A package's first version goes to latest; later ones go to next until all are up.
        const distTag = prerelease ? 'next' : latestOf(m.pkg.name, registry) === undefined ? 'latest' : 'next';
        note(`${m.pkg.name}@${version} (${distTag})`);
        run('npm', ['publish', tarballs.get(m.pkg.name), '--registry', registry, '--access', 'public', '--tag', distTag, ...otp], { cwd: outDir });
    }

    if (!prerelease) {
        await step('promote');
        for (const m of order) {
            await checkpoint();
            if (latestOf(m.pkg.name, registry) === version) continue;
            note(`${m.pkg.name}@${version} -> latest`);
            run('npm', ['dist-tag', 'add', `${m.pkg.name}@${version}`, 'latest', '--registry', registry, ...otp]);
        }
        await step('push');
        run('git', ['push', 'origin', tag]);
    }
    await step(`done: ${version}`);
}

function setVersionCommand(target) {
    const { version, prerelease } = parseVersion(target);
    if (prerelease) fail('set-version takes a version without a suffix, such as 0.2.0; prereleases are never committed');
    const modules = readModules();
    const current = [...new Set(modules.map((m) => m.pkg.version))];
    if (current.length !== 1) fail(`the workspace modules declare different versions: ${current.join(', ')}`);
    if (current[0] === version) fail(`the workspace modules already declare ${version}`);
    // A README that links into this repository at the last release's tag, such as rdb's
    // download of its example script, links to the new version's tag, which its release makes.
    const pinned = `/hyperhyperspace/hhs3-ts/v${current[0]}/`;
    const readmes = git('ls-files', '--', 'README.md', '*/README.md').split('\n').filter(Boolean)
        .filter((file) => fs.readFileSync(path.join(ROOT, file), 'utf8').includes(pinned));
    if (git('status', '--porcelain', '--', 'package-lock.json', ...readmes, ...modules.map((m) => path.relative(ROOT, m.file))) !== '') {
        fail('the manifests, package-lock.json or a README to change have uncommitted changes');
    }
    const changed = setVersion(modules, current[0], version);
    for (const file of readmes) {
        const text = fs.readFileSync(path.join(ROOT, file), 'utf8');
        fs.writeFileSync(path.join(ROOT, file), text.replaceAll(pinned, `/hyperhyperspace/hhs3-ts/v${version}/`));
    }
    run('npm', ['install', '--package-lock-only', '--ignore-scripts', '--no-audit', '--no-fund']);
    console.log(`${changed.length} manifests: ${current[0]} -> ${version}, internal ranges ^${version}; package-lock.json regenerated.`);
    if (readmes.length) console.log(`${readmes.join(', ')}: links at tag v${current[0]} now at v${version}.`);
    console.log('Commit and push, move the dev workspace projects\' ranges by hand, then prerelease and release it.');
}

function parseArgs(argv) {
    const opts = { dryRun: false, registry: undefined, otp: undefined, args: [] };
    for (let i = 0; i < argv.length; i++) {
        const a = argv[i];
        const [flag, inline] = a.startsWith('--') ? a.split(/=(.*)/s) : [a];
        if (flag === '--dry-run' && inline === undefined) opts.dryRun = true;
        else if (flag === '--registry' || flag === '--otp') {
            const value = inline ?? argv[++i];
            if (value === undefined) fail(`${flag} needs a value`);
            opts[flag.slice(2)] = value;
        } else if (a.startsWith('-')) fail(`unknown option ${a}`);
        else opts.args.push(a);
    }
    return opts;
}

const USAGE = 'usage: npm run release -- <version> [--registry <url>] [--otp <code>] [--dry-run]\n       npm run release -- set-version <version>';

async function main() {
    const cleanup = [];
    // Ctrl-C reaches npm or git too, which exits, and the run stops; the cleanup below runs.
    process.on('SIGINT', () => { interrupted = true; });
    try {
        const opts = parseArgs(process.argv.slice(2));
        if (opts.args[0] === 'set-version' && opts.args.length === 2) setVersionCommand(opts.args[1]);
        else if (opts.args.length === 1 && opts.args[0] !== 'set-version') await release(opts.args[0], opts, cleanup);
        else fail(USAGE);
    } catch (e) {
        if (!(e instanceof Stop)) throw e;
        console.error(`\nrelease: ${e.message}`);
        process.exitCode = 1;
    } finally {
        interrupted = false;
        for (const undo of cleanup.reverse()) {
            try {
                undo();
            } catch (e) {
                console.error(`release: cleanup failed: ${e.message}`);
                process.exitCode = 1;
            }
        }
    }
}

await main();
