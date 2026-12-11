

async function run(name:string, test: () => Promise<void>, options?: {silent?: boolean, timeoutMs?: number}) {
    console.log("\nRunning \"" + name + "\"");
    try {
        // A `timeoutMs` fails a hung test instead of blocking the whole run.
        // Note this only catches tests that eventually yield to the macrotask
        // queue; a pure-microtask spin (e.g. a lost recursion guard) never
        // reaches the timer and must be caught by an in-loop fail-safe instead.
        if (options?.timeoutMs !== undefined) {
            let timer: ReturnType<typeof setTimeout> | undefined;
            const timeout = new Promise<never>((_, reject) => {
                timer = setTimeout(
                    () => reject(new Error(`test "${name}" timed out after ${options.timeoutMs}ms`)),
                    options.timeoutMs);
            });
            try {
                await Promise.race([test(), timeout]);
            } finally {
                if (timer !== undefined) clearTimeout(timer);
            }
        } else {
            await test();
        }
        if (!options?.silent) {
            console.log("Success");
        }
        return true;
    } catch (e: any) {
        console.log("Failure");
        if (e.msg !== undefined) {
            console.log(e.msg)
        } else {
            console.log(e);
        }
        return false;
    }
}

async function skip(name: string) {
    console.log("\nSkipping \"" + name + "\"");
}

function assertTrue(exp: boolean, msg?: string) {

    const err = new Error();

    if (!exp) throw new Error(msg || 'Failed assertion at\n' + err.stack)
}

function assertFalse(exp: boolean, msg?: string) {
    const err = new Error();

    if (exp) throw new Error(msg || 'Failed assertion at\n' + err.stack)
}

function assertEquals(received: any, expected: any, msg?: string) {
    const err = new Error();

    if (received !== expected) throw new Error((msg? msg + ' ': '') + 'Received ' + received + ' (expected ' + expected + ')\nFailed assertion at\n' + err.stack)
}

// A run stops at its first failure. With HHS_TEST_KEEP_GOING set it runs every
// test and still ends in an error, so that one run shows every failure.
function exitIfFailed(success: boolean): void {
    if (success) return;
    if (process.env['HHS_TEST_KEEP_GOING'] !== undefined) {
        process.exitCode = 1;
        return;
    }
    process.exit(1);
}

export { run, skip, assertTrue, assertFalse, assertEquals, exitIfFailed };