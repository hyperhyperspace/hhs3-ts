// The rule for a projection target made by other code (projectionFormatCheck):
// open it, rebuild it when nothing is lost, or refuse unless forced.

import { assertEquals, assertTrue } from "@hyper-hyper-space/hhs3_util/dist/test.js";

import { OutdatedProjectionError, projectionFormatCheck, TARGET_FORMAT } from "../src/target_format.js";

function refusal(run: () => unknown): OutdatedProjectionError {
    try {
        run();
    } catch (err) {
        assertTrue(err instanceof OutdatedProjectionError, `refused with OutdatedProjectionError, not ${String(err)}`);
        return err as OutdatedProjectionError;
    }
    throw new Error('expected a refusal');
}

export const targetFormatTests = {
    title: 'Projection target format (projectionFormatCheck)',
    tests: [
        {
            name: '[ADPTF01] no target yet, or one in this format, opens',
            invoke: async () => {
                assertEquals(projectionFormatCheck(undefined), 'open', 'no target');
                assertEquals(projectionFormatCheck({ format: TARGET_FORMAT, pending: 3 }), 'open', 'same format, pending changes and all');
            },
        },
        {
            name: '[ADPTF02] an older target with an empty outbox is rebuilt',
            invoke: async () => {
                assertEquals(projectionFormatCheck({ format: 0, pending: 0 }), 'rebuild');
            },
        },
        {
            name: '[ADPTF03] an older target with pending changes is refused, unless forced',
            invoke: async () => {
                const err = refusal(() => projectionFormatCheck({ format: 0, pending: 2 }));
                assertEquals(err.format, 0, 'the error carries the target\'s format');
                assertEquals(err.current, TARGET_FORMAT, 'and this code\'s');
                assertEquals(err.pending, 2, 'and the count');
                assertTrue(err.message.includes('2 local changes'), `the message says how many: ${err.message}`);
                assertEquals(projectionFormatCheck({ format: 0, pending: 2 }, true), 'rebuild', 'forced');
            },
        },
        {
            name: '[ADPTF04] a newer target is refused even when empty, unless forced',
            invoke: async () => {
                const err = refusal(() => projectionFormatCheck({ format: TARGET_FORMAT + 1, pending: 0 }));
                assertTrue(err.message.includes('newer'), `the message says it's newer: ${err.message}`);
                assertEquals(projectionFormatCheck({ format: TARGET_FORMAT + 1, pending: 0 }, true), 'rebuild', 'forced');
            },
        },
    ],
};
