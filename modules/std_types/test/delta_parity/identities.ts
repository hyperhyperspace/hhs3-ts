import { HASH_SHA256, createBasicCrypto, createIdentity, SIGNING_ED25519 } from "@hhs3/crypto";
import type { OwnIdentity } from "@hhs3/crypto";

const crypto = createBasicCrypto();
const hashSuite = crypto.hash(HASH_SHA256);

export async function makeIdentity(): Promise<OwnIdentity> {
    return createIdentity(SIGNING_ED25519, hashSuite);
}
