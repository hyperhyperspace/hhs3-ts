import { json } from "@hhs3/json";
import { B64Hash, sha256, stringToUint8Array } from "@hhs3/crypto";

export function hashElement<T extends json.Literal>(element: T): B64Hash {
    return sha256.hashToB64(stringToUint8Array(json.toStringNormalized(element)));
}
