import type { FileAttributes, QosRequest } from "../types/types.ts";
import { endpoint, buildHeaders } from "./util.ts";

/**
 * Returns the QoS of a file: currentQos, and targetQos while the file is in transition.
 * GET /api/v1/namespace{path}?qos=true. Requires an authenticated user.
 */
export async function getFileQos(r: QosRequest): Promise<Pick<FileAttributes, 'currentQos' | 'targetQos'>> {
    const response = await fetch(new Request(`${endpoint}namespace${r.path}?qos=true`, {
        headers: buildHeaders(r.upauth),
        credentials: "include"
    }));
    if (!response.ok) {
        throw new Error(`${response.status}: ${response.statusText}`);
    }
    const attributes = await response.json() as FileAttributes;
    return { currentQos: attributes.currentQos, targetQos: attributes.targetQos };
}
