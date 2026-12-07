import type {FileAttributes, FileMetadataRequest, NameSpaceRequest} from "../types/types.ts";
import { endpoint, buildHeaders } from "./util.ts";

export async function fileAttributes(r: NameSpaceRequest, headers: Headers): Promise<FileAttributes> {
    if (!r.metadataRequest) {
        throw new TypeError("no metadata request is configured");
    }
    const mr: FileMetadataRequest = r.metadataRequest;
    const limit = mr.limit === 'max' ? 2147483647 : (mr.limit ?? 100);
    if (r.pnfsId && mr.scope === 'full') {
        return fetchFileAttributes(
            new Request(`${endpoint}id/${r.pnfsId}`, {headers: headers, credentials: "include"}));
    } else if (!r.pnfsId && r.path) {
        if (mr.scope === "partial") {
            return fetchFileAttributes(new Request(
                `${endpoint}namespace${r.path}?children=true&offset=${mr.offset}&limit=${limit}`, {
                    headers: headers, credentials: "include"
                }));
        }
        const atts = await fetchFileAttributes(new Request(
            `${endpoint}namespace${r.path}?children=true&offset=${mr.offset}&limit=${limit}`, {
                headers: headers, credentials: "include"
            }));
        return await fileAttributes({...r, pnfsId: atts.pnfsId}, headers);
    }
    throw new TypeError("The file object parameter is not set. Provide either file.pnfsId or filePath.")
}

async function fetchFileAttributes(request: Request): Promise<FileAttributes> {
    const response = await fetch(request, {headers: request.headers, credentials: "include"});
    if (!response.ok) {
        throw new Error(`${response.status}: ${response.statusText}`);
    }
    return await response.json() as Promise<FileAttributes>;
}

export function ls(file: FileAttributes): FileAttributes[]{
    if (file.fileType !== 'DIR') {
        throw new TypeError(file.fileName + " is not a directory");
    } else if (!file.children || file.children.length === 0) {
        return [];
    }
    return file.children;
}

export async function lsPage(r: NameSpaceRequest): Promise<FileAttributes[]> {
    if (!r.path) {
        throw new TypeError("provided NameSpaceRequest has no path set")
    }
    if (!r.metadataRequest) {
        throw new TypeError("no metadata request is configured");
    }
    if (r.metadataRequest.limit === 'max') {
        throw new TypeError("a page needs a numeric limit, not 'max'");
    }
    const dir = await fileAttributes(
        {...r, metadataRequest: {...r.metadataRequest, scope: 'partial'}},
        buildHeaders(r.upauth));
    return ls(dir);
}

export async function mv(r: NameSpaceRequest, destination: string) {
    if (!r.path) {
        throw new TypeError("provided FileMetaDataRequest has no path set")
    }
    const body = JSON.stringify({action: "mv", destination: destination});
    await postNameSpaceRequest(body, r);
}

export async function mkdir(r: NameSpaceRequest, name: string) {
    if (!r.path){
        throw new TypeError("no parent path configured")
    }
    const body = JSON.stringify({action: "mkdir", name: name})
    await postNameSpaceRequest(body, r);
}

export async function rename(r: NameSpaceRequest, newName: string) {
    if (!r.path) {
        throw new TypeError("provided FileMetaDataRequest has no path set")
    }
    const destination = r.path.slice(0, r.path.lastIndexOf("/") + 1) + newName;
    await mv(r, destination);
}

/** Adds a label to a file. */
export async function setLabel(r: NameSpaceRequest, label: string) {
    if (!r.path) {
        throw new TypeError("provided NameSpaceRequest has no path set")
    }
    const body = JSON.stringify({action: "set-label", label: label});
    await postNameSpaceRequest(body, r);
}

/** Removes a label from a file. */
export async function removeLabel(r: NameSpaceRequest, label: string) {
    if (!r.path) {
        throw new TypeError("provided NameSpaceRequest has no path set")
    }
    const body = JSON.stringify({action: "rm-label", label: label});
    await postNameSpaceRequest(body, r);
}

/** Returns the labels of a file, or [] if it has none. */
export async function getFileLabels(r: NameSpaceRequest): Promise<string[]> {
    const response = await fetch(new Request(`${endpoint}namespace${r.path}?labels=true`, {
        headers: buildHeaders(r.upauth),
        credentials: "include"
    }));
    await throwOnError(response);
    const attributes = await response.json() as FileAttributes;
    return attributes.labels ?? [];
}

/** Deletes a file or an empty directory: DELETE /api/v1/namespace{path}. */
export async function rm(r: NameSpaceRequest) {
    if (!r.path) {
        throw new TypeError("provided NameSpaceRequest has no path set")
    }
    const response = await fetch(new Request(`${endpoint}namespace${r.path}`, {
        method: "DELETE",
        headers: buildHeaders(r.upauth),
        credentials: "include"
    }));
    if (!response.ok) {
        throw new Error(`${response.status}: ${response.statusText}`)
    }
}

/** POST /api/v1/namespace{path} with the given body. r.upauth is the full header value ("Basic ..."). */
export async function postNameSpaceRequest(body: BodyInit, r: NameSpaceRequest) {
    const response = await fetch(new Request(`${endpoint}namespace${r.path}`, {
        method: "POST",
        headers: buildHeaders(r.upauth),
        credentials: "include",
        body: body
    }));
    await throwOnError(response);
}

/**
 * Throws "status: statusText - detail" if the response is not ok.
 * detail comes from the dCache JSON error body, if present and different from statusText.
 */
async function throwOnError(response: Response): Promise<void> {
    if (!response.ok) {
        const body = await response.json().catch(() => null);
        const detail = body?.detail && body.detail !== response.statusText ? ` - ${body.detail}` : "";
        throw new Error(`${response.status}: ${response.statusText}${detail}`);
    }
}