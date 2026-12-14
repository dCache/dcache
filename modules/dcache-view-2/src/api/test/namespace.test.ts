import { describe, test, expect, vi, beforeEach } from 'vitest';
import { fileAttributes, getFileLabels, ls, mkdir, mv, postNameSpaceAction, removeLabel, rename, rm, setLabel } from '../namespace.ts';
import { buildHeaders } from '../util.ts';
import type {FileAttributes, NameSpaceRequest} from '../../types/types.ts';

const mockAttributes: FileAttributes = {
    pnfsId: 'abc123',
    fileType: 'REGULAR',
    size: 1024,
    creationTime: 1000000,
    modificationTime: 2000000,
    accessTime: 3000000,
    changeTime: 4000000,
    owner: 1000,
    group: 1000,
    mode: 644,
    accessLatency: 'ONLINE',
    retentionPolicy: 'REPLICA',
    checksums: null,
    nlink: 1,
    storageClass: null,
    cacheClass: null,
    hsm: null,
    xattrs: null,
    labels: null,
    qosPolicy: null,
    qosState: null,
    locations: null,
};

const mockRequest: NameSpaceRequest = {
    pnfsId: '161',
    upauth: 'admin:admin',
}

function makeResponse(ok: boolean, body: unknown, status = 200, statusText = 'OK'): Response {
    return {
        ok,
        status,
        statusText,
        json: () => Promise.resolve(body)
    } as unknown as Response;
}

describe('fileAttributes', () => {
    const headers = buildHeaders();

    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('fetches by pnfsId when scope is full', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, mockAttributes));
        vi.stubGlobal('fetch', fetchMock);

        const r: NameSpaceRequest = { pnfsId: 'abc123', metadataRequest: {scope: 'full', limit: 100, offset: 0 }};
        await fileAttributes(r, headers);

        expect(fetchMock).toHaveBeenCalledTimes(1);
        expect(fetchMock.mock.calls[0][0].url).toContain('id/abc123');
    });

    test('fetches by path when scope is partial with correct query parameters', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, mockAttributes));
        vi.stubGlobal('fetch', fetchMock);

        const r: NameSpaceRequest = { path: '/some/path', metadataRequest: {scope: 'partial', limit: 100, offset: 5 }};
        await fileAttributes(r, headers);

        expect(fetchMock).toHaveBeenCalledTimes(1);
        const url = fetchMock.mock.calls[0][0].url;
        expect(url).toContain('namespace/some/path');
        expect(url).toContain('children=true');
        expect(url).toContain('limit=100');
        expect(url).toContain('offset=5');
        // qos=true makes the backend ask the PinManager for every entry and fails with 500 without one
        expect(url).not.toContain('qos');
    });

    test('fetches partial first then full when scope is full but no pnfsId', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, mockAttributes));
        vi.stubGlobal('fetch', fetchMock);

        const r: NameSpaceRequest = { path: '/some/path', metadataRequest: {scope: 'full', limit: 100, offset: 0 }};
        await fileAttributes(r, headers);

        expect(fetchMock).toHaveBeenCalledTimes(2);
        expect(fetchMock.mock.calls[0][0].url).toContain('namespace/some/path');
        expect(fetchMock.mock.calls[1][0].url).toContain('id/abc123');
    });

    test('uses max integer for limit max', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, mockAttributes));
        vi.stubGlobal('fetch', fetchMock);

        const r: NameSpaceRequest = { path: '/some/path', metadataRequest: {scope: 'partial', limit: 'max', offset: 0 }};
        await fileAttributes(r, headers);

        expect(fetchMock.mock.calls[0][0].url).toContain('limit=2147483647');
    });

    test('throws on non-ok response', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue(makeResponse(false, null, 404, 'Not Found')));

        const r: NameSpaceRequest = { pnfsId: 'abc123', metadataRequest: {scope: 'full', limit: 100, offset: 0 }};
        await expect(fileAttributes(r, headers)).rejects.toThrow('404: Not Found');
    });

    test('throws TypeError when neither path nor pnfsId provided', async () => {
        const r: NameSpaceRequest = { metadataRequest: {scope: 'partial', limit: 100, offset: 0 }};
        await expect(fileAttributes(r, headers)).rejects.toThrow(TypeError);
    });
});

describe('ls', () => {
    const dir: FileAttributes = { ...mockAttributes, fileType: 'DIR' };

    test('returns the children of a directory', () => {
        const child: FileAttributes = { ...mockAttributes, fileName: 'a.txt' };
        expect(ls({ ...dir, children: [child] })).toEqual([child]);
    });

    test('returns an empty list when the response has no children', () => {
        expect(ls(dir)).toEqual([]);
    });

    test('throws TypeError for a file', () => {
        expect(() => ls(mockAttributes)).toThrow(TypeError);
    });
});

describe('mv', () => {
    const r: NameSpaceRequest = { ...mockRequest, path: '/some/path/file' };

    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('sends POST to namespace path with mv body', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }, 201, 'Created'));
        vi.stubGlobal('fetch', fetchMock);

        await mv(r, '/some/other/file');

        expect(fetchMock).toHaveBeenCalledTimes(1);
        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.method).toBe('POST');
        expect(request.url).toContain('api/v1/namespace/some/path/file');
        expect(await request.json()).toEqual({ action: 'mv', destination: '/some/other/file' });
    });

    test('rejects when path is missing, without sending a request', async () => {
        const fetchMock = vi.fn();
        vi.stubGlobal('fetch', fetchMock);

        await expect(mv(mockRequest, 'file2')).rejects.toThrow(TypeError);
        expect(fetchMock).not.toHaveBeenCalled();
    });
});

describe('postNameSpaceAction', () => {
    test('throws on non-ok response', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue(makeResponse(false, null, 403, 'Forbidden')));

        await expect(postNameSpaceAction('{}', { ...mockRequest, path: '/some/path' }))
            .rejects.toThrow('403: Forbidden');
    });
});

describe('setLabel', () => {
    const r: NameSpaceRequest = { path: '/some/path/file', upauth: 'Basic dXNlcjpwYXNz' };

    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('sends POST to namespace path with set-label body', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }, 201, 'Created'));
        vi.stubGlobal('fetch', fetchMock);

        await setLabel(r, 'run2026');

        expect(fetchMock).toHaveBeenCalledTimes(1);
        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.method).toBe('POST');
        expect(request.url).toContain('namespace/some/path/file');
        expect(await request.json()).toEqual({ action: 'set-label', label: 'run2026' });
    });

    test('sends Authorization header when upauth is set', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }, 201, 'Created'));
        vi.stubGlobal('fetch', fetchMock);

        await setLabel(r, 'run2026');

        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.headers.get('Authorization')).toBe('Basic dXNlcjpwYXNz');
    });

    test('throws on non-ok response', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue(makeResponse(false, null, 404, 'Not Found')));

        await expect(setLabel(r, 'run2026')).rejects.toThrow('404: Not Found');
    });
});

describe('removeLabel', () => {
    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('sends POST to namespace path with rm-label body', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }, 201, 'Created'));
        vi.stubGlobal('fetch', fetchMock);

        await removeLabel({ path: '/some/path/file', upauth: 'Basic dXNlcjpwYXNz' }, 'run2026');

        expect(fetchMock).toHaveBeenCalledTimes(1);
        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.method).toBe('POST');
        expect(request.url).toContain('namespace/some/path/file');
        expect(await request.json()).toEqual({ action: 'rm-label', label: 'run2026' });
    });
});

describe('getFileLabels', () => {
    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('sends GET with labels=true and returns labels', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { fileType: 'REGULAR', labels: ['a', 'b'] }));
        vi.stubGlobal('fetch', fetchMock);

        await expect(getFileLabels({ path: '/some/path/file' })).resolves.toEqual(['a', 'b']);

        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.method).toBe('GET');
        expect(request.url).toContain('namespace/some/path/file?labels=true');
    });

    test('returns empty array when labels are missing', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue(makeResponse(true, { fileType: 'REGULAR', labels: null })));

        await expect(getFileLabels({ path: '/some/path/file' })).resolves.toEqual([]);
    });
});

describe('mkdir', () => {
    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('sends POST to parent path with mkdir body', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }, 201, 'Created'));
        vi.stubGlobal('fetch', fetchMock);

        await mkdir({ ...mockRequest, path: '/some/path' }, 'newdir');

        expect(fetchMock).toHaveBeenCalledTimes(1);
        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.method).toBe('POST');
        expect(request.url).toContain('api/v1/namespace/some/path');
        expect(await request.json()).toEqual({ action: 'mkdir', name: 'newdir' });
    });

    test('rejects when path is missing, without sending a request', async () => {
        const fetchMock = vi.fn();
        vi.stubGlobal('fetch', fetchMock);

        await expect(mkdir(mockRequest, 'newdir')).rejects.toThrow(TypeError);
        expect(fetchMock).not.toHaveBeenCalled();
    });
});

describe('rm', () => {
    const r: NameSpaceRequest = { ...mockRequest, path: '/some/path/file' };

    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('sends DELETE to the namespace path of the entry', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }));
        vi.stubGlobal('fetch', fetchMock);

        await rm(r);

        expect(fetchMock).toHaveBeenCalledTimes(1);
        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.method).toBe('DELETE');
        expect(request.url).toContain('api/v1/namespace/some/path/file');
    });

    test('sends the authorisation header', async () => {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }));
        vi.stubGlobal('fetch', fetchMock);

        await rm(r);

        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.headers.get('Authorization')).toBe(buildHeaders(r.upauth).get('Authorization'));
    });

    test('throws on non-ok response', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue(makeResponse(false, null, 404, 'Not Found')));

        await expect(rm(r)).rejects.toThrow('404: Not Found');
    });

    test('rejects when path is missing, without sending a request', async () => {
        const fetchMock = vi.fn();
        vi.stubGlobal('fetch', fetchMock);

        await expect(rm(mockRequest)).rejects.toThrow(TypeError);
        expect(fetchMock).not.toHaveBeenCalled();
    });
});

describe('rename', () => {
    beforeEach(() => {
        vi.restoreAllMocks();
    });

    async function destinationOf(path: string, newName: string): Promise<string> {
        const fetchMock = vi.fn().mockResolvedValue(makeResponse(true, { status: 'success' }, 201, 'Created'));
        vi.stubGlobal('fetch', fetchMock);

        await rename({ ...mockRequest, path: path }, newName);

        const request: Request = fetchMock.mock.calls[0][0];
        return (await request.json()).destination;
    }

    test('keeps the file in its directory', async () => {
        expect(await destinationOf('/data/exp/old.dat', 'new.dat')).toBe('/data/exp/new.dat');
    });

    test('renames a file in the root directory', async () => {
        expect(await destinationOf('/old.dat', 'new.dat')).toBe('/new.dat');
    });

    test('throws on missing path', async () => {
        await expect(rename(mockRequest, 'new.dat')).rejects.toThrow(TypeError);
    });
});