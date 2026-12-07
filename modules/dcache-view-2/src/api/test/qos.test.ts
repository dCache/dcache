import { describe, test, expect, vi, beforeEach } from 'vitest';
import { getFileQos } from '../qos.ts';

/** Builds a fake fetch Response with the given ok flag, JSON body, status and statusText. */
function makeResponse(ok: boolean, body: unknown, status = 200, statusText = 'OK'): Response {
    return {
        ok,
        status,
        statusText,
        json: () => Promise.resolve(body)
    } as unknown as Response;
}

/** getFileQos: GET with qos=true, returns currentQos and targetQos. */
describe('getFileQos', () => {
    beforeEach(() => {
        vi.restoreAllMocks();
    });

    test('sends GET with qos=true and returns current and target QoS', async () => {
        const fetchMock = vi.fn().mockResolvedValue(
            makeResponse(true, { fileType: 'REGULAR', currentQos: 'disk', targetQos: 'tape' }));
        vi.stubGlobal('fetch', fetchMock);

        await expect(getFileQos({ path: '/some/path/file' })).resolves.toEqual({ currentQos: 'disk', targetQos: 'tape' });

        const request: Request = fetchMock.mock.calls[0][0];
        expect(request.method).toBe('GET');
        expect(request.url).toContain('namespace/some/path/file?qos=true');
    });

    test('throws on non-ok response', async () => {
        vi.stubGlobal('fetch', vi.fn().mockResolvedValue(makeResponse(false, null, 401, 'Unauthorized')));

        await expect(getFileQos({ path: '/some/path/file' })).rejects.toThrow('401: Unauthorized');
    });
});
