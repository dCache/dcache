import { beforeEach, describe, expect, test, vi } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { useDelete, useMkdir, useMove, useRename } from '../useNamespace.ts';
import { useAuthStore } from '../../store/authStore.ts';

const fetchMock = vi.fn<(request: Request) => Promise<Response>>(() => Promise.resolve({ ok: true } as Response));

let queryClient: QueryClient;

function wrapper({ children }: { children: ReactNode }) {
    return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>;
}

function sentRequest(): Request {
    return fetchMock.mock.calls[0][0];
}

function isInvalidated(path: string): boolean | undefined {
    return queryClient.getQueryState(['directory-listing', path])?.isInvalidated;
}

beforeEach(() => {
    fetchMock.mockClear();
    vi.stubGlobal('fetch', fetchMock);
    useAuthStore.setState({ upauth: 'dXNlcjpwYXNz' });

    queryClient = new QueryClient();
    // cached data without observers: invalidation only marks it stale, nothing is refetched
    for (const dir of ['/', '/a', '/b']) {
        queryClient.setQueryData(['directory-listing', dir], []);
    }
    queryClient.setQueryData(['metadata', '/a/file'], {});
});

describe('useDelete', () => {
    test('deletes the path with the stored credential', async () => {
        const { result } = renderHook(() => useDelete(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync('/a/file'));

        expect(sentRequest().url).toContain('api/v1/namespace/a/file');
        expect(sentRequest().headers.get('Authorization')).toBe('Basic dXNlcjpwYXNz');
    });

    test('reloads only the parent listing and drops the metadata of the deleted entry', async () => {
        const { result } = renderHook(() => useDelete(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync('/a/file'));

        expect(isInvalidated('/a')).toBe(true);
        expect(isInvalidated('/')).toBe(false);
        expect(queryClient.getQueryState(['metadata', '/a/file'])).toBeUndefined();
    });
});

describe('useMkdir', () => {
    test('creates the directory in the parent with the stored credential', async () => {
        const { result } = renderHook(() => useMkdir(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync({ parent: '/a', name: 'newdir' }));

        expect(sentRequest().url).toContain('api/v1/namespace/a');
        expect(sentRequest().headers.get('Authorization')).toBe('Basic dXNlcjpwYXNz');
        expect((await sentRequest().json()).name).toBe('newdir');
    });

    test('reloads only the parent listing', async () => {
        const { result } = renderHook(() => useMkdir(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync({ parent: '/a', name: 'newdir' }));

        expect(isInvalidated('/a')).toBe(true);
        expect(isInvalidated('/')).toBe(false);
    });
});

describe('useMove', () => {
    test('moves the path to the destination with the stored credential', async () => {
        const { result } = renderHook(() => useMove(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync({ path: '/a/file', destination: '/b/file' }));

        expect(sentRequest().url).toContain('api/v1/namespace/a/file');
        expect(sentRequest().headers.get('Authorization')).toBe('Basic dXNlcjpwYXNz');
        expect((await sentRequest().json()).destination).toBe('/b/file');
    });

    test('reloads the source and destination listings and drops the metadata of the old path', async () => {
        const { result } = renderHook(() => useMove(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync({ path: '/a/file', destination: '/file' }));

        expect(isInvalidated('/a')).toBe(true);
        expect(isInvalidated('/')).toBe(true);
        expect(isInvalidated('/b')).toBe(false);
        expect(queryClient.getQueryState(['metadata', '/a/file'])).toBeUndefined();
    });
});

describe('useRename', () => {
    test('renames the path with the stored credential', async () => {
        const { result } = renderHook(() => useRename(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync({ path: '/a/file', newName: 'other' }));

        expect(sentRequest().url).toContain('api/v1/namespace/a/file');
        expect(sentRequest().headers.get('Authorization')).toBe('Basic dXNlcjpwYXNz');
        expect((await sentRequest().json()).destination).toBe('/a/other');
    });

    test('reloads only the parent listing and drops the metadata of the old path', async () => {
        const { result } = renderHook(() => useRename(), { wrapper: wrapper });

        await act(() => result.current.mutateAsync({ path: '/a/file', newName: 'other' }));

        expect(isInvalidated('/a')).toBe(true);
        expect(isInvalidated('/')).toBe(false);
        expect(queryClient.getQueryState(['metadata', '/a/file'])).toBeUndefined();
    });
});
