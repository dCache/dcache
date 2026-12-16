import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { FileList } from '../FileList.tsx';
import { useAuthStore } from '../../store/authStore.ts';
import type { FileAttributes } from '../../types/types.ts';

function entry(fileName: string, fileType: FileAttributes['fileType']): FileAttributes {
    return { pnfsId: `id-${fileName}`, fileName: fileName, fileType: fileType } as FileAttributes;
}

// directory path -> entries returned by the backend
const tree: Record<string, FileAttributes[]> = {
    '/': [entry('a', 'DIR'), entry('readme.txt', 'REGULAR'), entry('big', 'DIR')],
    '/a': [entry('b', 'DIR')],
    '/a/b': [entry('deep.txt', 'REGULAR')],
    '/big': Array.from({ length: 250 }, (_, i) => entry(`file-${i}`, 'REGULAR')),
};

function response(status: number, body: unknown = {}): Response {
    return { ok: status < 300, status, statusText: String(status), json: () => Promise.resolve(body) } as unknown as Response;
}

const fetchMock = vi.fn((request: Request) => {
    const url = new URL(request.url);
    const path = decodeURIComponent(url.pathname.replace(/^.*\/api\/v1\/namespace/, ''));
    if (request.method !== 'GET') {
        return Promise.resolve(response(200));
    }
    const offset = Number(url.searchParams.get('offset'));
    const limit = Number(url.searchParams.get('limit'));
    const body = { fileType: 'DIR', pnfsId: `id-${path}`, children: tree[path].slice(offset, offset + limit) };
    return Promise.resolve(response(200, body));
});

/** The non-GET requests sent, as "METHOD path". */
function changes(): string[] {
    return fetchMock.mock.calls
        .filter(([request]) => request.method !== 'GET')
        .map(([request]) => {
            const path = new URL(request.url).pathname.replace(/^.*\/api\/v1\/namespace/, '');
            return `${request.method} ${path}`;
        });
}

function requestedPaths(): string[] {
    return fetchMock.mock.calls.map(([request]) =>
        new URL(request.url).pathname.replace(/^.*\/api\/v1\/namespace/, ''));
}

function requestedOffsets(): number[] {
    return fetchMock.mock.calls.map(([request]) => Number(new URL(request.url).searchParams.get('offset')));
}

function renderFileList() {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
        <QueryClientProvider client={queryClient}>
            <FileList />
        </QueryClientProvider>
    );
}

beforeEach(() => {
    fetchMock.mockClear();
    vi.stubGlobal('fetch', fetchMock);
    useAuthStore.setState({ upauth: 'dXNlcjpwYXNz' });
    // happy-dom has no layout: give the scroll container a 600px window and each row 36px,
    // otherwise the virtualiser sees an empty window and renders no rows
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(600);
    vi.spyOn(HTMLElement.prototype, 'clientWidth', 'get').mockReturnValue(400);
    vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(36);
});

afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
});

describe('FileList', () => {
    test('starts at root and opens a directory on click', async () => {
        renderFileList();

        fireEvent.click(await screen.findByRole('button', { name: 'a' }));

        expect(await screen.findByRole('button', { name: 'b' })).toBeTruthy();
        expect(requestedPaths()).toEqual(['/', '/a']);
    });

    test('files are not clickable', async () => {
        renderFileList();

        expect(await screen.findByText('readme.txt')).toBeTruthy();
        expect(screen.queryByRole('button', { name: 'readme.txt' })).toBeNull();
    });

    test('back goes to the parent directory and is hidden at root', async () => {
        renderFileList();
        expect(screen.queryByRole('button', { name: /Back/ })).toBeNull();

        fireEvent.click(await screen.findByRole('button', { name: 'a' }));
        fireEvent.click(await screen.findByRole('button', { name: 'b' }));
        expect(await screen.findByText('deep.txt')).toBeTruthy();

        fireEvent.click(screen.getByRole('button', { name: /Back/ }));
        expect(await screen.findByRole('button', { name: 'b' })).toBeTruthy();   // back in /a, not /

        fireEvent.click(screen.getByRole('button', { name: /Back/ }));
        expect(await screen.findByText('readme.txt')).toBeTruthy();
        expect(screen.queryByRole('button', { name: /Back/ })).toBeNull();
    });

    test('sends the stored credential as Basic auth', async () => {
        renderFileList();
        await screen.findByText('readme.txt');

        expect(fetchMock.mock.calls[0][0].headers.get('Authorization')).toBe('Basic dXNlcjpwYXNz');
    });

    test('loads the next page only when scrolling past the loaded entries', async () => {
        renderFileList();
        fireEvent.click(await screen.findByRole('button', { name: 'big' }));
        expect(await screen.findByText('file-0')).toBeTruthy();

        expect(requestedOffsets()).toEqual([0, 0]);   // '/' and the first page of '/big'
        expect(screen.queryByText('file-99')).toBeNull();   // loaded but outside the window

        const viewport = document.querySelector('.file-list__viewport') as HTMLElement;
        viewport.scrollTop = 100 * 36;
        fireEvent.scroll(viewport);

        expect(await screen.findByText('file-110')).toBeTruthy();
        expect(requestedOffsets()).toEqual([0, 0, 100]);
    });
});

describe('file actions menu', () => {
    async function openMenuFor(name: string) {
        fireEvent.contextMenu(await screen.findByText(name));
        return screen.findByRole('menu', { name: `Actions for ${name}` });
    }

    test('opens on right-click and on the actions button', async () => {
        renderFileList();

        await openMenuFor('readme.txt');
        expect(screen.getAllByRole('menuitem').map(item => item.textContent)).toEqual(['Delete']);

        fireEvent.keyDown(screen.getByRole('menu'), { key: 'Escape' });
        expect(screen.queryByRole('menu')).toBeNull();

        fireEvent.click(screen.getByRole('button', { name: 'Actions for a' }));
        expect(screen.getByRole('menu', { name: 'Actions for a' })).toBeTruthy();
    });

    test('Escape returns the focus to the actions button', async () => {
        renderFileList();
        fireEvent.click(await screen.findByRole('button', { name: 'Actions for readme.txt' }));
        expect(document.activeElement?.textContent).toBe('Delete');

        fireEvent.keyDown(document.activeElement!, { key: 'Escape' });
        expect(document.activeElement).toBe(screen.getByRole('button', { name: 'Actions for readme.txt' }));
    });

    test('delete asks for confirmation first', async () => {
        renderFileList();
        await openMenuFor('readme.txt');

        fireEvent.click(screen.getByRole('menuitem', { name: 'Delete' }));
        expect(screen.getByRole('dialog', { name: 'Delete readme.txt' })).toBeTruthy();
        expect(changes()).toEqual([]);

        fireEvent.click(screen.getByRole('button', { name: 'Delete' }));
        await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
        expect(changes()).toEqual(['DELETE /readme.txt']);
    });
});
