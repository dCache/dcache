import {useEffect, useRef, useState} from 'react';
import {useVirtualizer} from '@tanstack/react-virtual';
import {useDirectoryListing} from "../hooks/useNamespace.ts";
import {useAuthStore} from "../store/authStore.ts";
import {FileListItem} from "./FileListItem.tsx";
import {Breadcrumbs} from "./Breadcrumbs.tsx";
import type {FileAttributes} from "../types/types.ts";

const ROW_HEIGHT = 36;
// load the next page once the visible window is this many rows away from the end of the loaded entries
// these values are for development state and will be reviewed / changed for final UI design
const PREFETCH_ROWS = 20;

function childPath(dir: string, name: string): string {
    return dir === "/" ? `/${name}` : `${dir}/${name}`;
}

function parentPath(dir: string): string {
    const parent = dir.substring(0, dir.lastIndexOf("/"));
    return parent === "" ? "/" : parent;
}

export function FileList() {
    const [dir, setDir] = useState<string>("/");
    const upauth = useAuthStore(state => state.upauth);

    const {data: entries, isPending, error, fetchNextPage, hasNextPage, isFetchingNextPage} = useDirectoryListing({
        path: dir,
        upauth: upauth ? `Basic ${upauth}` : undefined
    });
    const loadedCount = entries?.length ?? 0;

    const scrollRef = useRef<HTMLDivElement>(null);
    const virtualizer = useVirtualizer({
        count: loadedCount,
        getScrollElement: () => scrollRef.current,
        estimateSize: () => ROW_HEIGHT
    });
    const visibleRows = virtualizer.getVirtualItems();
    const lastVisibleIndex = visibleRows.length > 0 ? visibleRows[visibleRows.length - 1].index : -1;

    useEffect(() => {
        if (lastVisibleIndex >= 0 && lastVisibleIndex >= loadedCount - PREFETCH_ROWS
                && hasNextPage && !isFetchingNextPage) {
            void fetchNextPage();
        }
    }, [lastVisibleIndex, loadedCount, hasNextPage, isFetchingNextPage, fetchNextPage]);

    if (isPending) return <p>Loading {dir} …</p>;
    if (error) return <p className="form-error">Could not list {dir}: {error.message}</p>;

    return (
        <div className="file-list__container">
            <div className="file-list__toolbar">
                {dir !== "/" && (
                    <button
                        type="button"
                        className="btn btn-ghost btn-icon"
                        aria-label="Back"
                        title="Back to parent folder"
                        onClick={() => setDir(parentPath(dir))}
                    >
                        <svg viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor"
                             strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
                            <path d="M13 8H3M7.5 3.5 3 8l4.5 4.5" />
                        </svg>
                    </button>
                )}
                <Breadcrumbs path={dir} onNavigate={setDir} />
            </div>
            {entries.length === 0 ? (
                <p>This directory is empty.</p>
            ) : (
                // key: a new directory gets a fresh scroll container, so it starts at the top
                <div key={dir} ref={scrollRef} className="file-list__viewport">
                    <ul className="file-list" style={{height: virtualizer.getTotalSize()}}>
                        {visibleRows.map((row) => {
                            const entry: FileAttributes = entries[row.index];
                            return (
                                <li
                                    key={entry.pnfsId}
                                    data-index={row.index}
                                    ref={virtualizer.measureElement}
                                    className="file-list__row"
                                    style={{transform: `translateY(${row.start}px)`}}
                                >
                                    <FileListItem
                                        entry={entry}
                                        onOpenDir={(name: string) => setDir(childPath(dir, name))}
                                    />
                                </li>
                            );
                        })}
                    </ul>
                </div>
            )}
        </div>
    );
}
