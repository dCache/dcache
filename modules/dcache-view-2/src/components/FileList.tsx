import {useEffect, useRef, useState} from 'react';
import {useVirtualizer} from '@tanstack/react-virtual';
import {useDirectoryListing} from "../hooks/useNamespace.ts";
import {useAuthStore} from "../store/authStore.ts";
import {FileListItem} from "./FileListItem.tsx";
import {FileActionsMenu} from "./FileActionsMenu.tsx";
import {Breadcrumbs} from "./Breadcrumbs.tsx";
import {Button} from "./Button.tsx";
import type {Anchor} from "./Popover.tsx";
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

// the open actions menu; it lives here, not in the row, because the virtualiser unmounts rows while scrolling
interface MenuState {
    entry: FileAttributes;
    anchor: Anchor;
    trigger: HTMLElement;
}

export function FileList() {
    const [dir, setDir] = useState<string>("/");
    const [menu, setMenu] = useState<MenuState | null>(null);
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

    function openDir(path: string) {
        setDir(path);
        setMenu(null);
    }

    if (isPending) return <p>Loading {dir} …</p>;
    if (error) return <p className="form-error">Could not list {dir}: {error.message}</p>;

    return (
        <div className="file-list__container">
            <div className="file-list__toolbar">
                {dir !== "/" && (
                    <Button label="Back" icon="arrowLeft" iconOnly title="Back to parent folder"
                            onClick={() => openDir(parentPath(dir))} />
                )}
                <Breadcrumbs path={dir} onNavigate={openDir} />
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
                                        menuOpen={menu?.entry.pnfsId === entry.pnfsId}
                                        onOpenDir={(name: string) => openDir(childPath(dir, name))}
                                        onOpenMenu={(anchor, trigger) => setMenu({entry, anchor, trigger})}
                                        onCloseMenu={() => setMenu(null)}
                                    />
                                </li>
                            );
                        })}
                    </ul>
                </div>
            )}
            {menu && (
                <FileActionsMenu
                    key={menu.entry.pnfsId}
                    entry={menu.entry}
                    path={childPath(dir, menu.entry.fileName!)}
                    anchor={menu.anchor}
                    trigger={menu.trigger}
                    onClose={() => setMenu(null)}
                />
            )}
        </div>
    );
}
