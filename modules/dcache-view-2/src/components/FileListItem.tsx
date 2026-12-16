import {type MouseEvent, useRef} from "react";
import type {FileAttributes} from "../types/types.ts";
import {Icon} from "./Icon.tsx";
import type {Anchor} from "./Popover.tsx";

interface FileListItemProps {
    entry: FileAttributes;
    menuOpen: boolean;
    onOpenDir: (name: string) => void;
    onOpenMenu: (anchor: Anchor, trigger: HTMLElement) => void;
    onCloseMenu: () => void;
}

export function FileListItem({ entry, menuOpen, onOpenDir, onOpenMenu, onCloseMenu }: FileListItemProps) {
    const name = entry.fileName!;
    const isDir = entry.fileType === 'DIR';
    const actionsRef = useRef<HTMLButtonElement>(null);

    function openAtButton() {
        const button = actionsRef.current!;
        const rect = button.getBoundingClientRect();
        onOpenMenu({x: rect.right, top: rect.top - 4, bottom: rect.bottom + 4, alignEnd: true}, button);
    }

    function openAtPointer(e: MouseEvent) {
        e.preventDefault();
        // a context menu opened from the keyboard (menu key, Shift+F10) has no pointer position
        if (e.clientX === 0 && e.clientY === 0) {
            openAtButton();
        } else {
            onOpenMenu({x: e.clientX, top: e.clientY, bottom: e.clientY, alignEnd: false}, actionsRef.current!);
        }
    }

    const classes = ['file-list__item'];
    if (isDir) classes.push('file-list__item--dir');
    if (menuOpen) classes.push('file-list__item--active');

    const label = (
        <>
            <Icon name={isDir ? "folder" : "file"} size={16} className="file-list__icon" />
            <span className="file-list__name">{name}</span>
        </>
    );

    return (
        <div className={classes.join(' ')} onContextMenu={openAtPointer}>
            {isDir ? (
                <button type="button" className="file-list__main" onClick={() => onOpenDir(name)}>{label}</button>
            ) : (
                <div className="file-list__main">{label}</div>
            )}
            <button
                ref={actionsRef}
                type="button"
                className="file-list__actions"
                aria-label={`Actions for ${name}`}
                title="Actions"
                aria-haspopup="menu"
                aria-expanded={menuOpen}
                onClick={menuOpen ? onCloseMenu : openAtButton}
            >
                <Icon name="more" size={16} />
            </button>
        </div>
    );
}
