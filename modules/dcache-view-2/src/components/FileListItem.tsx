import type {FileAttributes} from "../types/types.ts";
import {Icon} from "./Icon.tsx";

interface FileListItemProps {
    entry: FileAttributes;
    onOpenDir: (name: string) => void;
}

export function FileListItem({ entry, onOpenDir }: FileListItemProps) {
    const name = entry.fileName!;

    if (entry.fileType === 'DIR') {
        return (
            <button
                type="button"
                className="file-list__item file-list__item--dir"
                onClick={() => onOpenDir(name)}
            >
                <Icon name="folder" size={16} className="file-list__icon" />
                <span className="file-list__name">{name}</span>
            </button>
        );
    }

    return (
        <div className="file-list__item">
            <Icon name="file" size={16} className="file-list__icon" />
            <span className="file-list__name">{name}</span>
        </div>
    );
}
