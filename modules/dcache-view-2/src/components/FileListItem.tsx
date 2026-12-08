import type {FileAttributes} from "../types/types.ts";

interface FileListItemProps {
    entry: FileAttributes;
    onOpenDir: (name: string) => void;
}

function FolderIcon() {
    return (
        <svg className="file-list__icon" viewBox="0 0 16 16" fill="none" stroke="currentColor"
             strokeWidth="1.5" strokeLinejoin="round" aria-hidden="true">
            <path d="M1.75 3.75h4.5l1.5 1.5h6.5v7H1.75z" />
        </svg>
    );
}

function FileIcon() {
    return (
        <svg className="file-list__icon" viewBox="0 0 16 16" fill="none" stroke="currentColor"
             strokeWidth="1.5" strokeLinejoin="round" aria-hidden="true">
            <path d="M3.75 1.75h5.5l3 3v9.5h-8.5z" />
            <path d="M9.25 1.75v3h3" />
        </svg>
    );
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
                <FolderIcon />
                <span className="file-list__name">{name}</span>
            </button>
        );
    }

    return (
        <div className="file-list__item">
            <FileIcon />
            <span className="file-list__name">{name}</span>
        </div>
    );
}
