import { type SubmitEvent, useState } from 'react';
import type { FileAttributes } from '../types/types.ts';
import { useDelete } from '../hooks/useNamespace.ts';
import { type Anchor, Popover } from './Popover.tsx';
import { Button } from './Button.tsx';
import { Icon } from './Icon.tsx';
import { fileActionError } from './fileActionError.ts';

interface FileActionsMenuProps {
    entry: FileAttributes;
    // full path of the entry
    path: string;
    anchor: Anchor;
    trigger: HTMLElement | null;
    onClose: () => void;
}

/**
 * Menu with the actions on one file or folder. The delete confirmation continues in the same panel,
 * so the user never loses sight of which entry they act on.
 */
export function FileActionsMenu({ entry, path, anchor, trigger, onClose }: FileActionsMenuProps) {
    const [view, setView] = useState<'menu' | 'delete'>('menu');
    const name = entry.fileName!;

    function dismiss(returnFocus: boolean) {
        // after a delete the trigger's row is gone
        if (returnFocus && trigger?.isConnected) trigger.focus();
        onClose();
    }

    // each view is its own Popover (key), so it is measured and focused anew
    if (view === 'delete') {
        return (
            <Popover key="delete" anchor={anchor} trigger={trigger} onDismiss={dismiss} role="dialog"
                     label={`Delete ${name}`}>
                <DeleteForm entry={entry} path={path} onDone={() => dismiss(true)}
                            onCancel={() => dismiss(true)} />
            </Popover>
        );
    }
    return (
        <Popover key="menu" anchor={anchor} trigger={trigger} onDismiss={dismiss} role="menu"
                 label={`Actions for ${name}`}>
            <div className="popover__header" aria-hidden="true" title={name}>{name}</div>
            <MenuItem icon="trash" label="Delete" danger onSelect={() => setView('delete')} />
        </Popover>
    );
}

interface MenuItemProps {
    icon: 'trash';
    label: string;
    danger?: boolean;
    onSelect: () => void;
}

function MenuItem({ icon, label, danger = false, onSelect }: MenuItemProps) {
    return (
        <button
            type="button"
            role="menuitem"
            className={danger ? 'popover__item popover__item--danger' : 'popover__item'}
            // the pointer moves the focus, so hover and keyboard never highlight two items
            onPointerMove={(e) => e.currentTarget.focus()}
            onClick={onSelect}
        >
            <Icon name={icon} size={16} />
            {label}
        </button>
    );
}

interface DeleteFormProps {
    entry: FileAttributes;
    path: string;
    onDone: () => void;
    onCancel: () => void;
}

function DeleteForm({ entry, path, onDone, onCancel }: DeleteFormProps) {
    const remove = useDelete();
    const [error, setError] = useState<string | null>(null);
    const name = entry.fileName!;

    async function submit(e: SubmitEvent<HTMLFormElement>) {
        e.preventDefault();
        setError(null);
        try {
            await remove.mutateAsync(path);
            onDone();
        } catch (err) {
            setError(fileActionError('delete', name, err));
        }
    }

    return (
        <form className="popover__form" onSubmit={submit}>
            <p className="popover__title">Delete <span className="popover__name">{name}</span>?</p>
            <p className="popover__text">
                {entry.fileType === 'DIR' && 'Only empty folders can be deleted. '}
                This can't be undone.
            </p>
            {error && <p className="form-error" role="alert">{error}</p>}
            <div className="popover__actions">
                {/* Cancel comes first, so it has the focus when the form opens */}
                <Button label="Cancel" size="sm" onClick={onCancel} />
                <Button label={remove.isPending ? 'Deleting…' : 'Delete'} type="submit" variant="danger" size="sm"
                        disabled={remove.isPending} />
            </div>
        </form>
    );
}
