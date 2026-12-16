import { type KeyboardEvent, type ReactNode, useEffect, useLayoutEffect, useRef } from 'react';
import { createPortal } from 'react-dom';

/**
 * Where a popover opens. It goes below `bottom`, or above `top` if there is no room below.
 * Horizontally it starts at `x`, or ends at `x` with alignEnd (to line up with a button's right edge).
 */
export interface Anchor {
    x: number;
    top: number;
    bottom: number;
    alignEnd: boolean;
}

// distance kept from the window edges
const MARGIN = 8;

interface PopoverProps {
    anchor: Anchor;
    // the control that opened the popover; clicks on it are left to it, so it can toggle
    trigger: HTMLElement | null;
    // closes the popover; returnFocus is true when the user dismissed it from the keyboard
    onDismiss: (returnFocus: boolean) => void;
    // a menu gets arrow-key navigation over its role="menuitem" children
    role: 'menu' | 'dialog';
    label: string;
    children: ReactNode;
}

/**
 * Floating panel at a fixed position on top of the page. Focuses its first control when it opens,
 * and closes on Escape, a click outside, scrolling, resizing, or focus leaving it.
 */
export function Popover({ anchor, trigger, onDismiss, role, label, children }: PopoverProps) {
    const ref = useRef<HTMLDivElement>(null);

    // place it before the first paint, so it never shows at the wrong spot
    useLayoutEffect(() => {
        const panel = ref.current!;
        const { width, height } = panel.getBoundingClientRect();
        const left = anchor.alignEnd ? anchor.x - width : anchor.x;
        const top = anchor.bottom + height > window.innerHeight - MARGIN ? anchor.top - height : anchor.bottom;
        panel.style.left = `${Math.max(MARGIN, Math.min(left, window.innerWidth - width - MARGIN))}px`;
        panel.style.top = `${Math.max(MARGIN, top)}px`;
        panel.style.visibility = 'visible';
        panel.querySelector<HTMLElement>('input, button')?.focus();
    }, [anchor]);

    useEffect(() => {
        const outside = (target: EventTarget | null) =>
            !ref.current?.contains(target as Node) && !trigger?.contains(target as Node);
        const onPointerDown = (e: PointerEvent) => {
            if (outside(e.target)) onDismiss(false);
        };
        const onScroll = (e: Event) => {
            if (!ref.current?.contains(e.target as Node)) onDismiss(false);
        };
        const onResize = () => onDismiss(false);

        document.addEventListener('pointerdown', onPointerDown);
        document.addEventListener('scroll', onScroll, true);
        window.addEventListener('resize', onResize);
        return () => {
            document.removeEventListener('pointerdown', onPointerDown);
            document.removeEventListener('scroll', onScroll, true);
            window.removeEventListener('resize', onResize);
        };
    }, [trigger, onDismiss]);

    function onKeyDown(e: KeyboardEvent<HTMLDivElement>) {
        if (e.key === 'Escape') {
            e.stopPropagation();
            onDismiss(true);
            return;
        }
        if (role !== 'menu') return;

        const items = Array.from(e.currentTarget.querySelectorAll<HTMLElement>('[role="menuitem"]'));
        const current = items.indexOf(document.activeElement as HTMLElement);
        const next = ({
            ArrowDown: (current + 1) % items.length,
            ArrowUp: (current - 1 + items.length) % items.length,
            Home: 0,
            End: items.length - 1,
        } as Record<string, number>)[e.key];
        if (next !== undefined) {
            e.preventDefault();
            items[next].focus();
        } else if (e.key === 'Tab') {
            // a menu is not part of the tab order: Tab closes it
            e.preventDefault();
            onDismiss(true);
        }
    }

    return createPortal(
        <div
            ref={ref}
            className="popover"
            role={role}
            aria-label={label}
            onKeyDown={onKeyDown}
            onBlur={(e) => {
                if (e.relatedTarget && !e.currentTarget.contains(e.relatedTarget)) onDismiss(false);
            }}
        >
            {children}
        </div>,
        document.body
    );
}
