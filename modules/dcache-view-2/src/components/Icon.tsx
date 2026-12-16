// 16x16 line icons; they take the text colour, so they work in light and dark mode
const PATHS = {
    folder: <path d="M1.75 3.75h4.5l1.5 1.5h6.5v7H1.75z" />,
    file: (
        <>
            <path d="M3.75 1.75h5.5l3 3v9.5h-8.5z" />
            <path d="M9.25 1.75v3h3" />
        </>
    ),
    arrowLeft: <path d="M13 8H3M7.5 3.5 3 8l4.5 4.5" />,
    user: (
        <>
            <circle cx="8" cy="5.5" r="2.75" />
            <path d="M2.75 14c.5-2.75 2.6-4.25 5.25-4.25S12.75 11.25 13.25 14" />
        </>
    ),
    more: (
        <>
            <circle cx="3.5" cy="8" r=".75" />
            <circle cx="8" cy="8" r=".75" />
            <circle cx="12.5" cy="8" r=".75" />
        </>
    ),
    trash: <path d="M2.5 4h11M6 4V2.25h4V4M3.75 4l.75 9.75h7l.75-9.75M6.75 6.75v4.5M9.25 6.75v4.5" />,
};

export type IconName = keyof typeof PATHS;

interface IconProps {
    name: IconName;
    size?: number;
    className?: string;
}

/** Decorative icon: hidden from screen readers, the surrounding element carries the meaning. */
export function Icon({ name, size = 14, className }: IconProps) {
    return (
        <svg className={className} width={size} height={size} viewBox="0 0 16 16" fill="none"
             stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round"
             aria-hidden="true">
            {PATHS[name]}
        </svg>
    );
}
