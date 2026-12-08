import { Icon, type IconName } from './Icon.tsx';

interface ButtonProps {
    // visible text; for icon-only buttons the accessible name instead
    label: string;
    icon?: IconName;
    iconOnly?: boolean;
    // tooltip on hover
    title?: string;
    onClick?: () => void;
    type?: 'button' | 'submit';
    variant?: 'primary' | 'ghost';
    size?: 'md' | 'sm';
    fullWidth?: boolean;
}

export function Button({ label, icon, iconOnly = false, title, onClick, type = 'button', variant = 'ghost',
                         size = 'md', fullWidth = false }: ButtonProps) {
    const classes = ['btn', `btn-${variant}`];
    if (size === 'sm') classes.push('btn-sm');
    if (iconOnly) classes.push('btn-icon');
    if (fullWidth) classes.push('btn-full');

    return (
        <button
            type={type}
            className={classes.join(' ')}
            aria-label={iconOnly ? label : undefined}
            title={title}
            onClick={onClick}
        >
            {icon && <Icon name={icon} />}
            {!iconOnly && <span>{label}</span>}
        </button>
    );
}
