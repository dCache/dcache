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
    // danger: confirms an action that cannot be undone
    variant?: 'primary' | 'ghost' | 'danger';
    size?: 'md' | 'sm';
    fullWidth?: boolean;
    disabled?: boolean;
}

export function Button({ label, icon, iconOnly = false, title, onClick, type = 'button', variant = 'ghost',
                         size = 'md', fullWidth = false, disabled = false }: ButtonProps) {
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
            disabled={disabled}
        >
            {icon && <Icon name={icon} />}
            {!iconOnly && <span>{label}</span>}
        </button>
    );
}
