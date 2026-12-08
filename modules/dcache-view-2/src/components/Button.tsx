interface ButtonProps {
    label: string;
    onClick?: () => void;
    type?: 'button' | 'submit';
    variant?: 'primary' | 'ghost';
    size?: 'md' | 'sm';
    fullWidth?: boolean;
}

export function Button({ label, onClick, type = 'button', variant = 'ghost', size = 'md', fullWidth = false }: ButtonProps) {
    return (
        <button
            type={type}
            className={`btn btn-${variant}${size === 'sm' ? ' btn-sm' : ''}${fullWidth ? ' btn-full' : ''}`}
            onClick={onClick}
        >
            {label}
        </button>
    );
}
