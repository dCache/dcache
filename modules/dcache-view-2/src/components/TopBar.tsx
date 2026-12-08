import { Button } from './Button.tsx';
import { Logo } from './Logo.tsx';

interface Account {
    username: string | null;
    onLogout: () => void;
}

interface TopBarProps {
    // without an account (signed out) the bar shows only the logo
    account?: Account;
}

export function TopBar({ account }: TopBarProps) {
    if (!account) {
        return (
            <header className="top-bar top-bar--plain">
                <Logo size={24} />
            </header>
        );
    }

    const { username, onLogout } = account;
    return (
        <header className="top-bar">
            <Logo size={24} />
            <nav className="top-bar__actions" aria-label="Account">
                {/* placeholder: will open the profile page once it exists */}
                <button type="button" className="btn btn-ghost btn-sm" title="Profile">
                    <svg viewBox="0 0 16 16" width="14" height="14" fill="none" stroke="currentColor"
                         strokeWidth="1.5" strokeLinejoin="round" aria-hidden="true">
                        <circle cx="8" cy="5.5" r="2.75" />
                        <path d="M2.75 14c.5-2.75 2.6-4.25 5.25-4.25S12.75 11.25 13.25 14" />
                    </svg>
                    <span>{username ?? 'Profile'}</span>
                </button>
                <Button label="Logout" onClick={onLogout} variant="ghost" size="sm" />
            </nav>
        </header>
    );
}
