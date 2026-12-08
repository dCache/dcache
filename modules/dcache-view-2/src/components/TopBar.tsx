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
                <Button label={username ?? 'Profile'} icon="user" title="Profile" size="sm" />
                <Button label="Logout" onClick={onLogout} variant="ghost" size="sm" />
            </nav>
        </header>
    );
}
