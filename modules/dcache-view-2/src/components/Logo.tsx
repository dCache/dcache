import type { CSSProperties } from 'react';
import logo from '../assets/dCacheLogo.png';

interface LogoProps {
    size: number;
}

// a span instead of <img> so dark mode can recolour the logo via CSS mask
export function Logo({ size }: LogoProps) {
    return (
        <span
            className="logo"
            role="img"
            aria-label="dCache"
            style={{ '--logo-url': `url(${logo})`, width: size, height: size } as CSSProperties}
        />
    );
}
