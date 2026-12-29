import { Shield } from "./Shield";

export function Arrow({ direction = "right" }: { direction?: "right" | "down" | "left" }) {
  return (
    <svg className={`arrow arrow--${direction}`} width="18" height="18" viewBox="0 0 24 24" fill="none" aria-hidden="true">
      <path d="M4 12h15m-6-6 6 6-6 6" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

export function Header() {
  return (
    <header className="site-header">
      <a className="header-brand" href="/" aria-label="AEGIS home">
        <Shield />
        <span>AEGIS</span>
      </a>
      <span className="site-description">Data recovery lab</span>
    </header>
  );
}
