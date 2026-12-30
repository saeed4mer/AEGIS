import { StrictMode, useLayoutEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import gsap from "gsap";
import { ScrollTrigger } from "gsap/ScrollTrigger";
import "@fontsource-variable/geist/wght.css";
import "@fontsource/ibm-plex-mono/latin-400.css";
import "./styles.css";
import { Diagram } from "./Diagram";
import { Explore } from "./Explore";
import { Lab } from "./Lab";
import { Shield } from "./Shield";
import { Arrow, Header } from "./SiteChrome";
import { amount, chapters, invoices, restoredTotal, sourceTotal } from "./story-data";

gsap.registerPlugin(ScrollTrigger);

const animatedMedia = "(prefers-reduced-motion: no-preference) and (min-height: 640px)";
const explorationChapter = "explore-aegis";

function ChapterNavigation({ active }: { active: number }) {
  return (
    <nav className="chapter-navigation" aria-label="Story chapters">
      <span className="current-chapter" aria-hidden="true">{chapters[active].label}</span>
      <ol>
        {chapters.map((chapter, index) => (
          <li key={chapter.id}>
            <a
              href={`#${chapter.id}`}
              aria-label={chapter.label}
              aria-current={index === active ? "step" : undefined}
            >
              <span>{chapter.label}</span>
            </a>
          </li>
        ))}
      </ol>
    </nav>
  );
}

function InvoiceTable({ repaired }: { repaired: boolean }) {
  return (
    <table className="visually-hidden">
      <caption>{repaired ? "Repaired invoices" : "Invoice comparison"} in AED</caption>
      <thead>
        <tr><th scope="col">Invoice</th><th scope="col">Source receipt</th><th scope="col">{repaired ? "Repaired" : "Restored"}</th></tr>
      </thead>
      <tbody>
        {invoices.map((invoice) => (
          <tr key={invoice.id}>
            <th scope="row">{invoice.id}</th>
            <td>{amount(invoice.source)}</td>
            <td>{amount(repaired ? invoice.source : invoice.restored)}</td>
          </tr>
        ))}
      </tbody>
      <tfoot>
        <tr><th scope="row">Total</th><td>{amount(sourceTotal)}</td><td>{amount(repaired ? sourceTotal : restoredTotal)}</td></tr>
      </tfoot>
    </table>
  );
}

function restoreChapterAfterMount() {
  const navigation = performance.getEntriesByType("navigation")[0] as PerformanceNavigationTiming | undefined;
  const returningFromExplore = navigation?.type === "back_forward"
    && history.state?.aegisReturnChapter === explorationChapter;
  const chapter = returningFromExplore ? explorationChapter : location.hash.slice(1);

  if (chapters.some(({ id }) => id === chapter)) {
    document.getElementById(chapter)?.scrollIntoView();
  }
}

function Landing() {
  const storyRef = useRef<HTMLElement>(null);
  const [progress, setProgress] = useState(0);

  useLayoutEffect(() => {
    const story = storyRef.current;
    if (!story) return;

    const media = gsap.matchMedia();
    media.add(animatedMedia, () => {
      const update = (trigger: ScrollTrigger) => setProgress(trigger.progress * (chapters.length - 1));
      ScrollTrigger.create({
        trigger: story,
        start: "top top",
        end: "bottom bottom",
        onUpdate: update,
        onRefresh: update,
      });

      return () => setProgress(0);
    });

    const restoreFrame = requestAnimationFrame(restoreChapterAfterMount);
    return () => {
      cancelAnimationFrame(restoreFrame);
      media.revert();
    };
  }, []);

  const active = Math.round(progress);
  const diagramOpacity = Math.min(1, Math.max(0, (progress - 0.23) * 1.52));
  const openingOpacity = Math.max(0, 1 - progress * 1.5);
  const showCopy = (index: number) => Math.max(0, Math.min(1, (0.72 - Math.abs(progress - index)) * 4));

  return (
    <>
      <a className="skip-link" href="#what-is-aegis">Skip to the story</a>
      <Header />
      <main className="story" ref={storyRef}>
        <div className="sticky-stage">
          <div className="stage-surface" aria-hidden="true">
            <div className="stage-grid" />
            <div className="stage-border" />
            <div className="opening-trace" style={{ opacity: openingOpacity }}>
              <svg viewBox="0 0 1440 720" preserveAspectRatio="xMidYMid slice" aria-hidden="true">
                <path d="M0 432h188l76-44h147l78 44h192m78 0h248l68 39h157l70-39h138M0 461h102l91-52h181m672 58h157l105-61h132" />
                <path d="M0 508h244l79-46h90m630-64h118l85-49h194M109 299h163l43 25h89m624 9h159l71-41h182" />
                <circle cx="188" cy="432" r="4" /><circle cx="411" cy="388" r="4" />
                <circle cx="1075" cy="471" r="4" /><circle cx="1246" cy="349" r="3" />
              </svg>
            </div>
            <div className="stage-diagram" style={{ opacity: diagramOpacity, transform: `translateY(${14 * (1 - diagramOpacity)}px)` }}>
              <Diagram progress={progress} />
            </div>
          </div>
          <ChapterNavigation active={active} />
        </div>
        <div className="story-chapters">
          {chapters.map((chapter, index) => (
            <section
              className={`chapter chapter--${chapter.id}`}
              id={chapter.id}
              key={chapter.id}
              tabIndex={-1}
              aria-labelledby={`${chapter.id}-title`}
            >
              {index === 0 ? (
                <div className="opening" style={{ "--copy-opacity": openingOpacity } as React.CSSProperties}>
                  <div className="opening-lockup">
                    <Shield className="opening-shield" />
                    <h1 id="opening-title">AEGIS</h1>
                  </div>
                  <a className="begin-link" href="#what-is-aegis">
                    <span>Scroll to begin</span><Arrow direction="down" />
                  </a>
                </div>
              ) : (
                <>
                  <div className="chapter-copy" style={{ "--copy-opacity": showCopy(index) } as React.CSSProperties}>
                    {index < chapters.length - 1 && <p className="chapter-label">{chapter.label}</p>}
                    <h2 id={`${chapter.id}-title`}>{chapter.heading}</h2>
                    <p className="chapter-description">{chapter.copy}</p>
                    {index === 4 && <InvoiceTable repaired={false} />}
                    {index === 5 && <InvoiceTable repaired />}
                    {index === chapters.length - 1 && (
                      <a
                        className="explore-link"
                        href="/explore"
                        onClick={() => history.replaceState({ ...history.state, aegisReturnChapter: explorationChapter }, "")}
                      >
                        Explore AEGIS <Arrow />
                      </a>
                    )}
                  </div>
                  {index < chapters.length - 1 && (
                    <div className="static-diagram"><Diagram progress={index} /></div>
                  )}
                </>
              )}
            </section>
          ))}
        </div>
      </main>
    </>
  );
}

const route = window.location.pathname.replace(/\/$/, "");
const routePages: Record<string, { title: string; Page: typeof Explore }> = {
  "/explore": { title: "Explore AEGIS · Data Recovery Lab", Page: Explore },
  "/lab": { title: "Recovery Lab · AEGIS", Page: Lab },
};
const page = routePages[route];
if (page) document.title = page.title;

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    {page ? <><Header /><page.Page /></> : <Landing />}
  </StrictMode>,
);
