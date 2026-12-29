# AEGIS web

The landing page tells the AEGIS recovery story through a two-invoice illustration. `/explore` is the entry point for the guided tour planned for UI2. Both pages run locally with the frontend server alone.

## Run locally on Windows

Use Node.js 20.19+ on the 20.x line, or Node.js 22.12+. From the repository root, run these commands in PowerShell.

```powershell
Set-Location web
npm.cmd ci
npm.cmd run dev
```

Open [the landing page](http://127.0.0.1:5173/) or [the Explore entry](http://127.0.0.1:5173/explore). Vite prints the port it selects.

## Check a production build

```powershell
npm.cmd run build
npm.cmd run preview
```

The build writes static files to `dist/`. Vite preview serves `/explore` directly. A different static host needs an HTML fallback to `index.html` for that route.

## Motion and artwork

Scrolling advances the illustration in either direction. The chapter links jump to individual beats. Reduced motion and short viewports use the same story in normal document flow with static illustrations. The split-path shield is an editable vector in `src/Shield.tsx`, with a small-size variant in `public/favicon.svg`.

## Backend checks for the UI1 change

With the repository's Python environment and the installed native PostgreSQL binaries, the original probe reproduced 216 aggregate passes, 210 invoice-level inconsistencies, and the expected fallback. Portable regression ran 67 methods with 62 passes and five expected native-fixture skips. See the [Windows runbook](../docs/runbook.md#portable-regression) for the commands and fixture requirements.
