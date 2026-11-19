# Tenacity website

The product page for Tenacity: a live crash demo you can break, how the engine works, and
the evidence behind it. Plain HTML, CSS and JavaScript, with no build tool and no
dependencies beyond Google Fonts.

<img src="docs/hero-dark.png" alt="The product page with the live demo just after a worker was killed" width="900">

## Layout

| Path | What |
|---|---|
| `src/page.html` | The page: styles, markup and the crash simulator. Edit this one. |
| `build.sh` | Wraps `src/page.html` into `public/index.html`. Run it after every edit and commit both. |
| `public/` | What Vercel serves. Nothing else in this folder is deployed. |
| `vercel.json` | Static hosting: no install or build step, `public/` as output, and a skip rule so commits that don't touch `site/` don't redeploy. |
| `diagrams/` | Source of the architecture and crash-recovery images in the engine README. `sh diagrams/render.sh` re-renders them into `../docs/img` (needs Edge or Chrome). |
| `docs/` | Screenshots of the page. |

```bash
sh site/build.sh                      # after editing site/src/page.html
```

## Deploying on Vercel

The Vercel project's **Root Directory is `site`**. Vercel reads `site/vercel.json`, runs
no build, and serves `site/public/`. A push to `main` that changes anything under `site/`
deploys to production; other pushes are skipped by `ignoreCommand`.

`public/index.html#snapshot` opens the demo frozen just after its first crash, for screenshots.
