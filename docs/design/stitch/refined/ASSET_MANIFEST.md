# Refined Design Asset Manifest (`Part 1.4.2.1`)

> **Stitch Project:** `Lighthouse — Frontend Design Exploration` (`projects/16853736077128776545`)  
> **Uploaded Stitch Design System:** `assets/77b2db5f50c241cb8a826db1e7428424` (`Lighthouse`, `Inter / Inter`, created from uploaded `DESIGN.md` summary; preserved original A/B/C folders untouched)  
> **Privacy Check:** All `metadata/*.json` files exclude signed `downloadUrl` strings and credentials.

---

## 1. Primary Review Assets (Refined Candidate)

| Asset | Local Screenshot | Reference HTML | Metadata JSON | Stitch Screen ID | Exported Dims | Purpose |
|---|---|---|---|---|---|---|
| **Dark Master Overview** | [overview-dark.png](overview-dark.png) | [overview-dark.html](reference/overview-dark.html) | [overview-dark.json](metadata/overview-dark.json) | `d02693213ae44542b689739cabea19c7` | `2560×2048` (`DESKTOP` `1440×900` brief) | Primary refined dark-mode shell & foundation readiness view |
| **Light Master Overview** | [overview-light.png](overview-light.png) | [overview-light.html](reference/overview-light.html) | [overview-light.json](metadata/overview-light.json) | `0b4c074202264a4cb7c0b8378e0708dd` | `2560×2048` (`DESKTOP` `1440×900` brief) | Primary refined light-mode shell & foundation readiness view |
| **System & Settings** | [system-settings.png](system-settings.png) | [system-settings.html](reference/system-settings.html) | [system-settings.json](metadata/system-settings.json) | `bef9d58f17e84197a4005420a597b63d` | `2560×2280` (`DESKTOP`) | Appearance switcher (`Light`/`Dark`/`System`), safe diagnostics & manual refresh |
| **Application States (B–G)** | [application-states.png](application-states.png) | [application-states.html](reference/application-states.html) | [application-states.json](metadata/application-states.json) | `445e1bbfb11a4b9f9bb1d3cabd6fd486` | `2560×2048` (`DESKTOP`) | Loading, `HTTP 503` Not Ready, Disconnected, Invalid Response, Stale, and Planned boundary states |
| **Mobile Overview (`390×844`)** | [mobile-overview.png](mobile-overview.png) | [mobile-overview.html](reference/mobile-overview.html) | [mobile-overview.json](metadata/mobile-overview.json) | `e39eff8cec47494eb63d082ae07bfe1c` | `780×2180` (`MOBILE`) | Responsive single-column stack & mobile navigation drawer header |

## 2. Preserved Exploration Assets (`Part 1.4.2`)

- [direction-a/overview.png](../direction-a/overview.png) (`cbcc8a68a3694930af9cbec642c5b4e3`)
- [direction-b/overview.png](../direction-b/overview.png) (`f8a19be2fe1b46139e79dcd2a57f2a51`)
- [direction-c/overview.png](../direction-c/overview.png) (`d3d4598b87604d4f8916e88e02a96bc9`)

## 3. External Dependencies Quarantined to Reference HTML

Every `reference/*.html` file includes `https://cdn.tailwindcss.com?plugins=forms,container-queries`, Google Fonts (`Inter`, `JetBrains Mono`, `Material Symbols Outlined`), and small inline `<script>` theme stubs solely for static Stitch rendering. Production Part 1.4.3 builds must **never** copy these CDN scripts verbatim; all styling, fonts, and Lucide icons must bundle locally offline.
