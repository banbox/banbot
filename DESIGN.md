---
name: Banbot Workstation
description: One dense trading workstation for strategy research through live bots, thin chrome, hairline borders, numbers first.
colors:
  primary: "#2962ff"
  primary-link: "#1f4fd8"
  ground: "#f0f2f6"
  panel: "#ffffff"
  panel-sunken: "#f4f6fa"
  hairline: "#dfe3eb"
  ink: "#131722"
  muted: "#4a5368"
  subtle: "#646d82"
  hover: "#eef1f6"
  selected: "#e3ebff"
  up: "#0a8270"
  down: "#d42a36"
  warning: "#a86200"
  info: "#0b6bcb"
  dark-ground: "#0f1115"
  dark-rail: "#14161b"
  dark-panel: "#1a1d24"
  dark-panel-sunken: "#22262f"
  dark-hairline: "#2e333e"
  dark-ink: "#e6e8ec"
  dark-link: "#7aa2ff"
  dark-muted: "#a3abbb"
  dark-subtle: "#8a93a6"
  dark-hover: "#252a34"
  dark-selected: "#22346a"
  dark-up: "#2bb5a8"
  dark-down: "#f0565b"
  series-1: "#2962ff"
  series-2: "#e8590c"
  series-3: "#0a8270"
  series-4: "#9c36b5"
  series-5: "#b08900"
  series-6: "#d6336c"
  series-7: "#1098ad"
  series-8: "#5c677d"
typography:
  headline:
    fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', 'Helvetica Neue', Arial, sans-serif"
    fontSize: "1.25rem"
    fontWeight: 600
    lineHeight: 1.3
    letterSpacing: "-0.01em"
  title:
    fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', 'Helvetica Neue', Arial, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 600
    lineHeight: 1.5
  body:
    fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', 'Helvetica Neue', Arial, sans-serif"
    fontSize: "0.875rem"
    fontWeight: 400
    lineHeight: 1.5
  label:
    fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', 'Helvetica Neue', Arial, sans-serif"
    fontSize: "0.8125rem"
    fontWeight: 500
    lineHeight: 1.5
  caption:
    fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', 'Helvetica Neue', Arial, sans-serif"
    fontSize: "0.75rem"
    fontWeight: 400
    lineHeight: 1.5
  kpi-value:
    fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', 'Helvetica Neue', Arial, sans-serif"
    fontSize: "1.25rem"
    fontWeight: 600
    lineHeight: 1.3
    fontFeature: "'tnum'"
  mono:
    fontFamily: "ui-monospace, 'SF Mono', 'JetBrains Mono', Menlo, Consolas, 'Liberation Mono', monospace"
    fontSize: "0.75rem"
    fontWeight: 400
    lineHeight: 1.5
rounded:
  field: "0.25rem"
  box: "0.375rem"
  pill: "0.625rem"
spacing:
  xs: "0.25rem"
  sm: "0.5rem"
  md: "0.75rem"
  lg: "1rem"
  xl: "1.25rem"
  page-x: "1.5rem"
components:
  button-default:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.ink}"
    rounded: "{rounded.field}"
  button-default-hover:
    backgroundColor: "{colors.hover}"
  button-primary:
    backgroundColor: "{colors.primary}"
    textColor: "{colors.panel}"
    rounded: "{rounded.field}"
  button-ghost-hover:
    backgroundColor: "{colors.hover}"
  input:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.ink}"
    rounded: "{rounded.field}"
  panel:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.ink}"
    rounded: "{rounded.box}"
    padding: "1rem"
  panel-head:
    padding: "0.375rem 0.75rem 0.375rem 1rem"
    height: "2.75rem"
  kpi:
    backgroundColor: "{colors.panel}"
    textColor: "{colors.ink}"
    padding: "0.75rem 1rem"
  nav-item:
    textColor: "{colors.muted}"
    rounded: "{rounded.field}"
    height: "2rem"
    padding: "0 0.625rem"
  nav-item-hover:
    backgroundColor: "{colors.hover}"
    textColor: "{colors.ink}"
  nav-item-active:
    backgroundColor: "{colors.selected}"
    textColor: "{colors.primary-link}"
  topbar:
    backgroundColor: "{colors.panel}"
    height: "3rem"
  rail:
    backgroundColor: "{colors.panel}"
    width: "14.5rem"
  pick-row-active:
    backgroundColor: "{colors.selected}"
    rounded: "{rounded.field}"
    height: "2rem"
  detail-drawer:
    backgroundColor: "{colors.panel}"
    width: "48rem"
---

# Design System: Banbot Workstation

## Overview

**Creative North Star: "The Trading Workstation"**

One workstation covers the whole chain from strategy editor to backtest, optimisation, deployment and live bots. Charts and tables own the screen. The chrome is a thin frame: a left rail, a top bar, bordered panels on a slightly tinted ground. The craft bar is the category standard (TradingView): dense, numeric, keyboard-first, quiet. Light, dark and system themes are all first-class and share one structure; only the token values change.

Depth comes from 1px hairlines and tonal steps (ground, panel, sunken), not from shadows. Colour is spent sparingly: one action and selection blue, and a rise/fall pair that appears only on values that rise or fall. Everything else is neutral ink at three strengths. The root font size is 15px, so every rem value below renders at 1.0 x 15px, and the 0.875rem body reads as about 13px.

The active bot, account and environment stay visible in the top bar. The command palette reaches every page from the keyboard.

**Key Characteristics:**
- Hairline borders (1px) and tonal layering; shadows only on floating layers.
- Tabular numerals on every table and metric.
- Blue (primary) means action or selection; teal and red mean up and down, nothing else.
- Compact controls and rows: 2rem navigation rows, 2.75rem panel heads, 0.5rem table row padding.
- Neutral state feedback at 150ms; live values flash once.

## Colors

A cool, near-neutral blue-grey ladder with one saturated blue accent. Light and dark share role names; the frontmatter lists the light value and the `dark-*` counterparts for roles that differ. The accent and focus ring use the same blue (#2962ff) in both themes; series 1 matches it in light and is brighter (#5b8cff) in dark.

### Primary
- **Workstation Blue** (#2962ff): filled buttons, focus ring, text caret, selection tint, the one accent in both themes.
- **Link Blue** (#1f4fd8 light, #7aa2ff dark): primary used as text (links, active nav label, back links). Lighter in dark so contrast holds. Never use the fill blue for small text.

### Neutral
- **Content Ground** (#f0f2f6 light, #0f1115 dark): the page background behind panels.
- **Panel White / Panel Slate** (#ffffff light, #1a1d24 dark): panels, top bar, inputs, full-screen workspaces. The rail is #ffffff light and #14161b dark.
- **Sunken** (#f4f6fa light, #22262f dark): code blocks, zebra rows, disabled controls.
- **Hairline** (#dfe3eb light, #2e333e dark): every border, divider and scrollbar thumb.
- **Ink** (#131722 light, #e6e8ec dark): primary text.
- **Muted** (#4a5368 light, #a3abbb dark): secondary text, labels, inactive nav.
- **Subtle** (#646d82 light, #8a93a6 dark): captions, table heads, placeholders, hints.
- **Hover** (#eef1f6 light, #252a34 dark): row, menu and ghost-button hover.
- **Selected** (#e3ebff light, #22346a dark): current nav item, active list row.

### Semantic
- **Rise** (#0a8270 light, #2bb5a8 dark): `.up`, positive KPI trend, success.
- **Fall** (#d42a36 light, #f0565b dark): `.down`, negative KPI trend, error, failed empty state.
- **Warning** (#a86200 light, #f0a030 dark): approval badges and pending dots.
- **Info** (#0b6bcb light, #4aa3f0 dark): informational alerts.

### Chart series
Eight ordered categorical colours, taken in order and never reordered: blue, orange, teal, purple, ochre, pink, cyan, slate (light values in the frontmatter, brighter variants in dark; both sets are the `--bb-series-1..8` variables in `src/style.css`).

### Named Rules
**The Rise-Fall Rule.** Teal and red appear only on values that move up or down (P&L, change, trend, status success/error). They are never decoration, never a brand colour, never a button fill.

**The Link-Blue Rule.** Blue as text uses the link token; blue as fill uses the primary token. Pair them by role, not by taste.

## Typography

**Body and Display Font:** system sans stack (-apple-system, Segoe UI, PingFang SC, Microsoft YaHei, Helvetica Neue, Arial)
**Mono Font:** ui-monospace stack (SF Mono, JetBrains Mono, Menlo, Consolas)

**Character:** Native, compact, bilingual (Chinese and Latin). One family at weights 400, 500 and 600 does all the work; hierarchy comes from size and ink strength, not from a second face.

### Hierarchy
- **Headline** (600, 1.25rem, 1.3, -0.01em): page `h1` in PageHeader and KPI values.
- **Title** (600, 0.875rem to 0.9375rem): panel titles (0.875rem), card and drawer titles (0.9375rem), section titles (0.8125rem).
- **Body** (400, 0.875rem, 1.5): default text. Descriptions cap at 72ch.
- **Label** (500, 0.8125rem): table body, form legends, nav items, key-value lists, buttons.
- **Caption** (400 to 500, 0.75rem): KPI labels, table heads, nav group labels, hints, in subtle or muted ink.
- **Mono** (0.75rem): JSON blocks and code.

### Named Rules
**The Tabular Rule.** Tables, `.num`, stat values and KPI values use tabular numerals; numeric cells right-align and do not wrap.

**The Sentence-Case Rule.** Group labels and table heads are sentence case in subtle ink at 0.75rem. They are not uppercased and carry no letter-spacing.

## Layout

A fixed shell: sticky left rail (14.5rem, collapsing to a 3.5rem icon bar on desktop, becoming an overlay drawer of min(17rem, 84vw) under 768px), a sticky 3rem top bar, and a scrolling main area on the ground colour. Pages use `bb-page`: a column with 1rem gap and 1.25rem 1.5rem padding (0.875rem 0.75rem under 768px). Width variants: `bb-page-narrow` (62rem, forms) and `bb-page-mid` (90rem); both are left-aligned (not centred) so the page title sits at the same x on every page; data pages run full width. Full-screen workspaces (editor, K-line) hide the top bar and use a floating menu button.

KPI strips are an auto-fit grid (min 10.5rem per cell) inside one bordered box with hairline dividers. Key-value lists are two-column grids (`max-content` label, flexible value) that fold to one column under 15rem per group. Spacing steps in use: 0.25, 0.5, 0.75, 1, 1.25, 1.5rem. Tables scroll horizontally inside their panel with edge shades; an action column sticks to the right on desktop only.

Breakpoint: 768px is the only structural break (rail to drawer, tighter page padding, taller touch targets in the nav).

## Elevation & Depth

Flat by default. Panels, cards, stats, tables and the top bar are separated by 1px hairlines and a ground/panel tonal step; daisyUI depth and noise are zeroed. Shadows exist only on layers that float above the page and must read as detached.

### Shadow Vocabulary
- **Menu** (`0 10px 28px -10px rgb(0 0 0 / 0.3)`): dropdowns, tree menus, draw-bar menus.
- **Dialog** (`0 16px 40px -12px rgb(0 0 0 / 0.35)`): modal boxes, command palette.
- **Toast** (`0 12px 28px -12px rgb(0 0 0 / 0.35)`): alerts.
- **Drawer** (`-12px 0 32px oklch(0% 0 0 / 0.14)`) with a 0.32 black scrim: the right detail drawer.

### Named Rules
**The Hairline Rule.** Resting surfaces never carry a shadow. If something needs separation at rest, give it a 1px hairline or a tonal step.

## Shapes

Small, quiet corners. Controls, nav rows, list rows and menu items use 0.25rem (about 4px). Panels, KPI strips, alerts, modals and cards use 0.375rem (about 6px). Count badges use a 0.625rem pill. Circles appear only on the floating menu button and loading dots. Borders are always 1px in hairline colour. Scrollbars are 8px, transparent track, hairline thumb.

## Components

Components are daisyUI 5 primitives restyled by `src/style.css`, plus a small set of shared pieces (`src/lib/ui`, `src/lib/dash`, and PickList, DetailDrawer and FramePanel in `src/lib/kline`, `src/lib/order` and `src/lib/backtest`) and `bb-*` classes.

### AppShell
Rail plus top bar plus main. Rail: brand row at topbar height, grouped navigation with 0.75rem group labels in subtle ink, 2rem items with 1.125rem icons. Active item: selected tint and link-blue label at weight 600 (no edge bar). Badges are warning-coloured pills, collapsing to a dot when the rail is icon-only. Top bar slots: toggle button, start content (bot/account switcher, environment pill), right-aligned utilities, optional thin progress strip.

### PageHeader
Title (headline), optional meta snippet (status or environment pill), right-aligned actions with the primary action last, optional one-line description (muted, 72ch), optional back link (0.75rem, muted, link blue on hover), optional sub-navigation row.

### Panel
Bordered, 0.375rem radius, panel fill. Head: 2.75rem minimum, title at 0.875rem 600 with an optional subtle count, toolbar right. Body 1rem padding, or `flush` for tables and charts with horizontal scroll shading. Optional footer row, right-aligned, top hairline.

### Kpi
A cell in a `bb-kpis` strip: caption label, headline value (tabular), optional muted sub line. The `compact` variant (0.875rem 600, no enlargement) is for text values such as timestamps, period lists, durations and status words, so they do not wrap as large numerals. Trend colours the value up or down; a changed value flashes once (900ms). First render and load-from-empty never flash.

### PnlCurve
`src/lib/ui/PnlCurve.svelte`: a responsive SVG line-and-area chart for an equity series on a real time axis. Gridlines in hairline at 60%, tabular axis labels at 11px in subtle, about 4 round y ticks fitted to the data with an 8% margin; the axis does not force a zero line. X labels are `MM-DD HH:mm` for spans up to two days and `YYYY-MM-DD` beyond. The line and its 10% area wash take rise or fall colour from the last value against the first (neutral when equal); a single point draws as a dot. A readout row above the plot shows the minute-precision time in the interface timezone, equity, change and percentage against the range start (rise or fall colour), plus cumulative PnL and open orders for the bot source; it defaults to the latest point and follows the pointer with a dashed crosshair. The overview panel pairs it with two segmented groups in the panel head (data source, range; `aria-pressed`, unavailable sources disabled with a reason in `title`) and a one-line subtle note under the chart.

### DateTimeInput
`src/lib/ui/DateTimeInput.svelte`: the single date-time field, a text input that shows and accepts `YYYY-MM-DD HH:mm` (optional `:ss`) in 24-hour form in the interface timezone, never the native `datetime-local` picker. It also accepts a pasted ISO string (converted to the interface timezone). Its bound value stays `YYYY-MM-DDTHH:mm` so callers are unchanged. Invalid text shows `input-error` with a title and `aria-invalid`, and is neither cleared nor propagated. Day-only `YYYYMMDD` fields (K-line range, order search) stay plain text inputs with a `YYYYMMDD` placeholder and numeric input mode.

### EmptyState
Centred column, 2.5rem vertical padding. Optional 1.5rem icon, 0.875rem 600 title, muted description at 52ch, action buttons below. The error tone turns the title fall-red and uses `role=alert`.

### PowCaptcha
`src/lib/ui/PowCaptcha.svelte`: the built-in proof of work captcha behind a `base` prop (bot address), a bindable one-shot `token` and an optional `onstate` callback. It starts on mount without a click and renders one compact row on a sunken strip (`bg-base-200`, 1px border, 0.8125rem text) with a muted label above, inside `role="status"` and `aria-live="polite"`. States: Verifying with a primary `progress` bar and a percentage (indeterminate while the challenge is fetched; daisyUI already stops the indeterminate animation under `prefers-reduced-motion`), Verified with a success `check-circle`, Verification failed in error ink with a `btn-xs` Retry, and a warning `clock` row with a live `Please try again in N s` countdown that retries on its own. `token` is cleared while solving and 10 seconds before the challenge expires, then a new one is solved. `reset()` is called after every sign-in attempt because a solution works once. Pure logic (SHA-256, token encoding, expiry) lives in `src/lib/dash/pow.ts`.

### Turnstile
`src/lib/ui/Turnstile.svelte`: wraps the Cloudflare Turnstile widget behind a `siteKey` prop and a bindable one-shot `token` (empty until verified, after expiry and after a reset). The script is loaded once and only when needed; the widget follows the light or dark theme and is redrawn when it changes. A failed or blocked script load swaps the widget for an inline error on a sunken strip with a Reload button, so a form never hangs. `reset()` is called after every failed submit because a token works once. Label in muted ink, 0.8125rem message text.

### ConnectBot
`src/lib/dash/ConnectBot.svelte`: the single form for connecting a bot, used in a 460px Modal (`AddBot.svelte` wraps it). Fields stack with labels above: optional connection code (monospace, parsed on input; a parse error appears under the field), server address (normalized, with a hint), username, access key with a Show or Hide button joined to the input. When the address answers `auth_options` with a captcha (`pow` or `turnstile`) the PowCaptcha or Turnstile block appears above the actions and the primary button stays disabled until it passes; PowCaptcha solves itself. Failures (wrong credentials, captcha states, unreachable) are error-ink lines above the button; a 429 adds a live `Try again in N s` line and disables the button. The relogin variant hides the code field and makes the address read-only.

### ExportPackage
`src/lib/dash/ExportPackage.svelte`: a 620px Modal that exports a deployment package. Phase one is a form (target system, architecture, optional host, port, username, role with a one-line description, an exchange-keys toggle that reveals a warning alert, a Captcha radio group with Built-in (default), Cloudflare Turnstile and Off; the built-in option shows a one sentence explanation, Turnstile shows its description and the site key and secret key fields, Off shows a one line warning). Phase two keeps the access details on top (username, address, access key and connection code, each in a monospace read-only field with a Copy button that turns into Copied for 1.6s, plus a warning alert that the key is shown once) and the build below: a progress bar with an `aria-live` message and Cancel, then a primary Download button with the size and four deployment steps, or the error with Back and Build again. Closing while the key is uncopied and undownloaded, or while building, asks for confirmation. The key lives only in component memory.

### ThemeSwitch
Ghost square icon button opening a small menu of Light, Dark, System; the current mode is link-blue and bold.

### Buttons
Weight 500, 0.25rem radius, 150ms colour transitions with the standard ease. Default: panel fill, hairline border, ink text; hover fills with hover tone. Primary: blue fill, white text. Ghost: transparent, hover tone. Outline: hairline border; hover darkens the border to subtle. Disabled: sunken fill, subtle text, not-allowed cursor. Sizes follow daisyUI (`btn-sm` for toolbars and tables).

### Inputs and fields
Panel fill, hairline border, 0.25rem radius. Hover darkens border to subtle. Focus: primary border plus a 2px primary ring at 30% opacity, no offset. Placeholders in subtle. Labels and legends in muted, legends 0.8125rem 500.

### Tables
0.8125rem, head cells 0.75rem 500 subtle on panel fill, 0.5rem x 0.75rem cell padding (sm 0.375 x 0.625, xs 0.25 x 0.5), row hairlines, hover row tone, optional zebra at 55% sunken.

### PickList
Search-first compact list used for symbols, indicators and time zones inside a modal. A 2.5rem search row with the input always focused, a listbox of 2rem rows (0.8125rem), arrow keys move the highlight, Enter picks, the hover and keyboard highlight share the selected tint. Footer hints and a "keep typing" line when capped at 200 rows.

### DetailDrawer
Right-side sheet (default 48rem, full width on narrow screens) over a 0.32 scrim, so the table or chart stays visible beside it. Head 3rem with title (0.9375rem 600), meta pills and a close button; scrolling body of `bb-section` blocks separated by top hairlines; footer with view actions left and dangerous actions right. Focus moves to the close button on open and returns to the opener on close.

### FramePanel
A 520px host for a backend-generated report in an iframe. A skeleton fills it until the frame paints; a failed fetch swaps in an error EmptyState with a retry button.

### Global bb-* classes
`bb-page`, `bb-panel`, `bb-toolbar`, `bb-kpis`/`bb-kpi`, `bb-dl` and `bb-dl-cols` (key-value), `bb-section` and `bb-section-title`, `bb-json`, `bb-scroll-x`, `bb-sticky-end`, `bb-actions2` (two fixed table action slots), `bb-muted`, `bb-subtle`, `bb-flash`.

## Do's and Don'ts

### Do:
- **Do** take every colour from the daisyUI semantic tokens or a `--bb-*` variable; both themes must work from the same markup.
- **Do** wrap pages in `bb-page` with PageHeader, then Panel or `bb-kpis`; put the primary page action last in PageHeader actions.
- **Do** separate surfaces with 1px hairlines and tonal steps, and keep shadows to menus, dialogs, toasts and the drawer.
- **Do** show numbers in tabular numerals, right-aligned, and colour only moving values with up and down.
- **Do** use link blue for blue text and selected tint plus link-blue label for the active item.
- **Do** keep transitions to 150ms colour and opacity on state change, honour reduced motion, and flash live values once.
- **Do** show an EmptyState with the next step instead of a blank panel.

### Don't:
- **Don't** use teal or red as decoration, brand colour or button fill.
- **Don't** add shadows to resting panels, cards or the top bar.
- **Don't** introduce a second typeface or an uppercase, letter-spaced label style.
- **Don't** use filled-blue text on small copy; it fails contrast in dark.
- **Don't** stack bordered boxes inside bordered panels; use `bb-section` dividers.
- **Don't** return to a flat long sidebar list or a dropdown top menu; group navigation in the rail.
- **Don't** hard-code hex values in components; add or reuse a token.

## Not Canonized

The strategy editor tab marks the active tab with an inset 2px top edge in primary (`box-shadow: inset 0 2px 0`). It is a one-sided edge bar, so it is recorded here as a build defect and not as a house pattern; active tabs elsewhere use tonal fill.
