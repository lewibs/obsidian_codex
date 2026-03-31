# Codex Chat (Obsidian Plugin)

Codex-style Obsidian plugin that runs against local `codex app-server`.

## Features

- Right-side chat panel in Obsidian
- Multi-session Codex thread support
- `@path.md` and `[[wikilink]]` reference parsing
- Approval-before-write flow for markdown file changes
- Local Codex CLI app-server transport only (no direct API client in plugin)

## Development

```bash
npm install
npm run check
npm run build
```

Copy `manifest.json`, `main.js`, and `styles.css` into:

`<vault>/.obsidian/plugins/codex-chat/`

Then enable **Codex Chat** in Obsidian community plugins.

## Commands

- `Open Codex Chat`
- `Ask Codex About Current Note`
- `New Codex Conversation`
- `Stop Current Codex Turn`

## Notes

- Desktop only (`isDesktopOnly: true`)
- Requires local Codex CLI (`codex`) installed and authenticated
