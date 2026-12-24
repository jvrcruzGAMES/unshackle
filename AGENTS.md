# AGENTS.md

Read **`Services/AGENTS.md`** before working in this repository — it holds the
project's agent guidance and conventions (MCP routing through `mcpq`,
evidence-based decisions, reusing prior conversations).

## Quick orientation

- `Services/` — highest-priority unshackle service pack. Each subfolder with an
  `__init__.py` is one service; the folder name is the service tag
  (`unshackle dl <TAG> <title-id-or-url>`).
- `unshackle/` — the application.
- `Prompts/` — task prompts for each streaming service.

All detailed conventions live in `Services/AGENTS.md` — read it first.
