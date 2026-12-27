# Arquitetura Daemon + MCP do Unshackle

> Estado: implementado e verificado ao vivo em 25/12/2026 (v7.2.0, edeb223).
> Complementa `MCP_ASYNC_JOBS.md` (desenho anterior de jobs in-process); este documento
> descreve a arquitetura atual com daemon HTTP+WebSocket.

## Visão geral

Três peças, um contrato compartilhado (`unshackle/core/daemon_protocol.py`):

1. **Daemon** (`unshackle daemon`) — servidor aiohttp (HTTP+WS) que gerenciia
   subprocessos de download. Cada comando vira um job com registro próprio
   (status, PID, código de saída, progresso) e streaming em tempo real via WS.
2. **Flag base `--daemon <url>`** (`unshackle/core/__main__.py`) — funciona com
   TODOS os subcomandos: `Commands.invoke` intercepta e encaminha o comando
   inteiro ao daemon via `DaemonClient`; a saída é madeirada de volta do WS.
   Convenção: comandos que tratam o daemon por conta própria marcam
   `daemon_local = True` (`daemon`, `mcp`).
3. **MCP dual-mode** (`unshackle/commands/mcp.py`) — por padrão in-process
   (`asyncio.to_thread` + `LocalJobRegistry`); com `--daemon <addr>` (ou o
   parâmetro próprio `--daemon-addr`, ou herdado do grupo pai) delega o trabalho
   de longa duração ao daemon via `DaemonClient.submit`.

## Endpoints do daemon

| Rota | Método | Função |
|---|---|---|
| `/api/daemon/health` | GET | status, versão, jobs ativos/filas, concorrência |
| `/api/daemon/commands` | POST | submete um comando (argv completo) → job |
| `/api/daemon/jobs` | GET | lista todos os jobs |
| `/api/daemon/jobs/<id>` | GET | detalhes de um job |
| `/api/daemon/jobs/<id>` | DELETE | cancela um job em execução |
| `/api/daemon/jobs/<id>/ws` | GET (WS) | streaming em tempo real (stdout/stderr/status) |

- Registro em memória + semáforo `--concurrency` (padrão 4).
- Statuses: `queued → running → completed | failed | cancelled`
  (mapeados no MCP de `queued→running`, `done→completed`, `failed→error`,
  `cancelled→stopped`).
- Shutdown no Windows: `signal.signal` (SIGINT/SIGTERM/SIGBREAK) +
  `SetConsoleCtrlHandler` via ctypes (o `handle_signals` do aiohttp é no-op no
  Windows). `CTRL_BREAK_EVENT` verificado neste ambiente.

## Verificação ao vivo (25/12/2026)

- `unshackle daemon --concurrency 2 --port 8787` → health OK
  (`{"status":"ok","version":"7.2.0","active_jobs":0,...}`).
- `unshackle --daemon http://127.0.0.1:8787 dl ATVP --help` → comando
  encaminhado, executado como subprocesso remoto (job `8b46c3a7cca3`, exit 0),
  WS 101 upgrade, registro consultável em `/api/daemon/jobs`.
- `unshackle --daemon http://127.0.0.1:8787 mcp` → log
  "MCP delegating long-running work to the unshackle daemon at http://127.0.0.1:8787"
  / "MCP mode: daemon-delegated".
- Evidências anteriores dos sub-agentes: `verify_daemon.py` (14/14 verificações
  ao vivo, incluindo cancelamento real de um `dl ATVP` em execução) e
  `verify_mcp_dual_mode.py` (download Apple TV+ real concluído in-process:
  HEVC 3840×2160, 2× AAC en+pt-BR, 17× WebVTT, 933,6 s, 1,29 GB; mypy/ruff/isort
  limpos). `tests/test_daemon_cli.py` (5 testes de encaminhamento base).

## Como usar

```powershell
# Terminal 1: iniciar o daemon
unshackle daemon --concurrency 4 --port 8787

# Terminal 2: qualquer comando via daemon
unshackle --daemon http://127.0.0.1:8787 dl ATVP umc.cmc.xxxxx

# MCP delegando para o daemon
unshackle --daemon http://127.0.0.1:8787 mcp

# MCP in-process (padrão, sem daemon)
unshackle mcp
```

## Observações

- `JobInfo` não traz kind/service/title — o MCP infere de `argv`.
- `DaemonError` → `ToolError` no MCP; o SDK `server.call_tool` re-lança
  `ToolError` enquanto o wire retorna `is_error` — a verificação aceita ambos.
- Múltiplos processos `unshackle mcp` podem estar rodando com código antigo;
  reiniciar o servidor MCP após editar `tracks.py`/`hls.py`.
