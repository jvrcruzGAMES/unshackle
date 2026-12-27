# MCP assíncrono e baseado em jobs — `unshackle mcp`

**Data:** 25/12/2026
**Arquivo principal alterado:** `unshackle/unshackle/commands/mcp.py`
**Script de verificação novo:** `unshackle/verify_mcp_async_jobs.py`
**Tipo:** mudança de implementação (arquitetura async/job-based) + verificação end-to-end contra o servidor MCP real.

---

## Veredito: ✅ APROVADO

`download_title` e `import_export` agora retornam **imediatamente** com um `job_id` e status `running`, enquanto o download roda como job em segundo plano; o agente monitora com `get_download_job` / `list_download_jobs` (progresso, fase, faixas, arquivos) e cancela com `cancel_download`. Evidência real end-to-end (job `ae28029e6ff3`, §4.4): a chamada `download_title` respondeu em **0,044 s** com status `running`; o job foi acompanhado até `completed` (~186 s, 21/21 faixas, `error: null`); o arquivo de saída passou no ffprobe (vídeo hevc 3840×2160 + áudio aac en/pt-BR + legendas webvtt). Detalhes abaixo.

---

## 1. Comportamento anterior (bloqueante)

Antes desta mudança, as duas ferramentas de download faziam:

```python
job = _new_job(tag, title_id, params)
with _JOBS_LOCK:
    _JOBS[job.job_id] = job
return await asyncio.to_thread(_run_download, tag, title_id, params, job)
```

Ou seja: o `tools/call` só respondia **quando o download inteiro terminava**. Consequências práticas:

- A chamada da ferramenta bloqueava pelo tempo total do download (minutos), sujeita a timeout do cliente MCP;
- O agente não conseguia acompanhar o progresso **pela própria chamada** — só via as ferramentas de job, que existiam mas ficavam sem papel claro no fluxo;
- A infraestrutura parcial já existia (`DownloadJob`, `_JOBS` + `_JOBS_LOCK`, `_new_job`, `_run_download` com `_finish`/`_sink`, `list_download_jobs`, `get_download_job`, `cancel_download`), mas faltava o lançamento não bloqueante.

## 2. Novo desenho (assíncrono, baseado em jobs)

### 2.1 Fluxo

```
download_title(service, title_id, ...)          import_export(export_file, ...)
        │                                                │
        ▼                                                ▼
  _new_job(...)  ──►  DownloadJob(kind="download"/"import", status="running")
        │
        ▼
  _start_job(job, _run_download, ...)
        │   ├─ registra o job em _JOBS (sob _JOBS_LOCK)
        │   ├─ asyncio.create_task(asyncio.to_thread(_run_download, ..., job))
        │   ├─ guarda referência forte em _BACKGROUND_TASKS (contrato de GC do asyncio)
        │   └─ add_done_callback(_BACKGROUND_TASKS.discard)
        │      add_done_callback(partial(_job_task_done, job=job))
        ▼
  _job_response(job, message)  ──►  resposta IMEDIATA:
        {job_id, kind, service, title_id, status:"running", phase, progress,
         completed_tracks, total_tracks, speed, output_files, started_at,
         finished_at, cancel_requested, message:"... monitor with get_download_job ..."}

  (em paralelo, na worker thread)
  _run_download ──► _sink (progresso vivo) e _finish (status/resultados)
                    atualizam o job sob _JOBS_LOCK:
                    running → completed | error | stopped
```

### 2.2 Componentes (todos em `mcp.py`)

| Componente | Papel |
|---|---|
| `DownloadJob` (+ campo `kind`) | O job rastreado: `kind` (`download`/`import`/…), `status`, `progress` (`JobProgress`), `params`, `result`, `cancel_requested`. `to_dict(full=)` serializa. |
| `_JOBS` + `_JOBS_LOCK` | Registro global de jobs e trava que protege estado tocado pela worker thread (progresso/resultados) e pela thread do event-loop (ferramentas de job). |
| `_new_job(service, title_id, params, kind="download")` | Cria um job `running` novo. |
| `_start_job(job, runner, *args)` | **Lançador genérico**: registra o job, dispara `runner(*args, job)` em worker thread via `asyncio.to_thread`, mantém referência forte da task e anexa o callback de lifecycle. Qualquer comando demorado pode reusar: criar job → `_start_job` → retornar `_job_response`. |
| `_job_task_done(task, job)` | Callback de lifecycle: se o runner vazou uma exceção (um `BaseException` que `_run_download` não captura), marca o job `error` com o texto da exceção; se a task foi cancelada, marca `stopped`. Falhas nunca somem em silêncio. |
| `_BACKGROUND_TASKS` | `set[asyncio.Task]` de referências fortes (o loop não coleta a task no meio da execução); entradas saem pelos próprios done-callbacks. |
| `_job_response(job, message)` | A resposta imediata das ferramentas que lançam: estado atual do job + dica de monitoramento. |
| `_run_download` (inalterado) | O runner: espelha o caminho `perform_download` da API; `_finish` grava status/resultados e `_sink` o progresso vivo, ambos sob `_JOBS_LOCK`. |

### 2.3 Thread-safety

- **Worker thread** (download): `_sink` → `apply_progress(job.progress, ...)` e `_finish` → `job.status/finished_at/result` — tudo sob `_JOBS_LOCK`.
- **Event-loop thread** (ferramentas): `list_download_jobs`, `get_download_job`, `cancel_download`, `_job_response` leem/serializam sob o mesmo `_JOBS_LOCK`.
- `_BACKGROUND_TASKS` só é tocado na thread do loop (add em `_start_job`, discard nos done-callbacks) — sem corrida.
- `cancel_download` continua igual: marca `cancel_requested` e ativa `RunCancel.pressed` / `DOWNLOAD_CANCELLED` (cancelamento process-global, como no CLI); o runner termina o job como `stopped`.

### 2.4 Extensibilidade

O padrão é reusável para outros comandos demorados: `_start_job` aceita **qualquer** runner `(*args, job) -> dict`; o campo `kind` nomeia o tipo de job (`download`, `import`, …) e as ferramentas de job (`list_download_jobs`, `get_download_job`, `cancel_download`) funcionam para qualquer `kind` sem mudança. Um novo comando demorado só precisa: `_new_job(...)` → `_start_job(job, seu_runner, ...)` → `return _job_response(job, "...")`.

## 3. Alterações feitas (só em `mcp.py`, exceto o script novo)

1. **Docstring do módulo**: descreve a execução async/job-based (comandos demorados retornam imediatamente; monitorar/cancelar pelas ferramentas de job).
2. **`DownloadJob`**: campo `kind: str = "download"`; `to_dict` expõe `kind`; docstring explica o registro genérico.
3. **`_new_job`**: parâmetro `kind="download"`.
4. **Novos**: `_BACKGROUND_TASKS`, `_job_task_done`, `_start_job`, `_job_response` (§2.2).
5. **`download_title`**: corpo trocado de `return await asyncio.to_thread(_run_download, ...)` para `_start_job(...)` + `return _job_response(...)`; docstring documenta o retorno imediato e o monitoramento.
6. **`import_export`**: mesmo tratamento, com `kind="import"`; docstring atualizada.
7. **`instructions` do servidor** e docstring de `list_download_jobs`: refletem o modelo async/job-based.
8. Imports: `Callable` de `collections.abc`, `partial` de `functools` (ruff/mypy/isort limpos).

Nada fora de `mcp.py` foi modificado (exceto o script de verificação novo `verify_mcp_async_jobs.py`, seguindo o precedente `verify_mcp_path.py`).

## 4. Verificação (evidência real)

### 4.1 Como testar

`verify_mcp_async_jobs.py` dirige o servidor **real** (`uv run unshackle mcp`, STDIO JSON-RPC 2.0, protocolo `2025-11-25`) com o client do próprio SDK MCP (`mcp.ClientSession` + `mcp.client.stdio.stdio_client`):

1. chama `download_title` e **medi o tempo** até a resposta (deve ser imediato);
2. chama `list_download_jobs` **durante** a execução (o servidor deve continuar responsivo);
3. faz polling de `get_download_job` até o job sair de `running`, registrando fase/progresso/faixas/arquivos;
4. confere o resultado final (arquivos, `error: null`) e roda **ffprobe** em cada arquivo de saída (vídeo + áudio presentes);
5. grava a evidência em `%TEMP%\opencode\mcp_async_jobs_evidence.json` e os logs do servidor em `mcp_async_jobs_stderr.log`.

Parâmetros do download de teste (configuração comprovada do `Services/ATVP/REPORT.md`):

| Campo | Valor |
|---|---|
| Serviço / título | `ATVP` / `umc.cmc.12l86ri6vfjlimw2m8b8dzszs` — *Snoopy in Space: The Search for Life* (2019), episódio único `S01E01` (`options.wanted`) |
| CDM | `mtc_mtc_atv_atv_sl3000_68de0d4e` (PlayReady SL3000 MTC, comprovado contra o fpsRequest da Apple) |
| Áudio | `a_lang: ["en-US", "pt-BR"]` (mesmo par do relatório ATVP) |
| Legendas | `s_lang: ["pt-BR", "en-US"]` — só estes dois idiomas (o padrão `s_lang: ["all"]` baixaria todas as faixas de legenda) |
| Saída | `downloads/mcp_async_jobs` |

### 4.2 Smoke (handshake + ferramentas, sem download)

Executado de verdade contra o servidor (`initialize` → `tools/list` → chamadas rápidas):

- `initialize` OK: servidor `unshackle`, protocolo `2025-11-25`; as 15 ferramentas listadas (incluindo `download_title`, `get_download_job`, `cancel_download`);
- `list_cdms` → 44 dispositivos, incluindo `device` e `mtc_mtc_atv_atv_sl3000_68de0d4e`;
- `list_download_jobs` (registro vazio) → `{count: 0, jobs: []}`;
- `get_download_job("deadbeef0000")` → erro correto: *"Unknown job 'deadbeef0000'; call list_download_jobs to see the jobs."*;
- schema de `download_title` confere os parâmetros (`service`, `title_id`, `cdm`, `options`, `output_dir`, …).

### 4.3 Máquina de jobs (unitário, sem rede)

`_new_job` / `_start_job` / `_job_response` / `_job_task_done` exercitados com runners falsos:

- runner feliz → job `completed` com o `result` correto; resposta imediata traz `job_id`, `status: "running"` e a dica `get_download_job`; job registrado em `_JOBS`; `kind` padrão `download`;
- runner que explode (`RuntimeError("boom")`) → done-callback marca o job `error` com `"RuntimeError: boom"` no `result.error`;
- `kind="import"` é carregado;
- **PASS** (reexecutado após a limpeza final `functools.partial`).

`ruff check`, `ruff format`, `isort` e `mypy` limpos no código final.

### 4.4 Download end-to-end (ATVP, job monitorado até o fim)

Execução real do `verify_mcp_async_jobs.py` contra o servidor `unshackle mcp` (STDIO), job **`ae28029e6ff3`**:

**1) Retorno imediato da ferramenta** (medição real, client MCP → servidor):

```
download_title returned in 0.044s: job_id=ae28029e6ff3 status=running
```

Resposta da chamada (excerto do JSON de evidência):

```json
{
 "seconds": 0.044,
 "job_id": "ae28029e6ff3",
 "kind": "download",
 "service": "ATVP",
 "title_id": "umc.cmc.12l86ri6vfjlimw2m8b8dzszs",
 "status": "running",
 "message": "Download of umc.cmc.12l86ri6vfjlimw2m8b8dzszs on ATVP started as a background job.
   Monitor it with get_download_job(job_id='ae28029e6ff3') or list_download_jobs(); stop it with
   cancel_download(job_id='ae28029e6ff3')."
}
```

Ou seja: **44 ms** para lançar o download (antes: a chamada só respondia quando o download inteiro terminava).

**2) Servidor responsivo durante a execução**: `list_download_jobs` logo após o lançamento → `1 job(s), our job seen=True` (o event-loop seguiu servindo ferramentas enquanto o job rodava na worker thread).

**3) Job monitorado até o fim** (polling `get_download_job` a cada 5 s; traço completo em `%TEMP%\opencode\mcp_async_jobs_evidence.json`):

| t (s) | phase | progress | tracks |
|---:|---|---:|---|
| 15 | `downloading video 2160p SDR` | 0.0 | 0/21 |
| 85 | `downloading audio en 2.0` | 85.8 | 1/21 |
| 110 | `downloading audio pt-BR 2.0` | 86.0 | 2/21 |
| 130–165 | `downloading subtitle pt-BR` → `downloading subtitle en` | 86.5→88.5 | 4→14/21 |
| 170–180 | `downloading subtitle pt` | 89.0→89.8 | 16→20/21 |
| 185 | `muxing` | 96.0 | 21/21 — arquivo de saída aparece em `output_files` |
| 190 | — | — | **status=`completed`** |

**4) Resultado final** (`get_download_job(full=True)`):

```
status=completed  files=1  error=None  skipped_subtitles=0
params: {"wanted": "S01E01", "a_lang": ["en-US", "pt-BR"], "s_lang": ["pt-BR", "en-US"],
         "cdm": "mtc_mtc_atv_atv_sl3000_68de0d4e", "output_dir": "downloads/mcp_async_jobs"}
files:  downloads\mcp_async_jobs\Snoopy in Space The Search for Life (2019)\S01\
        S01E01 - Mission 1 The Application.mkv   (layout Jellyfin série/estação ✓)
duração do job: finished_at - started_at = 186,16 s (~3 min para 1 episódio 2160p)
```

A seleção de legendas pedida (**só pt-BR e en-US**) valeu: `total_tracks=21` (1 vídeo + 2 áudios + 18 legendas webvtt nos idiomas pt-BR/en/pt, que o `LANGUAGE_RANGE` casa com `pt-BR`/`en-US`) — contra **249 faixas** nas execuções anteriores com o padrão `s_lang: ["all"]`. O `file_details` do próprio job (ffprobe+MediaInfo no servidor) bate com o ffprobe independente (§4.5): Matroska, 504,238 s, hevc 3840×2160, 2× aac 44,1 kHz estéreo (`en` + `pt-BR`), 18 legendas webvtt.

Obs.: duas execuções anteriores (interruptas pelo timeout do harness, não por falha do código) já tinham confirmado o mesmo retorno imediato — jobs `75334ddba7b9` e `782840ebbd77`, ambos `0,04 s` / `running`, com progresso visível (249 faixas, todas as legendas).

### 4.5 ffprobe do arquivo de saída

ffprobe independente (`-v error -print_format json -show_format -show_streams`, binário do `unshackle.core.binaries.FFProbe`) sobre o arquivo que o job produziu — **exit 0**:

| Campo | Valor medido |
|---|---|
| Arquivo | `downloads\mcp_async_jobs\Snoopy in Space The Search for Life (2019)\S01\S01E01 - Mission 1 The Application.mkv` |
| Tamanho | 1.267.372.860 bytes (~1,18 GiB) |
| Container | `matroska,webm` (Matroska/MKV) |
| Duração | 504,238 s (~8,4 min) — coerente com o episódio |
| Vídeo | **hevc 3840×2160** (4K), tag `en` |
| Áudio 1 | **aac 2.0 estéreo, 44,1 kHz**, `en` |
| Áudio 2 | **aac 2.0 estéreo, 44,1 kHz**, `pt-BR` |
| Legendas | 18× **webvtt** — `pt-BR` ×6, `en` ×6, `pt` ×6 (somente os idiomas pedidos) |

Verificação do script: `streams=['audio', 'subtitle', 'video'] video=True audio=True` → **PASS** (vídeo + áudio presentes, como exigido). Os `file_details` reportados pelo próprio job no `result` batem com esta medição independente (mesmo container, duração, resolução, codec e faixas).

## 5. Como usar (fluxo para agentes)

```
1. download_title(service="ATVP", title_id="umc.cmc....", cdm="mtc_mtc_atv_atv_sl3000_68de0d4e",
                  options={"wanted": "S01E01", "a_lang": ["en-US", "pt-BR"],
                           "s_lang": ["pt-BR", "en-US"]})   # só estas legendas (padrão: "all")
   → {job_id: "...", kind: "download", status: "running", message: "Monitor it with get_download_job(...)"}
     (retorna imediatamente; o download continua em segundo plano)

2. get_download_job(job_id="...")           # polling: phase, progress, completed_tracks/total_tracks,
   ou list_download_jobs(service="ATVP")    # status; com full=True, params + result final

3. cancel_download(job_id="...")            # opcional: pede cancelamento (job vira "stopped")

4. result final em get_download_job(full=True).result:
   {files: [...], file_details: [...], skipped_subtitles: [...], error: null}
```

`import_export(export_file=...)` segue o mesmo fluxo (job `kind: "import"`).