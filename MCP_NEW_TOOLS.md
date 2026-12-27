# Quatro ferramentas MCP novas — `unshackle mcp`

**Data:** 25/12/2026
**Arquivo principal alterado:** `unshackle/unshackle/commands/mcp.py`
**Arquivo auxiliar alterado:** `unshackle/unshackle/core/cdm/loader.py` (busca recursiva em `find_device`)
**Script de verificação novo:** `unshackle/verify_mcp_new_tools.py`
**Tipo:** mudança de implementação (novas ferramentas MCP) + verificação end-to-end contra o servidor MCP real.

---

## Veredito: ✅ APROVADO

Quatro ferramentas novas (mais o aprofundamento de `list_cdms`) foram implementadas em `mcp.py` e verificadas
com invocações reais contra o servidor: `list_tracks` (escadas de vídeo/áudio/legendas por título, com
`cdm` opcional), `list_cdms` (varredura recursiva de pastas + capacidades) com `parse_cdm` novo (análise de um
arquivo `.wvd`/`.prd`), `reload_services`/`clear_cache` (recarregar módulos de serviço sem reiniciar; limpar
caches) e `retry_job` (reexecutar um job com `skip_existing`). Evidência real em `%TEMP%\opencode\mcp_new_tools_evidence.json`. Detalhes abaixo.

---

## 1. `list_tracks(service, title_id, cdm=None, profile=None)`

### Assinatura

```python
async def list_tracks(service: str, title_id: str, cdm: str | None = None, profile: str | None = None) -> dict[str, Any]
```

### Comportamento

Espelha o `dl --list` da CLI (que lista todas as faixas de cada título antes da seleção de faixas), mas em
JSON estruturado:

- `validate_service(service)` — o mesmo validador dos handlers da API; `ToolError` se o serviço é desconhecido.
- `launch_served(LIST_TITLES, ...)` — o mesmo caminho do `list_titles` (serviço autenticado para listagem).
- `cdm` opcional: validado com `find_device(cdm)` (`ToolError` se desconhecido); quando informado, o
  dispositivo é carregado com `load_cdm(cdm, service_name=tag)` e atribuído ao serviço lançado
  (`service.ctx.obj.cdm` e `service.cdm`, quando existem) — a semântica do `dl --cdm`.
- Para cada título de `listed_titles(titles)`: `get_tracks(title)` + `serialize_tracks` (a mesma
  serialização que o servidor envia a um cliente remoto) + `serialize_title`.
- **Agregação (`_aggregate_tracks`)**: `serialize_tracks` pode trazer centenas de faixas por título em uma
  série (o ATVP lista cada rendição), e a lista plana estourou a moldura de mensagem MCP de 16 MiB
  (evidência: payload de 16,5 MB medido no título de teste). A ferramenta agrega em escadas:
  - `video`: `{height, codec, count}` por degrau (ordenado por altura desc);
  - `audio`: `{codec, language, count}` por combinação;
  - `subtitles`: `{codec, language, count}` por combinação;
  - `counts`: totais brutos por tipo, para nada ser descartado em silêncio.

### Resposta

```json
{
  "service": "ATVP",
  "title_id": "…",
  "count": 24,
  "titles": [
    {
      "title": { "id": "…", "name": "…", "type": "…", "year": 2019, … },
      "tracks": {
        "video": [ { "height": 2160, "codec": "HEVC", "count": 40 }, … ],
        "audio": [ { "codec": "aac", "language": "en", "count": 3 }, … ],
        "subtitles": [ { "codec": "WebVTT", "language": "pt-BR", "count": 1 }, … ],
        "counts": { "video": 312, "audio": 720, "subtitles": 315 }
      }
    }
  ]
}
```

### Evidência

Invocações reais contra o servidor (`verify_mcp_new_tools.py`, evidência em `%TEMP%\opencode\mcp_new_tools_evidence.json`):

- **Chamada real** — `list_tracks(service="ATVP", title_id="umc.cmc.12l86ri6vfjlimw2m8b8dzszs")`
  (*Snoopy in Space: The Search for Life*, 2019): **24 títulos em 54,0 s**, payload de
  **142.038 bytes (1% da moldura de 16 MiB)**. Sem a agregação, o mesmo título media **16,5 MB**
  (script local que replica a ferramenta: 24 títulos × ~1.300 faixas), estourando a moldura MCP — a
  agregação é a correção motivada por essa medição.
- **Escadas reais** — primeiro título, *"Mission 1: The Application"* (episode, 2019),
  `counts: {video: 312, audio: 720, subtitles: 315}`:
  - `video`: `{2160, HEVC}×36`, `{1080, AVC}×24`, `{1080, HEVC}×66`, `{720, AVC}×6`, `{720, HEVC}×30`, `{576, AVC}×6`…;
  - `audio`: `{AAC, en}×24`, `{AC3, en}×6`, `{AAC, ar}×24`, `{AC3, ar}×6`…;
  - `subtitles`: `{WebVTT, ar}×9`, `{WebVTT, bg}×6`, `{WebVTT, cmn-Hans}×6`, `{WebVTT, cmn-Hant}×9`….
- **Caminho `cdm`** — `list_tracks(..., cdm="mtc_mtc_atv_atv_sl3000_68de0d4e")` → os mesmos 24 títulos.
- **Erro** — `cdm="no_such_device_xyz"` → `ToolError`: *"Unknown CDM device 'no_such_device_xyz'; call
  list_cdms to see the devices."*

---

## 2. `list_cdms()` (aprofudada) + `parse_cdm(path)` (nova)

### Assinaturas

```python
def list_cdms() -> dict[str, Any]
def parse_cdm(path: str) -> dict[str, Any]
```

### Comportamento

- **`list_cdms`**: varre `config.directories.wvds` e `config.directories.prds` **recursivamente**
  (`rglob`, antes só `iterdir()` na raiz), coleta também os nomes do `config.cdm`, dos `remote_cdm` e dos
  registros `--cdm-file` (`EXTRA_DEVICES`), e para cada dispositivo chama `find_device(name)` +
  `_parse_cdm_file(source)` para enriquecer com capacidades: `system`, `security_level`, `hdcp_level`,
  `system_id`, `device_model`, `device_type`, `flags`, `has_private_key`, `has_client_id`, `has_vmp`.
- **`parse_cdm`**: analisa **um** arquivo `.wvd`/`.prd`, espelhando `unshackle wvd parse`:
  - `.wvd` → `pywidevine.device.Device.load`: nível de segurança (`L1`/`L2`/`L3`), `system_id`, modelo
    (`client_info.model_name`), nível HDCP (`ClientCapabilities.HdcpVersion.Name(max_hdcp_version)`),
    tipo do dispositivo, flags, chave privada, client id, VMP;
  - `.prd` → `pyplayready.device.Device.load`: nível (`SL150`/`SL2000`/`SL3000`), modelo
    (`group_certificate.get_name()`); um `.prd` não carrega system id HDCP Widevine, então esses campos
    vêm `null` (documentado no docstring);
  - arquivo inexistente ou extensão errada → `ToolError`.
- **`loader.find_device`** (auxiliar): a busca por nome agora também procura em subpastas das pastas de
  dispositivos (`rglob` por `.prd`/`.wvd`), para que um CDM em subpasta seja usável por
  `download_title`/`list_tracks`, não apenas listado. Arquivos na raiz continuam tendo precedência.

### Evidência

Invocações reais (`verify_mcp_new_tools.py`):

- **Varredura recursiva** — o script copiara `device.wvd` para uma subpasta nova
  (`WVDs\mcp_verify_subfolder\ladder_probe.wvd`); `list_cdms` → **32 dispositivos**, incluindo o probe com
  capacidades completas: `{name: "ladder_probe", sources: ["folder"], system: "widevine",
  security_level: "L3", system_id: "22596", device_model: "sdk_gphone64_x86_64", hdcp_level: "HDCP_NONE",
  device_type: "ANDROID"}` — prova que `find_device` acha CDM em subpasta (a mudança no `loader.py`). O
  probe foi removido depois.
- **`parse_cdm` em arquivo real (.wvd)** — `nintendo_switch_oled_16.0.1@001_cebb2661_8158_l3.wvd` →
  `{system: "widevine", security_level: "L3", system_id: "8158", device_model: "Switch OLED",
  hdcp_level: "HDCP_NONE", device_type: "ANDROID"}` — confere com sonda independente via pywidevine
  (`Device.load` → type/sec/sysid e `client_info.model_name`).
- **`parse_cdm` em arquivo real (.prd)** — `mtc_mtc_atv_atv_sl3000_68de0d4e.prd` →
  `{system: "playready", security_level: "SL3000", device_model: "MTC MTC_ATV ATV"}` — confere com sonda
  independente via pyplayready.
- **Erros** — arquivo inexistente → `ToolError` *"CDM file not found: …"*; extensão errada (`.txt`) →
  `ToolError` *"Unsupported CDM file '.txt'; expected .wvd (Widevine) or .prd (PlayReady)."*

---

## 3. `reload_services(tags=None)` + `clear_cache()`

### Assinaturas

```python
def reload_services(tags: list[str] | None = None) -> dict[str, Any]
def clear_cache() -> dict[str, Any]
```

### Comportamento

- **`reload_services`**: reimporta os módulos de serviço para que edições em `Services/<TAG>/__init__.py`
  tenham efeito **sem reiniciar o servidor**. Usa o caminho existente do core
  (`unshackle.core.services.reload_services`: invalidação de `sys.modules` + reimport +
  `register_service_binaries`), então o próximo `list_titles`/`download_title` roda o código novo.
  Sem `tags`, recarrega todos os serviços descobertos (`Services.get_tags()`); com `tags`, só aqueles.
  Retorna `{reloaded, requested, load_errors}` — erros de importação são reportados, não lançados
  (o core mantém o módulo antigo rodando em caso de falha).
- **`clear_cache`**: espelha o clear-cache da API: esvazia o diretório de cache
  (`clear_directory(config.directories.cache)` do `unshackle.commands.env`), preservando o arquivo de
  conclusões e os diretórios de tarefas de downloads em execução; retorna `{cleared, cache_dir,
  files_removed, freed_bytes}`. Os módulos de serviço permanecem carregados — para reimportá-los,
  use `reload_services`.

### Evidência

Invocações reais (`verify_mcp_new_tools.py`):

- **Recarga após edição trivial** — o script acrescentou `# mcp verify: trivial reload probe` ao fim de
  `Services/PRMT/__init__.py`; `reload_services(["PRMT"])` → `{reloaded: ["PRMT"], requested: ["PRMT"],
  load_errors: []}`. O arquivo foi restaurado e recarregado em seguida (try/finally), deixando o servidor
  no estado original.
- **Todos os serviços** — `reload_services()` (sem `tags`) → 8 tags recarregadas (ATVP, DSNP, EXAMPLE,
  HMAX, ITUNES, MUSIC_EXAMPLE, NFLX, PRMT), `load_errors: []`.
- **`clear_cache`** → `{cleared: true, cache_dir: "…\unshackle\unshackle\cache", files_removed: 65,
  freed_bytes: 8183842}` — 65 arquivos, ~8,2 MB liberados; o arquivo de conclusões e os diretórios de
  tarefas de downloads em execução são preservados pelo `clear_directory` (a verificação em `env.py`:
  entradas `task_*` não obsoletas e o archive no cache root são puladas).

---

## 4. `retry_job(job_id)`

### Assinatura

```python
async def retry_job(job_id: str) -> dict[str, Any]
```

### Comportamento

Reexecuta um job de download com os parâmetros armazenados dele, retomando com semântica
`skip_existing`:

- `ToolError` se o job é desconhecido;
- reusa a máquina de jobs existente (`_JOBS`/`_JOBS_LOCK`, `_new_job`, `_start_job`, `_run_download`):
  um job novo é registrado com os parâmetros do job original (`skip_existing=True`, para que arquivos
  já baixados numa execução anterior sejam pulados em vez de rebuscados) e o download roda como job
  em segundo plano;
- retorna `_job_response` (job_id novo, `status: running`, dica de monitoramento com
  `get_download_job`/`cancel_download`).

### Evidência

Invocações reais (`verify_mcp_new_tools.py`):

- **Erro** — `retry_job("does_not_exist_123")` → `ToolError`: *"Unknown job 'does_not_exist_123'; call
  list_download_jobs to see the jobs."*
- **Download real → retry** — `download_title(ATVP, umc.cmc.12l86ri6vfjlimw2m8b8dzszs,
  cdm=mtc_mtc_atv_atv_sl3000_68de0d4e, options={wanted: "S01E01", a_lang: ["en"], s_lang: ["en"],
  quality: 720})` → job `5ec8ad98a284` (`running`); polling até `completed` (8/8 faixas; fases:
  *downloading video 720p SDR* → *audio en 2.0* → *subtitle en* → *muxing*), arquivo
  `downloads\mcp_new_tools\Snoopy in Space The Search for Life (2019)\S01\S01E01 - Mission 1 The
  Application.mkv`.
- **`retry_job("5ec8ad98a284")`** → job novo `0ff0155eb287`, `status: running`, mensagem citando
  `skip_existing`; `get_download_job("0ff0155eb287").params` →
  `{wanted: "S01E01", a_lang: ["en"], s_lang: ["en"], quality: 720, cdm: "mtc_mtc_atv_atv_sl3000_68de0d4e",
  output_dir: "downloads/mcp_new_tools", skip_existing: true}` — os parâmetros originais + `skip_existing`.
- **Retry até o fim** — o job novo foi acompanhado até `completed`, escrevendo o mesmo arquivo de saída
  (semântica `skip_existing`: o que a execução anterior já baixou é reaproveitado).

---

## 5. Alterações feitas

1. **`unshackle/unshackle/commands/mcp.py`** (arquivo principal):
   - `_parse_cdm_file(path)` — capacidades reais de um arquivo `.wvd`/`.prd` (pywidevine/pyplayready);
   - `_aggregate_tracks(lists)` — escadas de vídeo/áudio/legendas + `counts` a partir de `serialize_tracks`;
   - `list_tracks` — nova ferramenta (seção 1);
   - `list_cdms` — aprofundada: varredura recursiva + capacidades por dispositivo (seção 2);
   - `parse_cdm` — nova ferramenta (seção 2);
   - `reload_services` / `clear_cache` — novas ferramentas (seção 3);
   - `retry_job` — nova ferramenta (seção 4);
   - docstring do módulo + `instructions` do servidor: mencionam as novas ferramentas.
2. **`unshackle/unshackle/core/cdm/loader.py`** (auxiliar, mínimo): `find_device` procura também em
   subpastas das pastas de dispositivos (raiz tem precedência).
3. **`unshackle/verify_mcp_new_tools.py`** (novo): verificação end-to-end contra o servidor real,
   seguindo o precedente `verify_mcp_async_jobs.py`.

Nenhum arquivo de `core/tracks/tracks.py` ou `core/manifests/hls.py` foi tocado (outro agente os edita
para a correção ATVP).

## 6. Como verificar

```
cd unshackle
uv run python verify_mcp_new_tools.py
```

O script dirige o servidor **real** (`uv run unshackle mcp`, STDIO JSON-RPC) com o client do SDK MCP:
coloca um dispositivo em subpasta e confere que `list_cdms` o encontra; analisa um `.wvd` e um `.prd`
reais (e os caminhos de erro); chama `list_tracks` num título ATVP (medi o tamanho do payload contra a
moldura de 16 MiB; caminho com `cdm` e erro de CDM desconhecido); edita trivialmente um serviço e
recarrega; limpa o cache; e executa um download real → `retry_job` → confere o job novo com
`skip_existing`. A evidência vai para `%TEMP%\opencode\mcp_new_tools_evidence.json`.
