# YouTube Hidden Code Watcher

Rust MVP para monitorar canais do YouTube, detectar códigos visuais em vídeos e enviar alertas para Discord. O foco é operação contínua em Linux com componentes simples de manter: SQLite, `ffmpeg`, OCR local embutido e webhook do Discord.

## Arquitetura

- Orquestrador principal em Rust com `tokio`.
- Ingestão desacoplada por trait, com implementação inicial via feed de uploads do YouTube.
- Resolução do asset de vídeo com resolver híbrido:
  - `yt-dlp` local ao projeto, baixado pelo próprio CLI
  - fallback em Rust via `rusty_ytdl`
- Seleção de frames via `ffmpeg` CLI em duas fases:
  - amostragem econômica por FPS
  - rechecagem densa em janelas suspeitas
- OCR local via `ocrs`, com modelos salvos no próprio diretório do projeto.
- Persistência e fila simples em SQLite.
- Deduplicação por `video_id + normalized_code + time_bucket`.
- Entrega desacoplada por `notifications` + job `send_notification`.

## Estrutura

- `src/app.rs`: bootstrap, CLI runtime e loop do serviço.
- `src/config.rs`: config por arquivo e env.
- `src/domain/`: modelos, traits e validação de códigos.
- `src/adapters/storage.rs`: SQLite, migrations e fila persistida.
- `src/adapters/youtube.rs`: descoberta incremental via feed Atom.
- `src/adapters/video.rs`: resolver híbrido de vídeo, `ffprobe` e `ffmpeg`.
- `src/adapters/tools.rs`: gestão de ferramentas locais do projeto, como `yt-dlp`.
- `src/adapters/ocr.rs`: OCR local com `ocrs`.
- `src/adapters/discord.rs`: webhook do Discord.
- `src/use_cases/`: ingestão, processamento de vídeo, jobs e notificação.
- `migrations/`: schema inicial do banco.

## Dependências de sistema

- `ffmpeg`
- `ffprobe`
- toolchain Rust recente

Nenhuma instalação global adicional é necessária para downloader de vídeo ou OCR. Os modelos de OCR ficam locais no projeto.

Para downloads de vídeo mais confiáveis por URL direta, o projeto mantém um `yt-dlp` local em `tools/bin/yt-dlp`.
Se existir um `cookies.txt` na raiz do repositório, ele é usado automaticamente pelo `yt-dlp`.

## Configuração

O projeto lê:

1. `config/default.toml`
2. `config/local.toml` se existir
3. variáveis de ambiente com prefixo `YTHCW__`

Exemplos úteis:

```bash
export YTHCW_DATABASE__PATH=data/yt_hidden_code_watcher.db
export YTHCW_DISCORD__ENABLED=true
export YTHCW_DISCORD__WEBHOOK_URL="https://discord.com/api/webhooks/..."
export YTHCW_LOGGING__LEVEL=info
```

Adicione seus canais em `config/local.toml`:

```toml
[[channels]]
label = "Canal A"
channel_id = "UCxxxxxxxxxxxxxxxxxxxxxx"
poll_interval_seconds = 300
active = true
```

Baixe os modelos locais de OCR uma vez:

```bash
cargo run -- models fetch
```

Baixe o `yt-dlp` local do projeto uma vez:

```bash
cargo run -- tools fetch
```

Se o YouTube exigir sessão autenticada, coloque seu arquivo `cookies.txt` na raiz do projeto
ou ajuste `tools.ytdlp_cookies_path`.

## Fluxo do MVP

1. Carrega config e aplica migrations.
2. Sincroniza canais monitorados no SQLite.
3. Busca vídeos novos no feed do YouTube.
4. Registra vídeos e enfileira `process_video`.
5. Baixa o vídeo via `yt-dlp` local quando disponível, com fallback em Rust.
6. Extrai frames econômicos com `ffmpeg`.
7. Roda OCR local com `ocrs`.
8. Valida, normaliza, scoreia e deduplica códigos.
9. Cria `notifications` e enfileira `send_notification`.
10. Envia alerta para o Discord e marca status final.

## Comandos

```bash
cargo run -- db migrate
cargo run -- models fetch
cargo run -- tools fetch
cargo run -- doctor
cargo run -- ingest once
cargo run -- jobs run-pending
cargo run -- service run
cargo run -- video process 123
cargo run -- video process-url "https://www.youtube.com/watch?v=jtKZyGsWsUI"
cargo run -- video status 123
cargo run -- video status-url "https://www.youtube.com/watch?v=jtKZyGsWsUI"
```

Para processar uma URL direta sem depender de canais cadastrados:

```bash
cargo run -- tools fetch
cargo run -- models fetch
cargo run -- doctor
cargo run -- video process-url "https://www.youtube.com/watch?v=jtKZyGsWsUI"
cargo run -- video status-url "https://www.youtube.com/watch?v=jtKZyGsWsUI"
```

`video process` e `video process-url` agora imprimem um resumo final do estado do vídeo. Quando o processamento completar sem encontrar código, a saída inclui `result: no codes detected`. Em caso de falha, o estado passa para `failed` no SQLite e pode ser consultado por `video status` ou `video status-url`.

## Verificação local

```bash
cargo fmt
cargo check
cargo test
```

## Rodando como serviço

O binário foi pensado para `systemd`. Exemplo de `ExecStart`:

```ini
ExecStart=/opt/yt-hidden-code-watcher/yt-hidden-code-watcher service run
Restart=always
RestartSec=10
WorkingDirectory=/opt/yt-hidden-code-watcher
EnvironmentFile=/etc/yt-hidden-code-watcher.env
```

## Limitações atuais

- A descoberta usa feed público de uploads; não cobre todos os cenários do ecossistema do YouTube.
- O resolver do vídeo ainda baixa o asset inteiro; o MVP não faz cache persistente nem streaming parcial.
- Mesmo sem API oficial do YouTube, o downloader ainda depende do comportamento dos endpoints web do YouTube, que podem mudar.
- Em alguns cenários, versões recentes do `yt-dlp` podem exigir um runtime JS local configurado em `tools.ytdlp_js_runtime`, por exemplo `deno:tools/bin/deno`.
- O OCR é local e já usa variantes por região do frame, mas ainda não faz um pré-processamento visual mais sofisticado.
- A heurística complementar de frames relevantes usa mudança de cena; não há análise visual mais sofisticada.
- A fila em SQLite é adequada para single-node/MVP, não para alto throughput distribuído.
- O webhook do Discord não respeita `Retry-After` explicitamente; o backoff atual é controlado pelo scheduler local.
- O comando `video process` executa imediatamente; reprocessamento via fila ainda é mais simples pelo job persistido original.
