# Hauziin Realtime Assistant

Servidor WebSocket para assistência de ligação em tempo real.
Conecta Twilio Media Streams + Deepgram + Claude para sugerir
argumentos ao Hunter durante a ligação com o prospect.

## Stack
- Node.js + Express + WebSocket (ws)
- Deepgram SDK (transcrição em tempo real)
- Anthropic SDK (sugestões via Claude)
- Twilio Media Streams (captura de áudio)

## Deploy no Render.com

1. Criar novo Web Service
2. Conectar este repositório
3. Configurar variáveis de ambiente:
   - DEEPGRAM_API_KEY
   - ANTHROPIC_API_KEY
   - SERVER_URL (URL gerada pelo Render)
4. Build Command: npm install
5. Start Command: node server.js

## Variáveis de Ambiente

| Variável | Descrição |
|---|---|
| DEEPGRAM_API_KEY | Chave da API Deepgram |
| ANTHROPIC_API_KEY | Chave da API Anthropic (Claude) |
| SERVER_URL | URL pública do servidor no Render |
| PORT | Porta (definida automaticamente pelo Render) |

## Endpoints

- `GET /` — Health check
- `POST /twiml/:sessionId` — TwiML para Twilio Media Streams
- `GET /sessions` — Sessões ativas
- `WS /?type=twilio&sessionId=X` — Conexão Twilio
- `WS /?type=frontend&sessionId=X` — Conexão HaOS

## Fluxo

```
Hunter inicia ligação no HaOS
        ↓
HaOS conecta WebSocket ao servidor (type=frontend)
        ↓
Twilio conecta Media Streams (type=twilio)
        ↓
Áudio do prospect → Deepgram → transcrição em tempo real
        ↓
Claude analisa e gera sugestões
        ↓
HaOS exibe sugestões ao lado do discador
```
