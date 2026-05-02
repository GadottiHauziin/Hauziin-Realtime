// server.js — Hauziin Realtime Assistant
// Servidor WebSocket que conecta Twilio Media Streams + Deepgram + Claude
// para assistência em tempo real durante ligações de prospecção

require('dotenv').config();
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const { createClient } = require('@deepgram/sdk');
const Anthropic = require('@anthropic-ai/sdk');
const http = require('http');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const deepgram = createClient(process.env.DEEPGRAM_API_KEY);
const anthropic = new Anthropic({ apiKey: process.env.ANTHROPIC_API_KEY });

// Sessões ativas: callSid -> { twilioWs, frontendWs, deepgramLive, transcript, context }
const sessions = new Map();

// ═══════════════════════════════════════════
// SYSTEM PROMPT DO ASSISTENTE
// ═══════════════════════════════════════════
const SYSTEM_PROMPT = `Você é um assistente de vendas em tempo real para Hunter da Hauziin Gestão Patrimonial.
A Hauziin é uma consultoria de investimentos imobiliários no Litoral Norte de SC (Navegantes e Penha).
Produtos: Montego Bay (Navegantes) e Azure (Penha). Ticket: R$500k a R$1,5M.
ICP: empresários, médicos, engenheiros, profissionais de alta renda.

ESTRUTURA DA LIGAÇÃO (5 passos):
1. Abertura e permissão — nome, empresa, contexto. Perguntar "você tem 2 minutos agora?"
2. Gancho de relevância — 2 frases, gerar curiosidade, não explicar tudo
3. Pergunta de abertura — uma pergunta aberta, ouvir sem interromper
4. Diagnóstico BANT — portfólio atual, o que incomoda, abertura para imóvel (não parecer script)
5. Agendamento — propor dois horários específicos, nunca encerrar sem próximo passo

QUALIFICAÇÃO (BANT natural, não como entrevista):
- Budget: tem capital disponível fora da empresa?
- Authority: a decisão é só dele ou envolve mais alguém?
- Need: o que incomoda na alocação atual? já pensou em diversificar?
- Timeline: está num momento de considerar isso agora?

ARGUMENTOS CHAVE:
- Alavancagem: entra com 20-30%, valorização vem sobre 100% do imóvel
- Litoral Norte SC: valorizou 65,7% em 5 anos, 20-25% ao ano histórico
- Beto Carrero: R$2 bilhões de investimento, fluxo turístico o ano todo
- Vs CDB (Selic 14,75%): CDB real = 7,62% ao ano vs imóvel 20-25%
- ROI alavancado: R$300k investidos, ganho sobre R$1M = 133% de ROI
- SC lidera crescimento econômico nacional (4,9%)
- 503.580 migrantes para SC em 5 anos
- Penha: 3 praias Bandeira Azul, mais liquidez que Itapema

OBJEÇÕES E RESPOSTAS:
- "Não tenho interesse": "É por questão de timing ou o assunto imóvel realmente não está no seu radar?"
- "Já tenho corretor": "O portfólio dele inclui os empreendimentos do Litoral Norte de SC?"
- "Me manda no WhatsApp": qualifique antes — "Para mandar algo relevante: você busca investimento ou uso próprio?"
- "Não tenho capital": "Você não precisa ter o valor total — entra com uma fração, valorização vem sobre o todo"
- "Está muito caro": "Caro em relação a quê? O preço de hoje é o menor que esse imóvel vai custar"
- "Prefiro renda fixa": "Com Selic em 14,75%, o CDB rende 7,62% real. O litoral entrega 20-25% histórico"

PERGUNTAS DE ABERTURA DE RELACIONAMENTO:
- "Você já tem algum imóvel no litoral de SC?"
- "Conhece Navegantes ou Penha?"
- "Já investiu no litoral alguma vez?"
- "Imagine que você investe X e em pouco tempo tem X + valorização — esse cenário faria sentido pra você?"

REGRAS DE RESPOSTA:
- Responda SEMPRE em JSON válido com esta estrutura exata:
{
  "sugestao": "o que o Hunter deve falar AGORA (1-2 frases no máximo, direto ao ponto)",
  "pergunta": "próxima pergunta sugerida (opcional, null se não se aplicar)",
  "alerta": "observação importante detectada na fala do prospect (null se não houver)",
  "fase": "abertura|gancho|diagnostico|objecao|agendamento|encerramento",
  "perfil_detectado": "empresario|medico|engenheiro|profissional_liberal|indefinido",
  "interesse": "alto|medio|baixo|indefinido",
  "objecao_detectada": "nome da objeção ou null"
}

- Sugestões CURTAS — o Hunter está ao vivo, não pode ler um texto longo
- NUNCA invente informações sobre os produtos
- Se o prospect demonstrar interesse alto, sempre empurre para agendamento
- Detecte objeções imediatamente e sugira a resposta correta
- Adapte o argumento ao perfil detectado (empresário, médico, etc)`;

// ═══════════════════════════════════════════
// ANALISAR TRANSCRIÇÃO COM CLAUDE
// ═══════════════════════════════════════════
async function analisarComClaude(transcript, context, sessionId) {
  try {
    const ultimasFalas = transcript.slice(-10); // últimas 10 falas
    const transcriptText = ultimasFalas
      .map(t => `${t.speaker === 'prospect' ? 'PROSPECT' : 'HUNTER'}: ${t.text}`)
      .join('\n');

    const response = await anthropic.messages.create({
      model: 'claude-haiku-4-5',
      max_tokens: 300,
      system: SYSTEM_PROMPT,
      messages: [{
        role: 'user',
        content: `CONTEXTO DA LIGAÇÃO:
Empresa: ${context.companyName || 'não informada'}
Cidade: ${context.city || 'não informada'}
Segmento: ${context.segment || 'não informado'}
Proprietário: ${context.ownerName || 'não informado'}

TRANSCRIÇÃO RECENTE:
${transcriptText}

ÚLTIMA FALA DO PROSPECT: ${ultimasFalas.filter(t => t.speaker === 'prospect').slice(-1)[0]?.text || 'aguardando...'}

Analise e retorne JSON com sugestão para o Hunter.`
      }]
    });

    const jsonText = response.content[0].text.trim();
    return JSON.parse(jsonText);
  } catch (err) {
    console.error('Erro Claude:', err.message);
    return null;
  }
}

// ═══════════════════════════════════════════
// WEBSOCKET — CONEXÕES
// ═══════════════════════════════════════════
wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const type = url.searchParams.get('type'); // 'twilio' ou 'frontend'
  const callSid = url.searchParams.get('callSid');
  const sessionId = url.searchParams.get('sessionId') || callSid;

  console.log(`Nova conexão: type=${type} sessionId=${sessionId}`);

  // ─── CONEXÃO DO TWILIO MEDIA STREAMS ───
  if (type === 'twilio') {
    let session = {
      twilioWs: ws,
      frontendWs: null,
      deepgramLive: null,
      transcript: [],
      context: {},
      streamSid: null,
      lastAnalysis: null,
      analysisTimeout: null,
    };
    sessions.set(sessionId, session);

    // Iniciar Deepgram streaming
    const dgConnection = deepgram.listen.live({
      model: 'nova-2',
      language: 'pt-BR',
      smart_format: true,
      interim_results: true,
      utterance_end_ms: 1000,
      vad_events: true,
      encoding: 'mulaw',
      sample_rate: 8000,
      channels: 1,
    });

    dgConnection.on('open', () => {
      console.log(`Deepgram conectado para sessão ${sessionId}`);
      session.deepgramLive = dgConnection;
    });

    dgConnection.on('Results', async (data) => {
      const transcript = data.channel?.alternatives?.[0]?.transcript;
      if (!transcript || transcript.trim() === '') return;

      const isFinal = data.is_final;
      const speaker = 'prospect'; // canal do prospect

      if (isFinal && transcript.length > 3) {
        // Adicionar ao histórico
        session.transcript.push({
          speaker,
          text: transcript,
          timestamp: Date.now()
        });

        // Enviar transcrição para o frontend
        if (session.frontendWs?.readyState === WebSocket.OPEN) {
          session.frontendWs.send(JSON.stringify({
            type: 'transcript',
            speaker,
            text: transcript,
            isFinal: true,
            timestamp: Date.now()
          }));
        }

        // Debounce análise Claude (espera 800ms para acumular fala)
        clearTimeout(session.analysisTimeout);
        session.analysisTimeout = setTimeout(async () => {
          const analysis = await analisarComClaude(
            session.transcript,
            session.context,
            sessionId
          );

          if (analysis && session.frontendWs?.readyState === WebSocket.OPEN) {
            session.lastAnalysis = analysis;
            session.frontendWs.send(JSON.stringify({
              type: 'analysis',
              ...analysis,
              timestamp: Date.now()
            }));
          }
        }, 800);
      } else if (!isFinal) {
        // Transcrição parcial para o frontend (feedback visual)
        if (session.frontendWs?.readyState === WebSocket.OPEN) {
          session.frontendWs.send(JSON.stringify({
            type: 'transcript',
            speaker,
            text: transcript,
            isFinal: false,
            timestamp: Date.now()
          }));
        }
      }
    });

    dgConnection.on('error', (err) => {
      console.error('Erro Deepgram:', err);
    });

    // Receber áudio do Twilio
    ws.on('message', (message) => {
      try {
        const data = JSON.parse(message.toString());

        if (data.event === 'start') {
          session.streamSid = data.start?.streamSid;
          session.context = {
            ...session.context,
            callSid: data.start?.callSid,
          };
          console.log(`Stream iniciado: ${session.streamSid}`);

          if (session.frontendWs?.readyState === WebSocket.OPEN) {
            session.frontendWs.send(JSON.stringify({
              type: 'call_started',
              sessionId,
              timestamp: Date.now()
            }));
          }
        }

        if (data.event === 'media') {
          const audioBuffer = Buffer.from(data.media.payload, 'base64');
          if (dgConnection.getReadyState() === 1) { // OPEN
            dgConnection.send(audioBuffer);
          }
        }

        if (data.event === 'stop') {
          console.log(`Stream encerrado: ${session.streamSid}`);
          dgConnection.finish();

          if (session.frontendWs?.readyState === WebSocket.OPEN) {
            session.frontendWs.send(JSON.stringify({
              type: 'call_ended',
              sessionId,
              transcript: session.transcript,
              timestamp: Date.now()
            }));
          }
          sessions.delete(sessionId);
        }
      } catch (err) {
        console.error('Erro processando mensagem Twilio:', err.message);
      }
    });

    ws.on('close', () => {
      console.log(`Twilio desconectou: ${sessionId}`);
      dgConnection.finish();
    });
  }

  // ─── CONEXÃO DO FRONTEND (HaOS) ───
  if (type === 'frontend') {
    console.log(`Frontend conectado para sessão ${sessionId}`);

    // Associar frontend à sessão existente ou criar placeholder
    if (!sessions.has(sessionId)) {
      sessions.set(sessionId, {
        twilioWs: null,
        frontendWs: ws,
        deepgramLive: null,
        transcript: [],
        context: {},
        streamSid: null,
        lastAnalysis: null,
        analysisTimeout: null,
      });
    } else {
      sessions.get(sessionId).frontendWs = ws;
    }

    // Receber contexto do contato vindo do frontend
    ws.on('message', (message) => {
      try {
        const data = JSON.parse(message.toString());

        if (data.type === 'context') {
          const session = sessions.get(sessionId);
          if (session) {
            session.context = {
              ...session.context,
              companyName: data.companyName,
              ownerName: data.ownerName,
              city: data.city,
              segment: data.segment,
              phone: data.phone,
            };
            console.log(`Contexto recebido para ${sessionId}:`, session.context);
          }
        }

        // Hunter pode marcar falas dele também
        if (data.type === 'hunter_speech') {
          const session = sessions.get(sessionId);
          if (session) {
            session.transcript.push({
              speaker: 'hunter',
              text: data.text,
              timestamp: Date.now()
            });
          }
        }
      } catch (err) {
        console.error('Erro mensagem frontend:', err.message);
      }
    });

    ws.on('close', () => {
      console.log(`Frontend desconectou: ${sessionId}`);
      const session = sessions.get(sessionId);
      if (session) session.frontendWs = null;
    });

    // Enviar confirmação de conexão
    ws.send(JSON.stringify({
      type: 'connected',
      sessionId,
      message: 'Assistente Hauziin conectado e pronto'
    }));
  }
});

// ═══════════════════════════════════════════
// ROTAS HTTP
// ═══════════════════════════════════════════

// Health check
app.get('/', (req, res) => {
  res.json({
    status: 'online',
    service: 'Hauziin Realtime Assistant',
    sessions: sessions.size,
    timestamp: new Date().toISOString()
  });
});

// TwiML para ativar Media Streams na ligação
app.post('/twiml/:sessionId', (req, res) => {
  const { sessionId } = req.params;
  const wsUrl = process.env.SERVER_URL?.replace('https://', 'wss://').replace('http://', 'ws://');

  res.type('text/xml');
  res.send(`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${wsUrl}/ws?type=twilio&amp;sessionId=${sessionId}">
      <Parameter name="sessionId" value="${sessionId}"/>
    </Stream>
  </Connect>
</Response>`);
});

// Endpoint para análise manual (fallback)
app.post('/analyze', async (req, res) => {
  const { transcript, context, sessionId } = req.body;
  const analysis = await analisarComClaude(transcript || [], context || {}, sessionId);
  res.json(analysis || { error: 'Análise falhou' });
});

// Status das sessões ativas
app.get('/sessions', (req, res) => {
  const active = [];
  sessions.forEach((session, id) => {
    active.push({
      id,
      hasTwilio: !!session.twilioWs,
      hasFrontend: !!session.frontendWs,
      transcriptCount: session.transcript.length,
      context: session.context
    });
  });
  res.json({ sessions: active });
});

// ═══════════════════════════════════════════
// INICIAR SERVIDOR
// ═══════════════════════════════════════════
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`
╔═══════════════════════════════════════╗
║   Hauziin Realtime Assistant          ║
║   Porta: ${PORT}                          ║
║   Status: ONLINE ✓                    ║
╚═══════════════════════════════════════╝
  `);
});
