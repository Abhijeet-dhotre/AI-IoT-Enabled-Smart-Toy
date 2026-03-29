# 🧸 AI-IoT Smart Toy — Master Plan v3.0 (Production-Grade)

> **Goal**: Build a fully-local, real-time, streaming voice AI companion toy for children. The system must be **fast** (streaming-based), **human-like** (context-aware with memory), **configurable** (dashboard-driven personas), and **stable** (no mid-session config mutation).

---

## Table of Contents
1. [System Architecture](#1-system-architecture--scalability)
2. [Real-Time Streaming Pipeline](#2-real-time-streaming-pipeline)
3. [Full Pipeline Flow](#3-full-pipeline-flow-step-by-step)
4. [TTS — Kyutai Pocket TTS](#4-tts--kyutai-pocket-tts-streaming)
5. [Persona System](#5-persona-system)
6. [Memory & Context](#6-memory--context-system)
7. [Web Dashboard](#7-web-dashboard-parental--admin)
8. [ESP32-S3 Firmware](#8-esp32-s3-firmware)
9. [Database Schema](#9-database-schema)
10. [Tech Stack](#10-tech-stack-final)
11. [Performance Optimization](#11-performance-optimization)
12. [Graceful Degradation & Fault Tolerance](#12-graceful-degradation--fault-tolerance)
13. [Audio Codec Flow](#13-audio-codec-flow)
14. [Dual-Model Strategy](#14-dual-model-strategy)
15. [Implementation Phases](#15-implementation-phases)
16. [API Reference](#16-api-reference)

---

## 1. System Architecture & Scalability

### Architecture Diagram
```
┌──────────────────────────────────────────────────────────────────────────────┐
│                              LOCAL NETWORK                                   │
│                                                                              │
│  ┌──────────────┐        ┌───────────────────────────────────────────────┐   │
│  │   Next.js    │◄─REST──►│              PYTHON BACKEND (:8080)          │   │
│  │  Dashboard   │        │                                               │   │
│  │   (:3000)    │        │  ┌──────────────────────────────────────────┐ │   │
│  │              │        │  │          Session Manager                 │ │   │
│  │  • Personas  │        │  │  • Per-device session state             │ │   │
│  │  • Devices   │        │  │  • Frozen config snapshots              │ │   │
│  │  • Parental  │        │  │  • Memory context per conversation      │ │   │
│  │  • History   │        │  └──────────┬───────────────────────────────┘ │   │
│  └──────────────┘        │             │                                 │   │
│                          │  ┌──────────┴───────────────────────────────┐ │   │
│  ┌──────────────┐        │  │         Streaming Pipeline               │ │   │
│  │  ESP32-S3    │◄──WS──►│  │                                         │ │   │
│  │  Device(s)   │        │  │  Audio → [STT] → [LLM] → [TTS] → Audio │ │   │
│  │              │        │  │          ↓         ↓         ↓           │ │   │
│  │  • I2S Mic   │        │  │     Streaming  Chunked   Streaming      │ │   │
│  │  • I2S DAC   │        │  │     (partial)  (token)   (PCM chunks)   │ │   │
│  │  • Button    │        │  └──────────────────────────────────────────┘ │   │
│  │  • LED       │        │             │                                 │   │
│  └──────────────┘        │  ┌──────────┴───────────────────────────────┐ │   │
│                          │  │         External Services (local)         │ │   │
│                          │  │  ┌─────────┐  ┌────────┐  ┌───────────┐ │ │   │
│                          │  │  │ faster  │  │ Ollama │  │  Pocket   │ │ │   │
│                          │  │  │ whisper │  │ :11434 │  │   TTS     │ │ │   │
│                          │  │  │ (in-proc│  │(HTTP)  │  │  :8000    │ │ │   │
│                          │  │  │  lib)   │  │        │  │  (HTTP)   │ │ │   │
│                          │  │  └─────────┘  └────────┘  └───────────┘ │ │   │
│                          │  └──────────────────────────────────────────┘ │   │
│                          │             │                                 │   │
│                          │  ┌──────────┴────┐                           │   │
│                          │  │    SQLite     │                           │   │
│                          │  │  (local file) │                           │   │
│                          │  └───────────────┘                           │   │
│                          └───────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────────────────────┘
```

### Design Principles
| Principle | Implementation |
|---|---|
| **Modular Services** | STT (in-process lib), LLM (Ollama HTTP), TTS (Pocket TTS HTTP) — each independently replaceable |
| **Multi-user** | Session Manager tracks per-device state; multiple ESP32 devices can connect simultaneously |
| **Session isolation** | Each device gets its own session with frozen persona config + isolated memory context |
| **Edge/Server split** | ESP32 handles only audio I/O + Opus codec; all intelligence runs on the server |
| **No mid-session mutation** | Config changes (persona, parental settings) take effect on **next session start**, never mid-conversation |

### Multi-User Session Model
```
Device A connects → SessionManager.create_session(device_A)
                    → Snapshot persona config
                    → Load/create conversation memory
                    → Pipeline ready

Device B connects → SessionManager.create_session(device_B)
                    → Snapshot persona config (can be different agent)
                    → Load/create conversation memory
                    → Pipeline ready (independent)

Admin changes persona via dashboard → Stored in DB
                                     → Does NOT affect active sessions
                                     → Takes effect on next connect
```

---

## 2. Real-Time Streaming Pipeline

### The Critical Insight
Traditional pipeline: wait for full STT → wait for full LLM → wait for full TTS → play audio.  
**Result: 4-6 seconds of silence.** Unacceptable for a child.

Streaming pipeline: STT streams partial text → LLM generates tokens in chunks → TTS streams audio from partial text → ESP32 starts playing **before response is complete**.  
**Result: ~800ms to first audio.**

### Stage-by-Stage Streaming Design

```
┌─────────────────────────────────────────────────────────┐
│                   STREAMING TIMELINE                     │
│                                                         │
│  t=0ms     Child stops speaking                         │
│  t=50ms    VAD detects end-of-speech                    │
│  t=100ms   STT begins processing buffered audio         │
│  t=500ms   STT complete → "Tell me about dinosaurs"     │
│  t=520ms   LLM starts generating (streaming mode)       │
│  t=600ms   LLM emits first sentence: "Dinosaurs were    │
│            amazing creatures that lived..."              │
│  t=620ms   First sentence sent to TTS                   │
│  t=820ms   TTS returns first audio chunk (PCM)  ◄─ 200ms│
│  t=830ms   Audio chunk sent to ESP32 via WebSocket      │
│  t=850ms   ESP32 starts playing! 🔊                     │
│  ...       LLM continues, more sentences stream in      │
│  t=2500ms  Full response complete                       │
│                                                         │
│  TOTAL TIME TO FIRST AUDIO: ~850ms                      │
└─────────────────────────────────────────────────────────┘
```

### Stage 1: Streaming STT (faster-whisper)

```python
from faster_whisper import WhisperModel

class StreamingSTT:
    def __init__(self):
        self.model = WhisperModel("base", device="cpu", compute_type="int8")

    async def transcribe(self, audio_buffer: bytes) -> str:
        """Transcribe complete utterance after VAD detects end-of-speech."""
        audio_np = np.frombuffer(audio_buffer, dtype=np.int16).astype(np.float32) / 32768.0
        
        segments, info = self.model.transcribe(
            audio_np,
            language="en",
            vad_filter=True,           # Skip silence automatically
            vad_parameters=dict(
                min_silence_duration_ms=300,  # Fast end-of-speech detection
            ),
            beam_size=1,               # Greedy for speed
            best_of=1,
        )
        
        return " ".join(seg.text for seg in segments).strip()
```

**Why not real-time streaming STT?**  
faster-whisper processes complete utterances, not partial audio. This is by design — partial STT would cause hallucinations. Instead, we use **Voice Activity Detection (VAD)** to detect when the child stops speaking and immediately transcribe the complete utterance. The ~400-500ms STT latency is acceptable because it overlaps with the natural pause after speech.

### Stage 2: Chunked LLM (Ollama Streaming)

```python
import aiohttp

class StreamingLLM:
    def __init__(self, base_url="http://localhost:11434"):
        self.base_url = base_url

    async def generate_streamed(
        self, text: str, system_prompt: str, history: list[dict]
    ) -> AsyncGenerator[str, None]:
        """Yield complete sentences as they are generated."""
        
        messages = [{"role": "system", "content": system_prompt}]
        messages.extend(history)
        messages.append({"role": "user", "content": text})

        sentence_buffer = ""

        async with aiohttp.ClientSession() as session:
            async with session.post(f"{self.base_url}/api/chat", json={
                "model": "qwen3:0.5b",
                "messages": messages,
                "stream": True,
                "options": {
                    "num_predict": 150,
                    "temperature": 0.7,
                    "top_p": 0.9,
                }
            }) as resp:
                async for line in resp.content:
                    data = json.loads(line)
                    token = data.get("message", {}).get("content", "")
                    sentence_buffer += token

                    # Yield when we hit a sentence boundary
                    if any(sentence_buffer.rstrip().endswith(p) for p in ".!?"):
                        yield sentence_buffer.strip()
                        sentence_buffer = ""

                # Yield remaining buffer
                if sentence_buffer.strip():
                    yield sentence_buffer.strip()
```

**Sentence-level chunking** is the key design choice:
- Token-level chunking → too granular, TTS produces broken audio
- Full-response chunking → defeats the purpose of streaming
- **Sentence-level** → natural speech unit, TTS produces clean audio, ~80ms per sentence from LLM

### Stage 3: Streaming TTS (Pocket TTS) → See [Section 4](#4-tts--kyutai-pocket-tts-streaming)

### Pipeline Orchestrator

```python
class StreamingPipeline:
    def __init__(self, stt: StreamingSTT, llm: StreamingLLM, tts: StreamingTTS):
        self.stt = stt
        self.llm = llm
        self.tts = tts

    async def process_utterance(
        self,
        audio_buffer: bytes,
        session: Session,
        ws: WebSocketResponse
    ):
        """Full streaming pipeline: Audio → STT → LLM (chunked) → TTS (streamed) → WS."""
        
        # 1. Transcribe (blocking — must wait for full text)
        user_text = await self.stt.transcribe(audio_buffer)
        if not user_text:
            return

        # Send transcript to browser dashboard
        await ws.send_json({"type": "transcript", "role": "user", "text": user_text})

        # 2. Add to memory (✅ v3.1: now async — background summary if window overflows)
        await session.memory.add_message("user", user_text)

        # 3. Build context (sync — reads only, no LLM call)
        context = session.memory.get_context()
        system_prompt = session.persona.get_full_prompt()

        # 4. Stream LLM → TTS → WebSocket (concurrent)
        full_response = ""
        async for sentence in self.llm.generate_streamed(user_text, system_prompt, context):
            full_response += sentence + " "

            # Content filter check per sentence
            filtered, was_blocked = content_filter(sentence)
            if was_blocked:
                # Send safe redirect and stop generation
                audio_chunks = await self.tts.synthesize_streamed(filtered)
                async for chunk in audio_chunks:
                    await ws.send_bytes(chunk)
                break

            # Stream TTS audio for this sentence
            async for audio_chunk in self.tts.synthesize_streamed(sentence):
                await ws.send_bytes(audio_chunk)  # ESP32 plays immediately

        # Send full transcript to dashboard
        await ws.send_json({"type": "transcript", "role": "assistant", "text": full_response.strip()})

        # 5. Save to memory (✅ v3.1: now async)
        await session.memory.add_message("assistant", full_response.strip())
```

---

## 3. Full Pipeline Flow (Step-by-Step)

### Happy Path Flow
```
┌──────────┐     ┌──────────┐     ┌──────────┐     ┌──────────┐     ┌──────────┐
│  ESP32   │     │  Server  │     │   STT    │     │   LLM    │     │   TTS    │
│  Device  │     │ Backend  │     │ whisper  │     │  Ollama  │     │ Pocket   │
└────┬─────┘     └────┬─────┘     └────┬─────┘     └────┬─────┘     └────┬─────┘
     │                │                │                │                │
     │──WS connect───►│                │                │                │
     │◄──session_ok───│                │                │                │
     │                │──load session──►                │                │
     │                │  (persona,     │                │                │
     │                │   memory)      │                │                │
     │                │                │                │                │
     │  [Child presses button]         │                │                │
     │──"start_listen"►│               │                │                │
     │                │                │                │                │
     │══Opus audio═══►│  (binary WS)   │                │                │
     │══Opus audio═══►│   accumulate   │                │                │
     │══Opus audio═══►│   in buffer    │                │                │
     │                │                │                │                │
     │  [Child releases button OR VAD end-of-speech]    │                │
     │──"stop_listen"─►│               │                │                │
     │                │                │                │                │
     │                │──decode opus──►│                │                │
     │                │──transcribe───►│                │                │
     │                │◄──"Tell me     │                │                │
     │                │   about dinos" │                │                │
     │                │                │                │                │
     │                │──stream chat──────────────────►│                │
     │                │   (system_prompt + memory       │                │
     │                │    + user_text)                  │                │
     │                │                │                │                │
     │                │◄──sentence_1─────────────────── │                │
     │                │  "Dinosaurs were amazing!"      │                │
     │                │──────────────────────────────────────synthesize─►│
     │                │◄──────────────────────────────────────PCM chunk──│
     │◄══PCM audio════│  (binary WS)   │                │                │
     │  🔊 PLAYING     │               │                │                │
     │                │                │                │                │
     │                │◄──sentence_2─────────────────── │                │
     │                │  "They lived millions of..."    │                │
     │                │──────────────────────────────────────synthesize─►│
     │                │◄──────────────────────────────────────PCM chunk──│
     │◄══PCM audio════│                │                │                │
     │  🔊 PLAYING     │               │                │         │
     │                │                │                │                │
     │                │──save to DB────►                │                │
     │                │──update memory─►                │                │
     │                │                │                │                │
```

### Communication Methods

| Link | Protocol | Format | Why |
|---|---|---|---|
| ESP32 ↔ Server | WebSocket (`ws://`) | Binary (Opus/PCM) + JSON control | Persistent, bidirectional, low overhead |
| Server → STT | In-process Python call | numpy array | No network hop, fastest possible |
| Server → LLM | HTTP streaming (`/api/chat`) | NDJSON (newline-delimited JSON) | Ollama's native streaming protocol |
| Server → TTS | HTTP streaming (`/tts` or `/v1/audio/speech`) | Chunked PCM bytes | Pocket TTS native streaming |
| Dashboard ↔ Server | REST + WebSocket | JSON | REST for CRUD, WS for live transcript |

### Handling Interruptions (Barge-In)

When the child speaks while the AI is still responding:

```python
class InterruptionHandler:
    """Handles user barge-in during AI response playback."""

    async def handle_barge_in(self, session: Session, ws: WebSocketResponse):
        # 1. Cancel ongoing LLM generation
        session.cancel_generation = True

        # 2. Send "stop_playback" to ESP32
        await ws.send_json({"type": "stop_playback"})

        # 3. Save partial response to memory (what was already spoken)
        session.memory.add_message("assistant", session.partial_response)

        # 4. Process new utterance normally
        # (pipeline will pick up new audio buffer)
```

On ESP32 side:
```
Receive "stop_playback" → immediately stop I2S output
                        → clear audio buffer
                        → switch to listening mode
```

### Edge ↔ Server Sync

| Concern | Strategy |
|---|---|
| **Connection loss** | ESP32 reconnects with exponential backoff (1s, 2s, 4s, max 30s). Server preserves session for 5 min. |
| **Audio buffering** | ESP32 buffers 3 PCM frames (~60ms). If buffer underrun, insert silence (no glitch). |
| **State sync** | ESP32 is stateless. All state (persona, memory, session) lives on server. ESP32 only sends/receives audio. |
| **Clock sync** | Not needed. Server timestamps all events. ESP32 uses relative timing only. |

---

## 4. TTS — Kyutai Pocket TTS (Streaming)

### Setup
```bash
# Start Pocket TTS server (runs on CPU, ~200ms first chunk)
uvx pocket-tts serve
# Server runs at http://localhost:8000
```

### Streaming Integration

```python
import aiohttp

class StreamingTTS:
    def __init__(self, base_url="http://localhost:8000"):
        self.base_url = base_url
        self.session: aiohttp.ClientSession | None = None

    async def init(self):
        self.session = aiohttp.ClientSession()

    async def synthesize_streamed(self, text: str, voice: str = "alba") -> AsyncGenerator[bytes, None]:
        """Stream PCM audio chunks as they are generated by Pocket TTS."""

        async with self.session.post(
            f"{self.base_url}/v1/audio/speech",
            json={
                "model": "tts-1",
                "input": text,
                "voice": voice,
                "response_format": "pcm",  # Raw PCM for lowest latency
            },
        ) as resp:
            # Stream chunks as they arrive (chunked transfer encoding)
            async for chunk in resp.content.iter_chunked(4096):  # 4KB chunks
                yield chunk
```

### How Partial LLM Output Streams Into TTS

```
LLM generates:  "Dinosaurs | were | amazing | creatures | ! |"
                  ─────────────────────────────────────────────
                  Sentence buffer accumulates tokens...
                  
                  When "!" detected (sentence boundary):
                  ┌────────────────────────────────────────────┐
                  │ "Dinosaurs were amazing creatures!"        │
                  │        ↓ sent to TTS immediately           │
                  │  POST /v1/audio/speech                     │
                  │  { "input": "Dinosaurs were amazing..." }  │
                  │        ↓                                   │
                  │  TTS streams back PCM chunks               │
                  │  [chunk1] → WS → ESP32 🔊                 │
                  │  [chunk2] → WS → ESP32 🔊                 │
                  └────────────────────────────────────────────┘
                  
                  Meanwhile, LLM continues generating sentence 2...
                  "They | lived | millions | of | years | ago | . |"
                  → Sent to TTS as soon as "." detected
                  → ESP32 plays seamlessly after sentence 1
```

### Buffering Strategy

```
┌─────────────────────────────────────────────────────────────┐
│                    AUDIO BUFFER DESIGN                       │
│                                                             │
│  Server Side:                                               │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐                │
│  │ Sentence │───►│   TTS   │───►│ WS Send │                │
│  │ Queue    │    │ Worker  │    │ Queue   │                │
│  └─────────┘    └─────────┘    └─────────┘                │
│  Max 3 sentences   1 at a time   Immediate send            │
│  pending           (no overlap)   (TCP handles flow)       │
│                                                             │
│  ESP32 Side:                                                │
│  ┌─────────────────────────────────┐                       │
│  │ Ring Buffer (16KB = ~500ms PCM) │                       │
│  │ [████████░░░░░░░░]              │                       │
│  │  ↑ write ptr   ↑ read ptr       │                       │
│  │                                 │                       │
│  │ Playback starts when buffer     │                       │
│  │ reaches 25% (4KB = ~125ms)      │                       │
│  │ This provides jitter tolerance  │                       │
│  └─────────────────────────────────┘                       │
│                                                             │
│  Latency Budget:                                            │
│  ┌──────────────────────────────────────────┐              │
│  │ STT:          ~400ms (full utterance)    │              │
│  │ LLM first sentence: ~200ms              │              │
│  │ TTS first chunk:    ~200ms              │              │
│  │ Network + buffer:   ~100ms              │              │
│  │ ────────────────────────────────         │              │
│  │ TOTAL TO FIRST AUDIO: ~900ms            │              │
│  └──────────────────────────────────────────┘              │
└─────────────────────────────────────────────────────────────┘
```

### Voice Configuration (Per Persona)
Each persona can specify a Pocket TTS voice. The voice parameter is loaded from the persona's config at session start and remains fixed for the entire session.

---

## 5. Persona System

### Data Model
```python
@dataclass
class Persona:
    id: str
    name: str                     # "Luna the Astronaut"
    description: str              # "A curious space explorer who loves science"
    system_prompt: str            # Full system prompt text
    tone_rules: str               # "Always enthusiastic, use simple words"
    behavior_rules: str           # "Never say 'I don't know', redirect to exploration"
    voice_id: str                 # Pocket TTS voice: "alba", "allison", etc.
    max_response_tokens: int      # 100-200 for short, child-friendly replies
    temperature: float            # 0.7 default
    user_id: str                  # Owner (parent)
    is_default: bool              
    created_at: str
```

### Dashboard CRUD

| Action | Endpoint | Notes |
|---|---|---|
| **Create** | `POST /api/personas` | Parent creates with all fields |
| **List** | `GET /api/personas?user_id=` | Shows all personas for user |
| **Edit** | `PUT /api/personas/:id` | Update any field |
| **Delete** | `DELETE /api/personas/:id` | Cannot delete if assigned to active session |
| **Assign** | `PUT /api/devices/:id/persona` | Assign persona to a device |

### How Personas Are Injected Into LLM Context

```python
class PersonaContext:
    def get_full_prompt(self) -> str:
        """Build the complete system prompt from persona components."""
        
        safety_prefix = """You are a friendly, helpful companion for a child.
SAFETY RULES (non-negotiable):
- Never discuss violence, weapons, drugs, or inappropriate content
- Always be encouraging and positive
- Keep responses to 2-3 sentences maximum
- If asked about dangerous topics, redirect to fun activities
- Never share personal information or ask for it"""

        return f"""{safety_prefix}

CHARACTER:
{self.persona.system_prompt}

TONE:
{self.persona.tone_rules}

BEHAVIOR:
{self.persona.behavior_rules}

You MUST stay in character at all times. Your name is {self.persona.name}.
{self.persona.description}"""
```

### When Persona Changes Take Effect

```
┌────────────────────────────────────────────────────────────┐
│              PERSONA CHANGE LIFECYCLE                       │
│                                                            │
│  1. Parent edits "Luna" persona via dashboard              │
│     → Saved to DB immediately                             │
│     → API returns success                                  │
│                                                            │
│  2. Active session using "Luna" is NOT affected            │
│     → Session holds a FROZEN SNAPSHOT of persona config    │
│     → Child continues talking to the old Luna              │
│                                                            │
│  3. Child stops talking / session ends                     │
│                                                            │
│  4. Next session starts (button press / reconnect)         │
│     → SessionManager loads LATEST persona from DB          │
│     → Creates new frozen snapshot                          │
│     → New Luna personality takes effect                    │
│                                                            │
│  RULE: Config is immutable within a session.               │
│        Changes propagate on NEXT SESSION START.            │
└────────────────────────────────────────────────────────────┘
```

### Pre-Built Personas (Shipped with App)

| Name | Personality | Voice |
|---|---|---|
| 🐻 Buddy Bear | Warm, gentle, storyteller; loves bedtime stories | alba |
| 🚀 Luna Astronaut | Curious, scientific, loves space facts | allison |
| 🎨 Artie Painter | Creative, imaginative, loves colors and drawing | alba |
| 🧮 Prof Numbers | Playful teacher, math puzzles, brain teasers | allison |

---

## 6. Memory & Context System

### Architecture

```
┌───────────────────────────────────────────────────────────┐
│                    MEMORY LAYERS                           │
│                                                           │
│  ┌─────────────────────────────────────────────────────┐ │
│  │  Layer 1: SHORT-TERM MEMORY (per session)           │ │
│  │  ──────────────────────────────────                 │ │
│  │  • Last N messages (sliding window, N=10)           │ │
│  │  • Stored as list[{role, content, timestamp}]       │ │
│  │  • Lives in RAM during session                      │ │
│  │  • Flushed to DB when session ends                  │ │
│  │  • Provides immediate conversation continuity       │ │
│  └─────────────────────────────────────────────────────┘ │
│                          │                                │
│                          ▼                                │
│  ┌─────────────────────────────────────────────────────┐ │
│  │  Layer 2: CONVERSATION SUMMARY (per conversation)   │ │
│  │  ──────────────────────────────────                 │ │
│  │  • When sliding window shifts, old messages get     │ │
│  │    summarized into a 2-3 sentence summary           │ │
│  │  • Injected as "Previous context" in system prompt  │ │
│  │  • Updated every time window slides                 │ │
│  │  • Stored in conversations.summary column           │ │
│  └─────────────────────────────────────────────────────┘ │
│                          │                                │
│                          ▼                                │
│  ┌─────────────────────────────────────────────────────┐ │
│  │  Layer 3: LONG-TERM MEMORY (per user/device)        │ │
│  │  ──────────────────────────────────                 │ │
│  │  • Key facts extracted from conversations           │ │
│  │  • "Child's name is Aarav"                          │ │
│  │  • "Loves dinosaurs, especially T-Rex"              │ │
│  │  • "Scared of the dark"                             │ │
│  │  • Stored as key-value pairs in memory_facts table  │ │
│  │  • Injected into system prompt as "What you know"   │ │
│  │  • Extraction happens at end of each conversation   │ │
│  │    via a dedicated LLM call                         │ │
│  └─────────────────────────────────────────────────────┘ │
│                                                           │
│  (OPTIONAL) Layer 4: VECTOR RETRIEVAL                     │
│  ─────────────────────────────────────                    │
│  • For future: embed all past messages with sentence-     │
│    transformers, store in a vector DB (ChromaDB)          │
│  • Retrieve top-K relevant past exchanges for context     │
│  • Adds ~100ms latency but much richer recall             │
│  • NOT in v1 — added in a future phase                   │
└───────────────────────────────────────────────────────────┘
```

### Implementation

> **CRITICAL DESIGN NOTE (v3.1 Fix)**: `add_message()` is `async` because window eviction
> triggers `_update_summary()` which calls the LLM. All callers MUST use `await`.
> Background summarization uses `asyncio.create_task()` with error callbacks to prevent
> silent failures. See [Pipeline integration](#pipeline-memory-integration) below.

```python
import asyncio
import logging
from datetime import datetime

logger = logging.getLogger("memory")

class ConversationMemory:
    def __init__(self, window_size: int = 10, llm_service: "LLMService" = None):
        self.window_size = window_size
        self.llm = llm_service                # Injected dependency — no global state
        self.messages: list[dict] = []         # Sliding window
        self.summary: str = ""                 # Rolling summary
        self.long_term_facts: list[str] = []   # Persistent facts
        self._pending_tasks: set[asyncio.Task] = set()  # Track background tasks
        self._summary_lock = asyncio.Lock()    # Prevent concurrent summary updates

    async def add_message(self, role: str, content: str):
        """Add message to sliding window. If window overflows, schedule summary update.
        
        This method is async because eviction triggers an LLM summarization call.
        The summarization runs as a tracked background task so it does NOT block
        the real-time pipeline (the child hears audio without waiting for summary).
        """
        self.messages.append({
            "role": role,
            "content": content,
            "timestamp": datetime.now().isoformat()
        })
        logger.debug(f"Memory: added {role} message ({len(content)} chars), "
                     f"window size: {len(self.messages)}/{self.window_size}")

        # Slide window — summarize evicted messages as background task
        if len(self.messages) > self.window_size:
            evicted = self.messages[:2]  # Remove oldest 2
            self.messages = self.messages[2:]
            logger.info(f"Memory: window overflow, evicting 2 messages. "
                        f"Scheduling background summary update.")

            # Fire-and-forget with error tracking — does NOT block pipeline
            task = asyncio.create_task(
                self._update_summary_safe(evicted),
                name=f"summary_update_{datetime.now().timestamp()}"
            )
            self._pending_tasks.add(task)
            task.add_done_callback(self._task_done_callback)

    def _task_done_callback(self, task: asyncio.Task):
        """Callback that runs when a background task completes or fails."""
        self._pending_tasks.discard(task)
        if task.cancelled():
            logger.warning(f"Memory: background task '{task.get_name()}' was cancelled")
        elif task.exception():
            logger.error(
                f"Memory: background task '{task.get_name()}' FAILED: {task.exception()}",
                exc_info=task.exception()
            )
        else:
            logger.info(f"Memory: background task '{task.get_name()}' completed successfully")

    async def _update_summary_safe(self, evicted_messages: list[dict]):
        """Thread-safe summary update with error handling and retry."""
        async with self._summary_lock:  # Prevent concurrent summary mutations
            try:
                await self._update_summary(evicted_messages)
            except Exception as e:
                logger.error(f"Memory: summary update failed: {e}. "
                             f"Summary remains: '{self.summary[:80]}...'")
                # Summary stays as-is — stale summary is better than no summary
                # The evicted messages are lost from context, but conversation
                # still works because the sliding window has recent messages

    async def _update_summary(self, evicted_messages: list[dict]):
        """Use LLM to summarize evicted messages into rolling summary.
        
        Uses the utility model (qwen3:1.5b) via generate_single() for better
        summarization quality. This runs in background, not on the critical path.
        """
        if not self.llm:
            logger.warning("Memory: no LLM service available for summarization")
            return

        prompt = f"""Current summary: {self.summary or '(no previous summary)'}

New messages to incorporate:
{json.dumps(evicted_messages, indent=2)}

Write an updated 2-3 sentence summary of the conversation so far.
Focus on key topics discussed and important things to remember."""

        new_summary = await self.llm.summarize(self.summary, evicted_messages)
        if new_summary and len(new_summary.strip()) > 10:
            self.summary = new_summary.strip()
            logger.info(f"Memory: summary updated → '{self.summary[:100]}...'")
        else:
            logger.warning(f"Memory: LLM returned empty/short summary, keeping previous")

    async def wait_for_pending_tasks(self, timeout: float = 10.0):
        """Wait for all background tasks to complete. Called on session end.
        
        This ensures summary updates finish before the session state is saved to DB.
        Uses a timeout to prevent blocking forever if an LLM call hangs.
        """
        if self._pending_tasks:
            logger.info(f"Memory: waiting for {len(self._pending_tasks)} pending tasks...")
            done, pending = await asyncio.wait(
                self._pending_tasks, timeout=timeout
            )
            if pending:
                logger.warning(f"Memory: {len(pending)} tasks timed out after {timeout}s, cancelling")
                for task in pending:
                    task.cancel()
            logger.info(f"Memory: all pending tasks resolved ({len(done)} done, {len(pending)} cancelled)")

    def get_context(self) -> list[dict]:
        """Build context for LLM including all memory layers.
        
        This method is intentionally SYNCHRONOUS — it only reads data, never writes.
        It is called on the critical path (before every LLM call) and must be fast.
        """
        context = []

        # Long-term facts (injected as system-level knowledge)
        if self.long_term_facts:
            facts_text = "\n".join(f"- {f}" for f in self.long_term_facts)
            context.append({
                "role": "system",
                "content": f"Things you know about this child:\n{facts_text}"
            })

        # Conversation summary (if any history was summarized)
        if self.summary:
            context.append({
                "role": "system",
                "content": f"Earlier in this conversation: {self.summary}"
            })

        # Recent messages (sliding window)
        context.extend([
            {"role": m["role"], "content": m["content"]}
            for m in self.messages
        ])

        return context
```

### Async Flow Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│              MEMORY ASYNC FLOW (v3.1 Fix)                        │
│                                                                  │
│  Pipeline calls:  await memory.add_message("user", text)         │
│       │                                                          │
│       ├─► Append to sliding window (instant, sync)               │
│       │                                                          │
│       ├─► Window overflow? (len > 10)                            │
│       │   ├─ NO  → return immediately (0ms impact on pipeline)   │
│       │   └─ YES → Evict oldest 2 messages                       │
│       │       │                                                  │
│       │       └─► asyncio.create_task(_update_summary_safe())    │
│       │           │                                              │
│       │           ├─ Task runs in BACKGROUND (not blocking)      │
│       │           ├─ Pipeline continues to LLM/TTS immediately   │
│       │           ├─ Error callback logs failures                │
│       │           └─ _summary_lock prevents race conditions      │
│       │                                                          │
│       └─► Return (pipeline proceeds without waiting for summary) │
│                                                                  │
│  On session end:  await memory.wait_for_pending_tasks(timeout=10)│
│       │                                                          │
│       └─► Ensures all summaries are flushed before DB save       │
│                                                                  │
│  GUARANTEES:                                                     │
│  ✅ add_message() never blocks the real-time pipeline            │
│  ✅ Summary failures are logged, never silent                    │
│  ✅ Concurrent summary updates are serialized via asyncio.Lock   │
│  ✅ Pending tasks are awaited before session state is saved       │
│  ✅ Stale summary is preferred over crashed pipeline              │
└──────────────────────────────────────────────────────────────────┘
```

### <a name="pipeline-memory-integration"></a>Pipeline ↔ Memory Integration

```python
# In pipeline.py — UPDATED callers (v3.1)

async def process_utterance(self, audio_buffer, session, device_ws, monitor_ws=None):

    user_text = await self.stt.transcribe(audio_buffer)
    if not user_text:
        return

    # ✅ FIXED: add_message is now async — must await
    await session.memory.add_message("user", user_text)
    # Note: if window overflows, summary update runs as background task.
    # Pipeline does NOT wait for summary — it proceeds immediately.

    context = session.memory.get_context()  # Still sync — reads only, no LLM call
    system_prompt = session.persona.get_full_prompt()

    full_response = ""
    async for sentence in self.llm.generate_streamed(user_text, system_prompt, context):
        # ... (TTS streaming, content filter — unchanged)
        full_response += sentence + " "

    # ✅ FIXED: add_message is now async
    await session.memory.add_message("assistant", full_response.strip())


# In session_manager.py — UPDATED end_session (v3.1)

async def end_session(self, device_id: str):
    session = self.active_sessions.get(device_id)
    if not session:
        return

    # ✅ NEW: Wait for any pending summary tasks before saving
    await session.memory.wait_for_pending_tasks(timeout=10)

    # Now safe to extract facts and save to DB
    facts = await session.memory.extract_facts(self.llm)
    # ... save facts, summary, conversation to DB
```

### How Memory Improves Conversation

| Scenario | Without Memory | With Memory |
|---|---|---|
| "What's my name?" | "I don't know your name" | "Your name is Aarav!" (long-term fact) |
| "Tell me more about that" | "About what?" | "More about T-Rex! They had..." (sliding window context) |
| "Remember the story?" | "What story?" | "The space adventure story where..." (conversation summary) |

### Trade-offs

| Strategy | Latency Impact | Context Quality | Token Cost |
|---|---|---|---|
| **Sliding window only** (N=10) | +0ms | Good for recent context, forgets old stuff | Low (~800 tokens) |
| **Window + Summary** | +50ms (summary update) | Good overall, compact representation | Medium (~1000 tokens) |
| **Window + Summary + Facts** | +100ms (fact extraction) | Excellent, human-like recall | Medium (~1100 tokens) |
| **+ Vector retrieval** (future) | +150ms (embedding + search) | Best possible, semantic search | High (~1500 tokens) |

**Default: Window + Summary + Facts** — best balance for a conversational toy.

---

## 7. Web Dashboard (Parental + Admin)

### Page Map

```
┌──────────────────────────────────────────────────────────┐
│                    DASHBOARD ROUTES                       │
│                                                          │
│  /                    Landing page (public)               │
│  /login               Parent login                        │
│  /signup              Parent registration                 │
│                                                          │
│  /dashboard           Overview (devices + quick stats)    │
│  /dashboard/devices   Device management (pair/unpair)     │
│  /dashboard/personas  Persona CRUD (create/edit/delete)   │
│  /dashboard/history   Conversation transcripts            │
│  /dashboard/settings  Parental controls                   │
│  /dashboard/live      Live monitor (real-time transcript)  │
│                                                          │
│  /chat                Browser voice chat (dev/testing)    │
└──────────────────────────────────────────────────────────┘
```

### Parental Controls (Settings Page)

```
┌──────────────────────────────────────────────────────────┐
│  ⚙️ Parental Controls                                    │
│                                                          │
│  Session Limits                                          │
│  ├─ Max session duration:  [  30  ] minutes  ▼           │
│  ├─ Daily usage limit:     [ 120  ] minutes  ▼           │
│  └─ Allowed hours:         [ 8:00 AM ] to [ 8:00 PM ]   │
│                                                          │
│  Content Safety                                          │
│  ├─ Filter level:   ● Strict   ○ Moderate                │
│  ├─ Block topics:   [violence] [weapons] [+add]          │
│  └─ Redirect msg:   "Let's talk about something fun!"    │
│                                                          │
│  Notifications                                           │
│  ├─ Alert on blocked content:  [✓]                       │
│  └─ Daily usage report:        [✓]                       │
│                                                          │
│  Memory                                                  │
│  ├─ View stored facts:  [View / Edit / Clear]            │
│  └─ Auto-extract facts: [✓]                              │
│                                                          │
│  [ Save Settings ]                                       │
└──────────────────────────────────────────────────────────┘
```

### Live Monitor Page

```
┌──────────────────────────────────────────────────────────┐
│  📡 Live Monitor — Device: "Bedroom Buddy"               │
│  Status: 🟢 Connected | Session: 12:34 / 30:00          │
│                                                          │
│  ┌─ Live Transcript ────────────────────────────────┐    │
│  │ 🧒 Child: "Tell me a story about space!"         │    │
│  │ 🤖 Luna:  "Once upon a time, a brave astronaut   │    │
│  │           named Nova discovered a sparkly         │    │
│  │           planet made entirely of crystals!"      │    │
│  │ 🧒 Child: "What color were the crystals?"        │    │
│  │ 🤖 Luna:  "They were every color of the rainbow! │    │
│  │           Nova's favorite was the blue one..."    │    │
│  └──────────────────────────────────────────────────┘    │
│                                                          │
│  [ End Session ]  [ Mute AI ]                            │
└──────────────────────────────────────────────────────────┘
```

The live monitor connects via a separate WebSocket to the backend, receiving real-time transcripts as they are generated. It does NOT interfere with the device session.

---

## 8. ESP32-S3 Firmware

### Module Architecture
```
firmware-arduino/
├── platformio.ini
├── src/
│   ├── config.h             # Pin defs, server IP (from NVS), buffer sizes
│   ├── main.cpp             # Setup, loop, task orchestration
│   ├── wifi_manager.h/cpp   # Captive portal + server URL config
│   ├── audio_manager.h/cpp  # I2S mic input + DAC output + ring buffer
│   ├── ws_client.h/cpp      # WebSocket client + reconnect logic
│   ├── led_manager.h/cpp    # Status LEDs (connecting, listening, playing)
│   └── wake_word_relay.h/cpp # [NEW v3.1] Continuous mic → WS for server-side wake word
```

### LED Feedback States
| State | LED Pattern |
|---|---|
| Connecting to WiFi | Slow pulse (1Hz) |
| Connected, idle | Solid dim |
| Wake word listening | Soft breathing cyan (v3.1) |
| Listening (recording) | Solid bright blue |
| Processing (waiting for AI) | Fast pulse (3Hz) |
| Playing response | Breathing green |
| Error / disconnected | Red blink |

### Audio Ring Buffer (ESP32)
```cpp
// Ring buffer for seamless audio playback
#define RING_BUFFER_SIZE 16384  // 16KB = ~500ms of 16kHz 16-bit mono
uint8_t ringBuffer[RING_BUFFER_SIZE];
volatile size_t writePtr = 0;
volatile size_t readPtr = 0;

// Start playback when buffer is 25% full (jitter tolerance)
#define PLAYBACK_THRESHOLD (RING_BUFFER_SIZE / 4)

bool bufferReady() {
    size_t available = (writePtr - readPtr + RING_BUFFER_SIZE) % RING_BUFFER_SIZE;
    return available >= PLAYBACK_THRESHOLD;
}
```

---

## 8.5 Wake Word & Interaction Model (v3.1)

> **Problem**: Button-only interaction requires children (ages 4-8) to physically press a button
> for every utterance. This limits hands-free play, breaks immersion during storytelling, and
> excludes children with motor difficulties. For a companion toy, the interaction should feel
> as natural as talking to a friend.

### Design Decision: Hybrid Button + Server-Side Wake Word

**Options evaluated:**

| Approach | Pros | Cons | Verdict |
|---|---|---|---|
| **A. On-device wake word (ESP32)** | Zero latency, works offline | ~50KB model eats ESP32 RAM, limited vocabulary, needs ML framework on MCU | ❌ Too complex for ESP32-S3 |
| **B. Server-side wake word** | Better accuracy, more vocabulary, lighter on ESP32 | Requires continuous audio stream, adds ~100ms latency, uses WiFi bandwidth | ✅ **Selected** |
| **C. Button only** | Simplest, most reliable, zero false positives | Poor UX for children, breaks play immersion | ❌ Fallback only |
| **D. Always-on STT** | Most natural | Massive CPU/GPU load, constant transcription, privacy concern | ❌ Too expensive |

**Final decision: Hybrid (B + C)**
- **Server-side wake word** for hands-free mode during active sessions
- **Button** always works as immediate override / fallback
- Parent can enable/disable wake word per device in dashboard settings

### Why Server-Side (Not On-Device)?

```
┌─────────────────────────────────────────────────────────────────────────┐
│               WHY SERVER-SIDE WAKE WORD?                               │
│                                                                        │
│  ESP32-S3 constraints:                                                 │
│  ├─ ~512KB usable RAM (after WiFi + I2S + WS client + Opus = ~350KB) │
│  ├─ Remaining: ~160KB — not enough for a quality wake word model      │
│  ├─ Porcupine (Picovoice): ~50KB model + ~30KB runtime = feasible     │
│  │   BUT: requires license key, limited to 3 custom keywords free     │
│  ├─ openWakeWord: Python-only, cannot run on ESP32                    │
│  └─ TensorFlow Lite Micro: ~100KB model + runtime, accuracy is poor   │
│                                                                        │
│  Server advantages:                                                    │
│  ├─ openWakeWord runs natively in Python (same process as backend)    │
│  ├─ ~50MB RAM for high-accuracy model — trivial on server             │
│  ├─ Custom wake words: "Hey Buddy", "Luna", persona name              │
│  ├─ No ESP32 code changes — just stream mic audio continuously        │
│  └─ Accuracy: 95%+ vs ~80% for TFLite Micro on ESP32                  │
│                                                                        │
│  Trade-off: continuous audio stream = ~24kbps (Opus) bandwidth        │
│  On local WiFi: negligible (0.024 Mbps out of typical 100+ Mbps)      │
└─────────────────────────────────────────────────────────────────────────┘
```

### Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                  HYBRID INTERACTION MODEL                                │
│                                                                         │
│  ┌──────────── ESP32 ────────────┐    ┌────────── SERVER ──────────────┐│
│  │                               │    │                                ││
│  │  State: IDLE_LISTENING        │    │  Wake Word Detector            ││
│  │  ┌─────────────────────────┐  │    │  ┌──────────────────────────┐  ││
│  │  │ I2S Mic → Opus Encode  │──WS──►│  │ openWakeWord             │  ││
│  │  │ (continuous, low-power) │  │    │  │ (listening for keyword)  │  ││
│  │  └─────────────────────────┘  │    │  │                          │  ││
│  │                               │    │  │ "Hey Buddy" detected!    │  ││
│  │  ┌────────────────────────┐   │    │  └──────────┬───────────────┘  ││
│  │  │ Button (always works)  │───WS──►│             │                  ││
│  │  │ Press = start_listen   │   │    │             ▼                  ││
│  │  │ Release = stop_listen  │   │    │  Server sends to ESP32:        ││
│  │  └────────────────────────┘   │    │  {"type": "wake_detected"}     ││
│  │                               │    │             │                  ││
│  │  ◄───── wake_detected ────────┼────┤             │                  ││
│  │                               │    │             ▼                  ││
│  │  State: ACTIVE_RECORDING      │    │  Switch audio handling:        ││
│  │  ┌─────────────────────────┐  │    │  wake_word OFF → STT pipeline  ││
│  │  │ I2S Mic → Opus Encode  │──WS──►│  Accumulate audio for STT      ││
│  │  │ (same stream, now STT) │  │    │                                ││
│  │  └─────────────────────────┘  │    │  VAD detects end-of-speech     ││
│  │                               │    │  → Process utterance           ││
│  │  LED: cyan breathing → blue   │    │  → Stream response back        ││
│  │                               │    │                                ││
│  └───────────────────────────────┘    └────────────────────────────────┘│
└──────────────────────────────────────────────────────────────────────────┘
```

### State Machine (ESP32)

```
┌──────────────────────────────────────────────────────────────────────┐
│                ESP32 INTERACTION STATE MACHINE                        │
│                                                                      │
│  ┌─────────────┐                                                     │
│  │    IDLE      │ ◄──────────────────────────────────────────────┐   │
│  │  (connected) │                                                │   │
│  └──────┬───────┘                                                │   │
│         │                                                        │   │
│         ▼                                                        │   │
│  ┌──────────────────┐   wake_word_enabled?                       │   │
│  │ IDLE_LISTENING    │   YES → stream mic audio to server         │   │
│  │ (LED: cyan pulse) │   NO  → wait for button press only         │   │
│  └──────┬───────┬────┘                                           │   │
│         │       │                                                │   │
│    Button   Server sends                                         │   │
│    press    "wake_detected"                                      │   │
│         │       │                                                │   │
│         ▼       ▼                                                │   │
│  ┌──────────────────┐                                            │   │
│  │ ACTIVE_RECORDING  │  LED: solid blue                          │   │
│  │ (mic → Opus → WS) │  Audio goes to STT pipeline               │   │
│  └──────┬───────┬────┘                                           │   │
│         │       │                                                │   │
│    Button    Server sends                                        │   │
│    release   "vad_end" (end-of-speech detected server-side)      │   │
│         │       │                                                │   │
│         ▼       ▼                                                │   │
│  ┌──────────────────┐                                            │   │
│  │  PROCESSING       │  LED: fast pulse                           │   │
│  │  (waiting for AI) │                                            │   │
│  └──────┬────────────┘                                           │   │
│         │                                                        │   │
│         ▼                                                        │   │
│  ┌──────────────────┐                                            │   │
│  │  PLAYING          │  LED: breathing green                      │   │
│  │  (response audio) │  Ring buffer → I2S speaker                 │   │
│  └──────┬───────┬────┘                                           │   │
│         │       │                                                │   │
│    Audio ends   Button press (barge-in)                           │   │
│         │       │                                                │   │
│         │       └─► Clear ring buffer, cancel LLM                │   │
│         │           → Go to ACTIVE_RECORDING                     │   │
│         │                                                        │   │
│         └────────────────────────────────────────────────────────┘   │
│                                                                      │
│  INVARIANT: Button press ALWAYS overrides state → ACTIVE_RECORDING   │
│  INVARIANT: Button is always functional regardless of wake word mode  │
└──────────────────────────────────────────────────────────────────────┘
```

### Server-Side Wake Word Implementation

```python
import logging
from openwakeword.model import Model as WakeWordModel
import numpy as np

logger = logging.getLogger("wakeword")

class WakeWordDetector:
    """Server-side wake word detection using openWakeWord.
    
    Runs in the Python backend process. Receives continuous Opus-encoded
    audio from ESP32 during IDLE_LISTENING state, decodes to PCM, and
    feeds to the wake word model.
    
    Latency: ~50ms detection + ~100ms network = ~150ms from utterance to ESP32 notification.
    This is imperceptible to a child — feels instant.
    """

    def __init__(self):
        self.model: WakeWordModel | None = None
        self.enabled = True
        self.threshold = 0.7          # Confidence threshold (0.0-1.0)
        self.cooldown_ms = 2000       # Ignore detections for 2s after trigger
        self._last_detection_time = 0

    async def initialize(self):
        """Load wake word model on startup. ~50MB RAM."""
        try:
            # openWakeWord ships with pre-trained models
            # Custom: can train "Hey Buddy" with ~50 positive samples
            self.model = WakeWordModel(
                wakeword_models=["hey_jarvis"],  # Use built-in, or custom .onnx
                inference_framework="onnx"
            )
            logger.info("Wake word detector initialized (model: hey_jarvis)")
        except Exception as e:
            logger.error(f"Wake word init failed: {e}. Wake word disabled.")
            self.enabled = False

    def detect(self, pcm_chunk: bytes) -> bool:
        """Feed PCM audio chunk and check for wake word.
        
        Args:
            pcm_chunk: Raw PCM bytes (16kHz, 16-bit, mono). 
                       Typically 80ms frames (1280 samples = 2560 bytes).
        
        Returns:
            True if wake word detected above threshold.
        """
        if not self.enabled or not self.model:
            return False

        # Cooldown: prevent rapid re-triggers
        now = time.time() * 1000
        if now - self._last_detection_time < self.cooldown_ms:
            return False

        # Convert PCM bytes to numpy int16 array
        audio_np = np.frombuffer(pcm_chunk, dtype=np.int16)

        # Feed to model (expects int16 numpy array)
        prediction = self.model.predict(audio_np)

        # Check all registered wake words
        for wake_word, score in prediction.items():
            if score >= self.threshold:
                logger.info(f"Wake word detected: '{wake_word}' (confidence: {score:.2f})")
                self._last_detection_time = now
                return True

        return False

    def set_threshold(self, threshold: float):
        """Adjust sensitivity. Lower = more sensitive, more false positives."""
        self.threshold = max(0.3, min(0.95, threshold))
        logger.info(f"Wake word threshold set to {self.threshold}")
```

### WebSocket Integration (Server-Side)

```python
# In ws_handler.py — UPDATED for wake word support (v3.1)

async def device_ws_handler(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)

    device_id = request.query.get("device_id")
    api_key = request.query.get("api_key")
    device = await db.verify_api_key(api_key)
    if not device:
        await ws.close(code=4001, message=b"Invalid API key")
        return ws

    session = await session_manager.create_session(device_id)
    wake_word_enabled = session.parental_settings.get("wake_word_enabled", True)
    
    await ws.send_json({
        "type": "session_ok",
        "persona": session.persona["name"],
        "wake_word_enabled": wake_word_enabled  # Tell ESP32 whether to stream idle audio
    })

    audio_buffer = bytearray()     # Accumulate audio for STT
    is_recording = False           # True when actively recording for STT
    opus_decoder = OpusDecoder()   # Decode Opus → PCM

    async for msg in ws:
        if msg.type == aiohttp.WSMsgType.TEXT:
            data = json.loads(msg.data)

            if data["type"] == "start_listen":
                # Button pressed — always works, overrides any state
                is_recording = True
                audio_buffer.clear()
                logger.info(f"Device {device_id}: button press → recording")

            elif data["type"] == "stop_listen":
                is_recording = False
                if len(audio_buffer) > 640:  # Minimum audio length (~20ms)
                    await pipeline.process_utterance(bytes(audio_buffer), session, ws)
                audio_buffer.clear()

        elif msg.type == aiohttp.WSMsgType.BINARY:
            # Decode Opus → PCM
            pcm_chunk = opus_decoder.decode_frame(msg.data)

            if is_recording:
                # Active recording → accumulate for STT
                audio_buffer.extend(pcm_chunk)

            elif wake_word_enabled and not is_recording:
                # ✅ NEW v3.1: Idle listening → feed to wake word detector
                detected = wake_word_detector.detect(pcm_chunk)
                if detected:
                    logger.info(f"Device {device_id}: wake word detected!")
                    is_recording = True
                    audio_buffer.clear()
                    # Notify ESP32 to switch LED + UI state
                    await ws.send_json({"type": "wake_detected"})
                    # Server-side VAD will detect end-of-speech automatically
                    # (no need for ESP32 to send stop_listen)
```

### ESP32 Firmware Changes (wake_word_relay)

```cpp
// wake_word_relay.h — NEW v3.1
#pragma once

// Wake word relay mode: continuously stream mic audio to server
// at low quality for wake word detection

// When in IDLE_LISTENING state, ESP32 captures mic audio,
// Opus-encodes it (same encoder as normal recording), and
// sends via WebSocket. Server runs wake word detection.
// If detected, server sends {"type": "wake_detected"}
// and ESP32 transitions to ACTIVE_RECORDING state.

#define WAKE_WORD_FRAME_MS   80     // Send 80ms frames (vs 20ms for STT)
#define WAKE_WORD_FRAME_SIZE 1280   // 80ms at 16kHz = 1280 samples

// Larger frames = fewer WS messages = less overhead
// 80ms is still fast enough for responsive wake word detection
// (~150ms total latency: 80ms frame + 50ms detection + 20ms network)

void startIdleListening();        // Begin streaming mic for wake word
void stopIdleListening();         // Stop streaming (entering active mode)
bool isIdleListening();           // Check current state
void handleWakeDetected();        // Called when server sends wake_detected
```

```cpp
// In main.cpp — UPDATED loop() for v3.1

enum InteractionState {
    STATE_IDLE,               // Connected, not listening at all
    STATE_IDLE_LISTENING,     // Streaming mic for wake word detection
    STATE_ACTIVE_RECORDING,   // Recording for STT (after wake word or button)
    STATE_PROCESSING,         // Waiting for AI response
    STATE_PLAYING             // Playing response audio
};

InteractionState currentState = STATE_IDLE;
bool wakeWordEnabled = false;   // Set by server on session_ok

void setup() {
    // ... (unchanged init code)
    
    // After WebSocket connects and receives session_ok:
    // wakeWordEnabled = session_ok["wake_word_enabled"]
    if (wakeWordEnabled) {
        currentState = STATE_IDLE_LISTENING;
        startIdleListening();
        setLEDState(WAKE_LISTENING);  // Soft cyan breathing
    } else {
        currentState = STATE_IDLE;
        setLEDState(IDLE);            // Solid dim
    }
}

void loop() {
    webSocket.loop();
    
    // Button ALWAYS works — regardless of state
    ButtonEvent btn = handleButton();  // PRESS, RELEASE, or NONE
    
    switch (currentState) {
        case STATE_IDLE_LISTENING:
            // Streaming mic to server for wake word detection
            // Audio sending happens in audioRecordTask (FreeRTOS)
            if (btn == PRESS) {
                stopIdleListening();
                currentState = STATE_ACTIVE_RECORDING;
                setLEDState(LISTENING);
                sendStartListen();
            }
            // Server sends "wake_detected" → handled in onWebSocketEvent()
            break;
            
        case STATE_IDLE:
            // Not listening — button only mode
            if (btn == PRESS) {
                currentState = STATE_ACTIVE_RECORDING;
                setLEDState(LISTENING);
                sendStartListen();
            }
            break;
            
        case STATE_ACTIVE_RECORDING:
            // Recording for STT
            if (btn == RELEASE) {
                currentState = STATE_PROCESSING;
                setLEDState(PROCESSING);
                sendStopListen();
            }
            // If wake word triggered (no button), server VAD handles end-of-speech
            break;
            
        case STATE_PLAYING:
            // Barge-in: button press during playback
            if (btn == PRESS) {
                clearRingBuffer();
                currentState = STATE_ACTIVE_RECORDING;
                setLEDState(LISTENING);
                sendStartListen();
                // Server handles cancellation
            }
            break;
    }
    
    checkConnection();
}

// In onWebSocketEvent() — handle new message types
void handleControlMessage(const char* json) {
    // ... existing handlers ...
    
    if (type == "wake_detected") {
        // Server detected wake word in our audio stream
        stopIdleListening();
        currentState = STATE_ACTIVE_RECORDING;
        setLEDState(LISTENING);
        // Play a brief acknowledgment beep (optional, ~50ms)
        playAckBeep();
        // Server will now use VAD to detect end-of-speech
        // (no need for button release)
    }
    
    if (type == "vad_end") {
        // Server detected end-of-speech via VAD (wake word flow only)
        currentState = STATE_PROCESSING;
        setLEDState(PROCESSING);
    }
    
    if (type == "response_complete") {
        // AI finished responding — return to idle listening
        if (wakeWordEnabled) {
            currentState = STATE_IDLE_LISTENING;
            startIdleListening();
            setLEDState(WAKE_LISTENING);
        } else {
            currentState = STATE_IDLE;
            setLEDState(IDLE);
        }
    }
}
```

### Server-Side VAD for Wake Word Flow

When the wake word triggers recording (not button), the server must detect end-of-speech
via VAD since there's no button release signal:

```python
# In ws_handler.py — server-side VAD for wake word flow (v3.1)

import webrtcvad

class ServerVAD:
    """Voice Activity Detection for wake word flow.
    
    After wake word detection, the server must determine when the child
    stops speaking. Uses webrtcvad (Google's VAD) which is lightweight
    and runs in-process.
    """

    def __init__(self, aggressiveness: int = 2):
        self.vad = webrtcvad.Vad(aggressiveness)  # 0-3, higher = more aggressive
        self.sample_rate = 16000
        self.frame_ms = 30               # webrtcvad requires 10/20/30ms frames
        self.frame_bytes = int(self.sample_rate * 2 * self.frame_ms / 1000)  # 960 bytes
        self.silence_threshold_ms = 800  # 800ms of silence = end of speech
        self._silence_start = None
        self._speech_detected = False

    def process_chunk(self, pcm_chunk: bytes) -> str:
        """Process PCM chunk and return state.
        
        Returns:
            'speech'   — voice activity detected
            'silence'  — no voice (below threshold)
            'end'      — sustained silence after speech = end-of-utterance
        """
        # Process in 30ms frames
        for i in range(0, len(pcm_chunk) - self.frame_bytes + 1, self.frame_bytes):
            frame = pcm_chunk[i:i + self.frame_bytes]
            is_speech = self.vad.is_speech(frame, self.sample_rate)

            if is_speech:
                self._speech_detected = True
                self._silence_start = None
                return "speech"
            else:
                if self._speech_detected:
                    if self._silence_start is None:
                        self._silence_start = time.time()
                    elif (time.time() - self._silence_start) * 1000 >= self.silence_threshold_ms:
                        # 800ms of silence after speech → end of utterance
                        self.reset()
                        return "end"

        return "silence"

    def reset(self):
        self._silence_start = None
        self._speech_detected = False
```

### Bandwidth & Resource Impact

```
┌──────────────────────────────────────────────────────────────────────┐
│           WAKE WORD MODE — RESOURCE IMPACT                           │
│                                                                      │
│  Audio stream (IDLE_LISTENING):                                      │
│  ├─ Format: Opus-encoded, 80ms frames                                │
│  ├─ Bitrate: ~24 kbps (same as normal recording)                     │
│  ├─ WiFi bandwidth: 0.024 Mbps (negligible on local network)         │
│  └─ ESP32 CPU: ~5% for Opus encoding (complexity=3)                  │
│                                                                      │
│  Server (wake word detection):                                       │
│  ├─ openWakeWord RAM: ~50MB (loaded once, shared across devices)     │
│  ├─ CPU per device: ~2% per Opus decode + model inference             │
│  ├─ Max devices before CPU concern: ~10 simultaneous                  │
│  └─ Detection latency: ~50ms                                         │
│                                                                      │
│  Total latency (wake word → child hears response):                   │
│  ├─ Wake word detection:    ~50ms                                     │
│  ├─ Network (wake_detected): ~20ms                                    │
│  ├─ Child speaks (variable): ~2000ms                                  │
│  ├─ VAD end-of-speech:      ~800ms (silence threshold)                │
│  ├─ STT:                    ~400ms                                    │
│  ├─ LLM first sentence:     ~200ms                                    │
│  ├─ TTS first chunk:        ~200ms                                    │
│  ├─ Network + buffer:       ~100ms                                    │
│  └─ TOTAL (after child stops speaking): ~1700ms                       │
│     (vs ~900ms with button — 800ms extra from VAD silence detection)  │
│                                                                      │
│  Power impact on ESP32:                                               │
│  ├─ IDLE (no wake word):       ~80mA                                  │
│  ├─ IDLE_LISTENING (wake word): ~120mA (+50% from mic + Opus + WiFi) │
│  └─ Battery life impact: significant for battery-powered toys.        │
│     Recommendation: USB-powered preferred, or add sleep timer.        │
└──────────────────────────────────────────────────────────────────────┘
```

### Parental Dashboard — Wake Word Settings

Added to the `/dashboard/settings` page:

```
┌──────────────────────────────────────────────────────────┐
│  ⚙️ Parental Controls                                    │
│                                                          │
│  Interaction Mode                             (v3.1)     │
│  ├─ Wake word enabled:   [✓]                             │
│  ├─ Wake word:          [ Hey Buddy     ] ▼              │
│  │                      (Hey Buddy / Hey Luna / Custom)  │
│  ├─ Sensitivity:        [████████░░] 0.7                 │
│  │                      (lower = more sensitive)         │
│  └─ Always require button: [ ]                           │
│     (if checked, disables wake word entirely)            │
│                                                          │
│  ...existing settings...                                 │
└──────────────────────────────────────────────────────────┘
```

### Database Schema Addition

```sql
-- Add to parental_settings table (v3.1)
ALTER TABLE parental_settings ADD COLUMN wake_word_enabled INTEGER DEFAULT 1;
ALTER TABLE parental_settings ADD COLUMN wake_word_sensitivity REAL DEFAULT 0.7;
-- Note: wake word keyword is derived from the assigned persona's name.
-- "Hey Buddy" for Buddy Bear, "Hey Luna" for Luna Astronaut, etc.
-- Custom wake words require training a new openWakeWord model (~50 samples).
```

### WebSocket Protocol Updates (v3.1)

```json
// Server → ESP32 (new messages)
{"type": "session_ok", "persona": "Luna", "wake_word_enabled": true}
{"type": "wake_detected"}              // Wake word heard — start recording
{"type": "vad_end"}                    // Server-side VAD detected end-of-speech
{"type": "response_complete"}          // Resume idle listening after response

// ESP32 behavior change:
// When wake_word_enabled=true, ESP32 sends continuous Opus audio
// during IDLE_LISTENING state (same binary WS frames as recording, 
// but at 80ms intervals instead of 20ms for lower overhead)
```

### Trade-Offs & Final Design Decision

| Aspect | Button-Only (v3.0) | Hybrid (v3.1) |
|---|---|---|
| **UX for children** | ★★☆☆☆ Must press every time | ★★★★☆ Hands-free after wake word |
| **False positives** | ★★★★★ Zero | ★★★★☆ Rare (tunable threshold) |
| **Latency** | ~900ms | ~1700ms (800ms extra from VAD) |
| **ESP32 complexity** | Low | Medium (state machine + idle stream) |
| **Server CPU** | Zero idle load | ~2% per idle device |
| **Battery life** | Good | Reduced (~50% more power during idle) |
| **Reliability** | Highest (mechanical) | High (button always fallback) |

> **Decision**: Ship with hybrid mode. Button is always the primary — it's faster (900ms vs 1700ms)
> and more reliable. Wake word is an opt-in enhancement that parents enable for hands-free play.
> The button-always-works invariant means wake word bugs can never brick the interaction.

### Requirements Checklist (v3.1)

```
 server-python/
 ├── requirements.txt additions:
 │   openwakeword>=0.6.0     # Wake word detection
 │   webrtcvad>=2.0.10       # Voice Activity Detection for end-of-speech
 │
 ├── services/
 │   ├── wake_word_service.py  [NEW] WakeWordDetector class
 │   └── vad_service.py        [NEW] ServerVAD class
 │
 └── ws_handler.py             [UPDATE] Add idle listening + wake word flow

 firmware-arduino/
 └── src/
     ├── wake_word_relay.h/cpp  [NEW] Idle audio streaming
     ├── main.cpp               [UPDATE] Interaction state machine
     └── config.h               [UPDATE] Add WAKE_WORD_* constants
```


```sql
-- Core Auth
CREATE TABLE IF NOT EXISTS auth (
    user_id TEXT PRIMARY KEY,
    password_hash TEXT NOT NULL,  -- bcrypt
    FOREIGN KEY (user_id) REFERENCES profiles(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS profiles (
    id TEXT PRIMARY KEY,
    username TEXT UNIQUE NOT NULL,
    email TEXT UNIQUE NOT NULL,
    role TEXT DEFAULT 'parent' CHECK(role IN ('parent', 'child')),
    created_at TEXT DEFAULT CURRENT_TIMESTAMP
);

-- Devices
CREATE TABLE IF NOT EXISTS devices (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    name TEXT NOT NULL,
    device_type TEXT DEFAULT 'esp32-s3',
    persona_id TEXT,                         -- Assigned persona
    is_active INTEGER DEFAULT 1,
    last_seen TEXT,
    api_key TEXT UNIQUE NOT NULL,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES profiles(id) ON DELETE CASCADE,
    FOREIGN KEY (persona_id) REFERENCES personas(id) ON DELETE SET NULL
);

-- Personas (replaces agents table)
CREATE TABLE IF NOT EXISTS personas (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT,
    system_prompt TEXT NOT NULL,
    tone_rules TEXT DEFAULT '',
    behavior_rules TEXT DEFAULT '',
    voice_id TEXT DEFAULT 'alba',
    max_response_tokens INTEGER DEFAULT 128,
    temperature REAL DEFAULT 0.7,
    is_default INTEGER DEFAULT 0,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (user_id) REFERENCES profiles(id) ON DELETE CASCADE
);

-- Memory — Long-term facts
CREATE TABLE IF NOT EXISTS memory_facts (
    id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    fact TEXT NOT NULL,
    source_conversation_id TEXT,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (device_id) REFERENCES devices(id) ON DELETE CASCADE
);

-- Conversations
CREATE TABLE IF NOT EXISTS conversations (
    id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    device_id TEXT,
    persona_id TEXT,
    summary TEXT DEFAULT '',                 -- Rolling summary for memory
    started_at TEXT DEFAULT CURRENT_TIMESTAMP,
    ended_at TEXT,
    duration_seconds INTEGER,
    message_count INTEGER DEFAULT 0,
    FOREIGN KEY (user_id) REFERENCES profiles(id) ON DELETE CASCADE
);

-- Messages
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    conversation_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK(role IN ('user', 'assistant')),
    content TEXT NOT NULL,
    audio_duration_ms INTEGER,
    created_at TEXT DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (conversation_id) REFERENCES conversations(id) ON DELETE CASCADE
);

-- Parental Controls
CREATE TABLE IF NOT EXISTS parental_settings (
    user_id TEXT PRIMARY KEY,
    max_session_minutes INTEGER DEFAULT 30,
    daily_limit_minutes INTEGER DEFAULT 120,
    content_filter_level TEXT DEFAULT 'strict',
    blocked_topics TEXT DEFAULT '[]',        -- JSON array of custom blocked topics
    redirect_message TEXT DEFAULT 'Let''s talk about something fun instead!',
    allowed_hours_start TEXT DEFAULT '08:00',
    allowed_hours_end TEXT DEFAULT '20:00',
    notify_on_block INTEGER DEFAULT 1,
    FOREIGN KEY (user_id) REFERENCES profiles(id) ON DELETE CASCADE
);

-- Indexes
CREATE INDEX IF NOT EXISTS idx_devices_user ON devices(user_id);
CREATE INDEX IF NOT EXISTS idx_personas_user ON personas(user_id);
CREATE INDEX IF NOT EXISTS idx_memory_device ON memory_facts(device_id);
CREATE INDEX IF NOT EXISTS idx_conversations_user ON conversations(user_id);
CREATE INDEX IF NOT EXISTS idx_messages_conversation ON messages(conversation_id);
```

---

## 10. Tech Stack (Final)

| Component | Technology | Latency Contribution |
|---|---|---|
| **Backend** | Python 3.11+ / aiohttp | — (orchestrator) |
| **Database** | SQLite (WAL mode) | ~1ms per query |
| **Frontend** | Next.js 14, TypeScript | — |
| **STT** | faster-whisper (base, int8) | ~400ms |
| **LLM (conversation)** | Ollama (qwen3:0.5b, streaming) | ~200ms first sentence |
| **LLM (utility)** | Ollama (qwen3:1.5b, async) | Not on critical path |
| **TTS** | Kyutai Pocket TTS (`uvx pocket-tts serve`) | ~200ms first chunk |
| **Audio Codec** | Opus (ESP32 → Server) + opuslib decode | ~20ms decode |
| **Wake Word** | openWakeWord (server-side, ONNX) (v3.1) | ~50ms detection |
| **VAD** | webrtcvad (server-side, for wake word flow) (v3.1) | ~5ms per frame |
| **Auth** | bcrypt + JWT | — |
| **IoT** | ESP32-S3 / PlatformIO / Arduino | — |
| **Logging** | Python `logging` + `RotatingFileHandler` | — |

---

## 11. Performance Optimization

### Latency Reduction Techniques

| Technique | Impact | Where |
|---|---|---|
| **Sentence-level streaming** | −2000ms vs wait-for-full | LLM → TTS |
| **VAD pre-filtering** | −200ms (skip silent audio) | STT |
| **int8 quantization** | −300ms (faster whisper inference) | STT |
| **Greedy decoding** (beam=1) | −100ms | STT |
| **Small model** (qwen3:0.5b) | −500ms vs 3B model | LLM |
| **PCM format** (no encoding overhead) | −50ms vs WAV/MP3 | TTS |
| **Ring buffer + pre-fill** | −100ms perceived (smooth start) | ESP32 |
| **Persistent HTTP sessions** | −30ms per request | TTS, LLM |
| **In-process STT** | −20ms (no network hop) | STT |

### Resource Usage (Estimated)

| Service | RAM | CPU | Notes |
|---|---|---|---|
| Python backend | ~200MB | Low | Async, mostly I/O bound |
| faster-whisper (base, int8) | ~150MB | Medium burst | Only during transcription |
| Ollama (qwen3:0.5b) | ~500MB | Medium burst | Real-time conversation |
| Ollama (qwen3:1.5b) | ~1GB | Medium burst | Async utility tasks only |
| Pocket TTS | ~200MB | Medium burst | Only during synthesis |
| SQLite | ~5MB | Negligible | WAL mode enabled |
| **Total** | **~2GB** | | Runs on any modern laptop/PC |

---

## 12. Graceful Degradation & Fault Tolerance

> **Principle**: The toy must NEVER go silent. If any service fails, the child hears a friendly fallback — not silence.

### 12.1 Service Health Monitor

```python
import asyncio
import logging

logger = logging.getLogger("health")

class ServiceHealth:
    """Monitors STT, LLM, and TTS services. Runs periodic health checks."""

    def __init__(self):
        self.status = {
            "stt": {"healthy": False, "last_check": None, "error": None},
            "llm": {"healthy": False, "last_check": None, "error": None},
            "tts": {"healthy": False, "last_check": None, "error": None},
        }

    async def check_stt(self) -> bool:
        """Verify faster-whisper model is loaded and can transcribe."""
        try:
            # Transcribe 1 second of silence — should return empty string
            silence = b'\x00' * 32000  # 1s of 16kHz 16-bit silence
            result = await stt_service.transcribe(silence)
            self.status["stt"] = {"healthy": True, "last_check": now(), "error": None}
            return True
        except Exception as e:
            self.status["stt"] = {"healthy": False, "last_check": now(), "error": str(e)}
            logger.error(f"STT health check failed: {e}")
            return False

    async def check_llm(self) -> bool:
        """Verify Ollama is running and model is loaded."""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{OLLAMA_URL}/api/tags", timeout=5) as resp:
                    data = await resp.json()
                    models = [m["name"] for m in data.get("models", [])]
                    has_model = any("qwen3" in m for m in models)
                    self.status["llm"] = {"healthy": has_model, "last_check": now(), "error": None}
                    return has_model
        except Exception as e:
            self.status["llm"] = {"healthy": False, "last_check": now(), "error": str(e)}
            logger.error(f"LLM health check failed: {e}")
            return False

    async def check_tts(self) -> bool:
        """Verify Pocket TTS server is responding."""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{POCKET_TTS_URL}/", timeout=5) as resp:
                    healthy = resp.status == 200
                    self.status["tts"] = {"healthy": healthy, "last_check": now(), "error": None}
                    return healthy
        except Exception as e:
            self.status["tts"] = {"healthy": False, "last_check": now(), "error": str(e)}
            logger.error(f"TTS health check failed: {e}")
            return False

    async def run_periodic_checks(self, interval_seconds: int = 30):
        """Background task: check all services every 30 seconds."""
        while True:
            await asyncio.gather(
                self.check_stt(),
                self.check_llm(),
                self.check_tts(),
            )
            logger.info(f"Health: STT={self.status['stt']['healthy']} "
                        f"LLM={self.status['llm']['healthy']} "
                        f"TTS={self.status['tts']['healthy']}")
            await asyncio.sleep(interval_seconds)

    def get_status(self) -> dict:
        """Returns full health status (exposed via GET /api/health)."""
        return self.status
```

### 12.2 Pre-Recorded Fallback Audio

Store fallback audio files on the server. When a service fails, send the appropriate pre-recorded clip instead of silence.

```
server-python/
└── fallback_audio/
    ├── service_down.pcm       "I'm feeling a bit sleepy right now. Let's talk again in a minute!"
    ├── stt_failed.pcm         "Hmm, I couldn't hear you clearly. Can you try again?"
    ├── llm_failed.pcm         "My brain is taking a little nap. Try asking me again!"
    ├── tts_failed.pcm         "I know the answer but I lost my voice! Give me a moment."
    ├── content_blocked.pcm    "Let's talk about something fun instead!"
    └── session_expired.pcm    "Great talking to you! Time for a break. See you later!"
```

**Generation**: Pre-generate all fallback clips on first startup using Pocket TTS:
```python
async def generate_fallback_audio():
    """Generate fallback PCM files on first run (if they don't exist)."""
    fallbacks = {
        "service_down": "I'm feeling a bit sleepy right now. Let's talk again in a minute!",
        "stt_failed": "Hmm, I couldn't hear you clearly. Can you try again?",
        "llm_failed": "My brain is taking a little nap. Try asking me again!",
        "tts_failed": "I know the answer but I lost my voice! Give me a moment.",
        "content_blocked": "Let's talk about something fun instead!",
        "session_expired": "Great talking to you! Time for a break. See you later!",
    }
    for name, text in fallbacks.items():
        path = f"fallback_audio/{name}.pcm"
        if not os.path.exists(path):
            audio = await tts_service.synthesize_full(text)
            with open(path, "wb") as f:
                f.write(audio)
            logger.info(f"Generated fallback audio: {path}")
```

### 12.3 Failure Routing System

```
┌─────────────────────────────────────────────────────────────────────────┐
│                    FAILURE ROUTING DECISION TREE                        │
│                                                                        │
│  Audio arrives from ESP32                                              │
│  │                                                                    │
│  ├─► Is STT healthy?                                                  │
│  │   ├─ NO  → Send fallback: "stt_failed.pcm" → Log error             │
│  │   └─ YES → Transcribe audio                                        │
│  │       │                                                             │
│  │       ├─► Is transcript empty? (silence / noise)                    │
│  │       │   └─ YES → Send fallback: "stt_failed.pcm"                  │
│  │       │                                                             │
│  │       ├─► Content filter blocks user input?                         │
│  │       │   └─ YES → Send fallback: "content_blocked.pcm" → Log       │
│  │       │                                                             │
│  │       └─► Is LLM healthy?                                          │
│  │           ├─ NO  → Send fallback: "llm_failed.pcm" → Log            │
│  │           └─ YES → Stream LLM response                              │
│  │               │                                                     │
│  │               ├─► LLM returns error mid-stream?                     │
│  │               │   └─ YES → Send partial response + "llm_failed.pcm" │
│  │               │                                                     │
│  │               ├─► Content filter blocks LLM sentence?               │
│  │               │   └─ YES → Send "content_blocked.pcm" → Stop gen    │
│  │               │                                                     │
│  │               └─► Is TTS healthy?                                   │
│  │                   ├─ NO  → Send transcript as text to dashboard      │
│  │                   │        + "tts_failed.pcm" → Log                  │
│  │                   └─ YES → Stream TTS audio to ESP32 ✅              │
│  │                       │                                              │
│  │                       └─► TTS fails mid-stream?                     │
│  │                           └─ YES → Send partial audio played so far  │
│  │                                    + "tts_failed.pcm" for remainder  │
│  │                                                                     │
│  └─► Session time limit reached?                                       │
│      └─ YES → Send "session_expired.pcm" → End session                 │
└─────────────────────────────────────────────────────────────────────────┘
```

### 12.4 Implementation in Pipeline

```python
async def process_utterance_safe(self, audio_buffer, session, device_ws, monitor_ws=None):
    """Fault-tolerant wrapper around the streaming pipeline."""
    
    try:
        # Stage 1: STT
        if not self.health.status["stt"]["healthy"]:
            await self._send_fallback(device_ws, "stt_failed")
            return
        
        try:
            user_text = await self.stt.transcribe(audio_buffer)
        except Exception as e:
            logger.error(f"STT failed: {e}")
            self.health.status["stt"]["healthy"] = False
            await self._send_fallback(device_ws, "stt_failed")
            return
        
        if not user_text or len(user_text.strip()) < 2:
            await self._send_fallback(device_ws, "stt_failed")
            return

        # Stage 2: LLM
        if not self.health.status["llm"]["healthy"]:
            await self._send_fallback(device_ws, "llm_failed")
            return
        
        full_response = ""
        try:
            async for sentence in self.llm.generate_streamed(user_text, ...):
                # Content filter
                filtered, blocked = content_filter.filter_sentence(sentence)
                if blocked:
                    await self._send_fallback(device_ws, "content_blocked")
                    break
                
                full_response += sentence + " "
                
                # Stage 3: TTS
                if not self.health.status["tts"]["healthy"]:
                    # Text fallback — send transcript to dashboard, play stored fallback
                    await device_ws.send_json({"type": "transcript", "role": "assistant", "text": sentence})
                    await self._send_fallback(device_ws, "tts_failed")
                    break
                
                try:
                    async for chunk in self.tts.synthesize_streamed(sentence):
                        await device_ws.send_bytes(chunk)
                except Exception as e:
                    logger.error(f"TTS failed mid-stream: {e}")
                    self.health.status["tts"]["healthy"] = False
                    await self._send_fallback(device_ws, "tts_failed")
                    break

        except Exception as e:
            logger.error(f"LLM failed mid-stream: {e}")
            self.health.status["llm"]["healthy"] = False
            if full_response:  # Partial response was already played
                await self._send_fallback(device_ws, "llm_failed")
            else:
                await self._send_fallback(device_ws, "llm_failed")
            return

    except Exception as e:
        # Catch-all: something completely unexpected
        logger.critical(f"Pipeline catastrophic failure: {e}", exc_info=True)
        await self._send_fallback(device_ws, "service_down")

async def _send_fallback(self, ws, fallback_name: str):
    """Send a pre-recorded PCM fallback clip via WebSocket."""
    path = f"fallback_audio/{fallback_name}.pcm"
    if os.path.exists(path):
        with open(path, "rb") as f:
            data = f.read()
        # Send in 4KB chunks to match normal streaming pattern
        for i in range(0, len(data), 4096):
            await ws.send_bytes(data[i:i+4096])
    else:
        logger.error(f"Fallback audio not found: {path}")
```

### 12.5 Structured Logging

```python
# config.py — logging setup
import logging
from logging.handlers import RotatingFileHandler

def setup_logging():
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-7s | %(name)-15s | %(message)s"
    )

    # Console handler
    console = logging.StreamHandler()
    console.setLevel(logging.INFO)
    console.setFormatter(formatter)

    # File handler (10MB, 5 backups)
    file_handler = RotatingFileHandler(
        "server.log", maxBytes=10_000_000, backupCount=5
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)

    root = logging.getLogger()
    root.setLevel(logging.DEBUG)
    root.addHandler(console)
    root.addHandler(file_handler)

# Log levels by component:
# DEBUG   — audio byte counts, raw WS frames, DB queries
# INFO    — transcripts, session start/end, persona loaded
# WARNING — content filter blocks, session time warnings
# ERROR   — service failures, STT/LLM/TTS errors
# CRITICAL — pipeline catastrophic failure, unrecoverable errors
```

---

## 13. Audio Codec Flow

> **Critical clarification**: The full encode/decode chain from ESP32 mic to ESP32 speaker.

### 13.1 End-to-End Audio Data Flow

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                    COMPLETE AUDIO CODEC PIPELINE                             │
│                                                                             │
│  ┌─────────────────────────── ESP32 (RECORD) ─────────────────────────────┐ │
│  │                                                                        │ │
│  │  INMP441 Mic ──I2S──► Raw PCM (16kHz, 16-bit, mono)                   │ │
│  │                           │                                            │ │
│  │                       Opus Encoder (opus_encode)                       │ │
│  │                           │                                            │ │
│  │                       Opus frames (120-byte packets)                   │ │
│  │                           │                                            │ │
│  │                       WebSocket binary frame ──────────────────────►   │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                                    │                                        │
│                                    ▼                                        │
│  ┌──────────────────────── PYTHON BACKEND ────────────────────────────────┐ │
│  │                                                                        │ │
│  │  WS receives Opus frames                                              │ │
│  │       │                                                                │ │
│  │       ▼                                                                │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  Opus Decoder (opuslib / pyogg)     │                              │ │
│  │  │  opus_decode(frame) → PCM bytes     │                              │ │
│  │  │  Accumulate in audio_buffer         │                              │ │
│  │  └─────────────────────────────────────┘                              │ │
│  │       │                                                                │ │
│  │       ▼ (on "stop_listen")                                            │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  PCM buffer → numpy float32 array   │                              │ │
│  │  │  audio / 32768.0 (normalize)        │                              │ │
│  │  └─────────────────────────────────────┘                              │ │
│  │       │                                                                │ │
│  │       ▼                                                                │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  faster-whisper STT                 │  ← Input: float32 numpy     │ │
│  │  │  → "Tell me about dinosaurs"        │  ← Output: text string      │ │
│  │  └─────────────────────────────────────┘                              │ │
│  │       │                                                                │ │
│  │       ▼                                                                │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  Ollama LLM (streaming)             │  ← Input: text + context    │ │
│  │  │  → sentences streamed out           │  ← Output: sentence chunks  │ │
│  │  └─────────────────────────────────────┘                              │ │
│  │       │ (per sentence)                                                 │ │
│  │       ▼                                                                │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  Pocket TTS (streaming)             │  ← Input: sentence text     │ │
│  │  │  → PCM audio chunks (16kHz, 16-bit) │  ← Output: raw PCM bytes    │ │
│  │  └─────────────────────────────────────┘                              │ │
│  │       │                                                                │ │
│  │       ▼                                                                │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  Send PCM directly via WebSocket    │  ← NO re-encoding needed    │ │
│  │  │  (binary frames, 4KB chunks)        │  ← ESP32 plays raw PCM      │ │
│  │  └─────────────────────────────────────┘                              │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
│                                    │                                        │
│                                    ▼                                        │
│  ┌─────────────────────────── ESP32 (PLAYBACK) ──────────────────────────┐ │
│  │                                                                        │ │
│  │  WS receives PCM chunks (binary)                                      │ │
│  │       │                                                                │ │
│  │       ▼                                                                │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  Write to Ring Buffer (16KB)        │  No decoding needed!         │ │
│  │  └─────────────────────────────────────┘                              │ │
│  │       │                                                                │ │
│  │       ▼ (when buffer ≥ 25% full)                                      │ │
│  │  ┌─────────────────────────────────────┐                              │ │
│  │  │  I2S DMA output → MAX98357A DAC     │  Direct PCM → speaker       │ │
│  │  │  (16kHz, 16-bit, mono)              │                              │ │
│  │  └─────────────────────────────────────┘                              │ │
│  │                                                                        │ │
│  │  🔊 Audio plays through speaker!                                      │ │
│  └────────────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 13.2 Why Opus for Upload, Raw PCM for Download?

| Direction | Codec | Reason |
|---|---|---|
| **ESP32 → Server** (upload) | **Opus** | WiFi bandwidth is limited. PCM at 16kHz/16bit = 256 kbps. Opus compresses to ~24 kbps (10x savings). Critical for stable streaming. |
| **Server → ESP32** (download) | **Raw PCM** | Server has plenty of bandwidth on local network. Avoiding Opus encoding saves ~20ms latency. ESP32 can play PCM directly via I2S DMA without CPU-intensive decoding. |

### 13.3 Opus Implementation Details

**ESP32 Side (Encoding)**:
```cpp
#include <opus.h>

// Initialize encoder (once in setup)
OpusEncoder* encoder;
int error;
encoder = opus_encoder_create(16000, 1, OPUS_APPLICATION_VOIP, &error);
opus_encoder_ctl(encoder, OPUS_SET_BITRATE(24000));     // 24 kbps
opus_encoder_ctl(encoder, OPUS_SET_COMPLEXITY(3));       // Low CPU (range 0-10)
opus_encoder_ctl(encoder, OPUS_SET_SIGNAL(OPUS_SIGNAL_VOICE));

// In recording task — encode 20ms frames
#define FRAME_SIZE 320  // 20ms at 16kHz = 320 samples
int16_t pcm_buffer[FRAME_SIZE];
uint8_t opus_buffer[120];  // Max Opus frame size for 20ms

size_t readMicFrame() {
    i2s_read(I2S_MIC_PORT, pcm_buffer, FRAME_SIZE * 2, &bytes_read, portMAX_DELAY);
    int encoded_bytes = opus_encode(encoder, pcm_buffer, FRAME_SIZE, opus_buffer, 120);
    return encoded_bytes;  // Send opus_buffer[0..encoded_bytes] via WS
}
```

**Server Side (Decoding)**:
```python
# requirements.txt addition:
# opuslib>=3.0.0   (or: pyogg)

import opuslib

class OpusDecoder:
    def __init__(self, sample_rate=16000, channels=1):
        self.decoder = opuslib.Decoder(sample_rate, channels)

    def decode_frame(self, opus_bytes: bytes) -> bytes:
        """Decode single Opus frame → PCM bytes."""
        pcm = self.decoder.decode(opus_bytes, frame_size=320)  # 20ms frame
        return pcm  # Returns 640 bytes (320 samples × 2 bytes)

# In WebSocket handler:
opus_decoder = OpusDecoder()
audio_buffer = bytearray()

async for msg in ws:
    if msg.type == aiohttp.WSMsgType.BINARY:
        pcm_chunk = opus_decoder.decode_frame(msg.data)
        audio_buffer.extend(pcm_chunk)
    elif msg.type == aiohttp.WSMsgType.TEXT:
        data = json.loads(msg.data)
        if data["type"] == "stop_listen":
            # audio_buffer now contains full PCM audio
            await pipeline.process_utterance(bytes(audio_buffer), ...)
            audio_buffer.clear()
```

### 13.4 Audio Format Summary

| Location | Format | Rate | Depth | Channels | Notes |
|---|---|---|---|---|---|
| INMP441 mic output | PCM | 16 kHz | 16-bit | Mono | Raw I2S |
| ESP32 → WS (upload) | Opus | 16 kHz | — | Mono | 20ms frames, ~24 kbps |
| Server audio buffer | PCM | 16 kHz | 16-bit | Mono | After Opus decode |
| faster-whisper input | float32 | 16 kHz | — | Mono | PCM / 32768.0 |
| Pocket TTS output | PCM | 16 kHz | 16-bit | Mono | Chunked streaming |
| WS → ESP32 (download) | PCM | 16 kHz | 16-bit | Mono | Direct, no encoding |
| MAX98357A DAC input | PCM | 16 kHz | 16-bit | Mono | I2S DMA playback |

---

## 14. Dual-Model Strategy

> **Principle**: Use the fastest model for real-time conversation. Use a smarter model for background tasks where latency doesn't matter.

### 14.1 Two Models, Two Purposes

```
┌─────────────────────────────────────────────────────────────────────┐
│                    DUAL-MODEL ARCHITECTURE                         │
│                                                                    │
│  ┌── REAL-TIME PATH (latency-critical) ──────────────────────────┐│
│  │                                                                ││
│  │  User speaks → STT → qwen3:0.5b (streaming) → TTS → Speaker  ││
│  │                                                                ││
│  │  Latency budget: < 200ms for first sentence                   ││
│  │  Runs synchronously during conversation                        ││
│  │  Model: qwen3:0.5b (~500MB RAM, fastest possible)             ││
│  └────────────────────────────────────────────────────────────────┘│
│                                                                    │
│  ┌── BACKGROUND PATH (quality-critical) ─────────────────────────┐│
│  │                                                                ││
│  │  Triggered AFTER session ends (no user waiting):              ││
│  │                                                                ││
│  │  1. Fact Extraction                                           ││
│  │     Input: full conversation transcript                       ││
│  │     Model: qwen3:1.5b (better reasoning, 3x more params)     ││
│  │     Output: list of key facts about the child                 ││
│  │     Example: "Child is named Aarav, age 6, loves dinosaurs"   ││
│  │                                                                ││
│  │  2. Conversation Summarization                                ││
│  │     Input: rolling summary + evicted messages                 ││
│  │     Model: qwen3:1.5b                                         ││
│  │     Output: 2-3 sentence summary                              ││
│  │                                                                ││
│  │  3. Fact Deduplication                                        ││
│  │     Input: new facts + existing facts                         ││
│  │     Model: qwen3:1.5b                                         ││
│  │     Output: merged, deduplicated fact list                    ││
│  │                                                                ││
│  │  Latency: doesn't matter (runs async, 2-5 seconds is fine)   ││
│  │  Model: qwen3:1.5b (~1GB RAM, better quality)                ││
│  └────────────────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────────────────┘
```

### 14.2 Ollama Multi-Model Setup

```bash
# Download both models
ollama pull qwen3:0.5b         # ~400MB, for real-time conversation
ollama pull qwen3:1.5b         # ~1GB, for background utility tasks

# Ollama runs both models from the same server on :11434
# Models are loaded/unloaded on demand (Ollama handles memory management)
```

### 14.3 Implementation

```python
class LLMService:
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.conversation_model = "qwen3:0.5b"   # Fast, real-time
        self.utility_model = "qwen3:1.5b"         # Smart, async

    async def generate_streamed(self, user_text, system_prompt, history, **kwargs):
        """Real-time conversation — uses 0.5b model."""
        # ... (same as before, uses self.conversation_model)

    async def extract_facts(self, transcript: list[dict]) -> list[str]:
        """Background task — uses 1.5b model for better quality."""
        prompt = f"""Analyze this conversation between a child and an AI toy.
Extract key facts about the child (name, age, interests, fears, favorites).
Return ONLY a JSON array of fact strings. Be precise and concise.

Conversation:
{json.dumps(transcript, indent=2)}

Facts:"""
        response = await self.generate_single(
            prompt, model=self.utility_model, max_tokens=200
        )
        try:
            return json.loads(response)
        except json.JSONDecodeError:
            # Fallback: split by newlines
            return [line.strip("- ") for line in response.strip().split("\n") if line.strip()]

    async def summarize(self, current_summary: str, new_messages: list[dict]) -> str:
        """Background task — uses 1.5b model for better summarization."""
        prompt = f"""Current summary: {current_summary}

New messages to incorporate:
{json.dumps(new_messages, indent=2)}

Write an updated 2-3 sentence summary. Focus on key topics and important details."""
        return await self.generate_single(
            prompt, model=self.utility_model, max_tokens=100
        )

    async def deduplicate_facts(self, existing: list[str], new: list[str]) -> list[str]:
        """Background task — uses 1.5b model to merge and dedup facts."""
        prompt = f"""Existing facts about a child:
{json.dumps(existing)}

New facts extracted from latest conversation:
{json.dumps(new)}

Merge these into a single deduplicated list. Remove duplicates and near-duplicates.
Update existing facts if new information contradicts or refines them.
Return ONLY a JSON array of strings."""
        response = await self.generate_single(
            prompt, model=self.utility_model, max_tokens=300
        )
        try:
            return json.loads(response)
        except json.JSONDecodeError:
            return existing + new  # Fallback: just concatenate
```

### 14.4 When Each Model Runs

```
┌──────────────────────────────────────────────────────────────────┐
│                    MODEL EXECUTION TIMELINE                      │
│                                                                  │
│  Session Active (child is talking):                              │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━                  │
│  │ qwen3:0.5b │ active  │ streaming sentences to TTS            │
│  │ qwen3:1.5b │ idle    │ NOT loaded (saves RAM)                │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━                  │
│                                                                  │
│  Session Ends (child stops / timeout):                           │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━                  │
│  │ qwen3:0.5b │ idle    │ unloaded by Ollama to free RAM        │
│  │ qwen3:1.5b │ active  │ running fact extraction + summarize  │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━                  │
│                                                                  │
│  Background work complete (~5-10 seconds):                       │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━                  │
│  │ qwen3:0.5b │ idle    │ ready for next session                │
│  │ qwen3:1.5b │ idle    │ unloaded by Ollama                   │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━                  │
│                                                                  │
│  KEY: Models are never loaded simultaneously →                   │
│       Peak RAM stays at ~1.2GB (not 2GB)                        │
└──────────────────────────────────────────────────────────────────┘
```

### 14.5 Quality Comparison

| Task | qwen3:0.5b (old) | qwen3:1.5b (new) |
|---|---|---|
| **Fact extraction** | Often misses subtle facts, may hallucinate | Reliably extracts 3-5 key facts per session |
| **Summarization** | Generic summaries, loses detail | Preserves important context, better prose |
| **Deduplication** | ❌ Not possible (too dumb) | ✅ Accurately merges similar facts |
| **Latency** | ~200ms | ~500ms (but runs async — doesn't matter) |
| **RAM** | 500MB | 1GB (but never concurrent with 0.5b) |

---

## 15. Implementation Phases (From Scratch)

> Every file listed below is built **new from scratch**. The old `db.py`, `main.py`, `local_ai.py`, and frontend pages will be completely replaced — not patched.

---

### Phase 1: Project Skeleton & Configuration
**Goal**: Clean slate — set up project structure, dependencies, and config for all three components.

#### 1.1 Backend — Clean the slate
```
server-python/
├── config.py             [NEW] Central configuration (ports, URLs, secrets)
├── main.py               [REWRITE] App entry with aiohttp + CORS + routes
├── db.py                 [REWRITE] New schema (personas, memory, parental)
├── auth.py               [NEW] bcrypt hashing + JWT token create/verify
├── routes/               [NEW] Split route handlers into modules
│   ├── __init__.py
│   ├── auth_routes.py    [NEW] POST /register, /login
│   ├── device_routes.py  [NEW] CRUD /devices
│   ├── persona_routes.py [NEW] CRUD /personas
│   ├── settings_routes.py[NEW] GET/PUT /settings (parental)
│   ├── memory_routes.py  [NEW] GET/PUT/DELETE /memory/facts
│   └── conversation_routes.py [NEW] GET /conversations, /messages
├── services/             [NEW] AI pipeline services
│   ├── __init__.py
│   ├── stt_service.py    [NEW] Phase 2
│   ├── llm_service.py    [NEW] Phase 2
│   ├── tts_service.py    [NEW] Phase 2
│   ├── pipeline.py       [NEW] Phase 2
│   └── content_filter.py [NEW] Phase 3
├── session_manager.py    [NEW] Multi-device session state
├── memory.py             [NEW] Phase 3
├── ws_handler.py         [NEW] WebSocket handler (device + monitor)
├── requirements.txt      [REWRITE] All dependencies
├── seed_personas.py      [NEW] Pre-built personas loader
└── tests/                [NEW] Phase 8
    ├── __init__.py
    ├── test_db.py
    ├── test_auth.py
    ├── test_pipeline.py
    ├── test_content_filter.py
    └── test_memory.py
```

**Steps:**
- [ ] Delete old `local_ai.py` (replaced by `services/`)
- [ ] Create `config.py`:  
  ```python
  # All configurable values in one place
  SERVER_HOST = "0.0.0.0"
  SERVER_PORT = 8080
  OLLAMA_URL = "http://localhost:11434"
  POCKET_TTS_URL = "http://localhost:8000"
  DB_PATH = "localai_toy.db"
  JWT_SECRET = "change-me-in-production"
  JWT_EXPIRY_HOURS = 24
  WHISPER_MODEL = "base"
  WHISPER_COMPUTE_TYPE = "int8"
  DEFAULT_LLM_MODEL = "qwen3:0.5b"
  MAX_RESPONSE_TOKENS = 150
  ```
- [ ] Create `requirements.txt`:
  ```
  aiohttp>=3.9.0
  aiohttp-cors>=0.7.0
  numpy>=1.24.0
  faster-whisper>=1.0.0
  bcrypt>=4.1.0
  PyJWT>=2.8.0
  ```
- [ ] Create empty `routes/__init__.py`, `services/__init__.py`, `tests/__init__.py`

#### 1.2 Frontend — Clean the slate
```
frontend-nextjs/
├── package.json           [REWRITE] Remove supabase, add dependencies
├── next.config.js         [DONE] Already cleaned
├── .env.local             [DONE] Already points to localhost:8080
├── tsconfig.json          [KEEP]
├── src/
│   ├── app/
│   │   ├── globals.css    [REWRITE] Full design system from scratch
│   │   ├── layout.tsx     [REWRITE] Root layout with sidebar navigation
│   │   ├── page.tsx       [REWRITE] Landing page
│   │   ├── login/page.tsx [REWRITE] Login with JWT
│   │   ├── signup/page.tsx[REWRITE] Signup
│   │   ├── dashboard/
│   │   │   ├── page.tsx        [REWRITE] Overview with stats
│   │   │   ├── layout.tsx      [NEW] Dashboard sidebar layout
│   │   │   ├── devices/page.tsx[NEW] Device management
│   │   │   ├── personas/page.tsx[NEW] Persona CRUD
│   │   │   ├── history/page.tsx [NEW] Conversation transcripts
│   │   │   ├── settings/page.tsx[NEW] Parental controls
│   │   │   └── live/page.tsx    [NEW] Live monitor
│   │   └── chat/page.tsx  [REWRITE] Browser voice chat
│   ├── lib/
│   │   ├── api.ts         [REWRITE] All API functions with JWT auth headers
│   │   └── auth.ts        [NEW] Token storage, auth guard, logout
│   └── components/        [NEW]
│       ├── Sidebar.tsx     [NEW] Dashboard navigation sidebar
│       ├── DeviceCard.tsx  [NEW] Device display card
│       ├── PersonaForm.tsx [NEW] Create/edit persona form
│       ├── TranscriptView.tsx [NEW] Message transcript display
│       └── AudioVisualizer.tsx [NEW] Mic input visualizer
```

**Steps:**
- [ ] Update `package.json` — remove supabase, keep next/react/typescript
- [ ] Delete `src/lib/supabase.ts` (already done)
- [ ] Create empty placeholder files for all new pages

#### 1.3 Firmware — Plan the rewrite
```
firmware-arduino/
├── platformio.ini         [UPDATE] Verify libs, add LED lib
├── src/
│   ├── config.h           [NEW] Pin definitions, buffer sizes, constants
│   ├── main.cpp           [REWRITE] Clean setup/loop with task orchestration
│   ├── wifi_manager.h     [NEW] Header for wifi_manager
│   ├── wifi_manager.cpp   [REWRITE] Add server URL + port to captive portal
│   ├── audio_manager.h    [NEW] I2S + ring buffer + Opus codec header
│   ├── audio_manager.cpp  [NEW] Full audio I/O implementation
│   ├── ws_client.h        [NEW] WebSocket client header
│   ├── ws_client.cpp      [NEW] WS connect, reconnect, message handling
│   ├── led_manager.h      [NEW] LED status feedback header
│   └── led_manager.cpp    [NEW] LED patterns (pulse, solid, blink)
```

**Steps:**
- [ ] Create `config.h` with all pin definitions and constants
- [ ] Keep `platformio.ini` as-is (libs are correct)

**✅ Phase 1 Deliverable**: All directories and empty files exist. Config is in place. Running `python main.py` starts an empty aiohttp server on :8080 with CORS.

---

### Phase 2: Database Layer & Auth System
**Goal**: Complete database with all tables, migrations, auth with bcrypt+JWT, and all CRUD route handlers.

#### 2.1 `db.py` — Complete database from scratch
**Functions to implement:**
```python
# Schema
init_db()                              # Create ALL tables (auth, profiles, devices, 
                                       # personas, memory_facts, conversations, 
                                       # messages, parental_settings) + indexes

# Users
create_user(username, email, password_hash) -> str  # Returns user_id
get_user_by_email(email) -> dict | None
get_user_by_id(user_id) -> dict | None

# Devices  
create_device(user_id, name, device_type) -> dict   # Generates UUID + API key
get_user_devices(user_id) -> list[dict]
get_device(device_id) -> dict | None
update_device(device_id, **kwargs) -> dict
delete_device(device_id) -> bool
verify_api_key(api_key) -> dict | None              # Returns {device_id, user_id, persona_id}
update_device_last_seen(device_id)

# Personas
create_persona(user_id, name, system_prompt, ...) -> dict
get_user_personas(user_id) -> list[dict]
get_persona(persona_id) -> dict | None
update_persona(persona_id, **kwargs) -> dict
delete_persona(persona_id) -> bool
get_default_personas() -> list[dict]                 # Pre-built personas

# Parental Settings
get_parental_settings(user_id) -> dict
upsert_parental_settings(user_id, **kwargs) -> dict

# Memory Facts
create_fact(device_id, fact, conversation_id) -> dict
get_device_facts(device_id) -> list[dict]
update_fact(fact_id, fact) -> dict
delete_fact(fact_id) -> bool

# Conversations
create_conversation(user_id, device_id, persona_id) -> dict
end_conversation(conversation_id, duration_seconds)
update_conversation_summary(conversation_id, summary)
get_user_conversations(user_id, limit=50) -> list[dict]

# Messages
create_message(conversation_id, role, content, audio_duration_ms=None) -> dict
get_conversation_messages(conversation_id) -> list[dict]
```

- [ ] Write `db.py` with all functions above
- [ ] Use `sqlite3.Row` for dict-like access
- [ ] Use context manager for connections (no leaked connections)
- [ ] Run `init_db()` and verify all tables + indexes created

#### 2.2 `auth.py` — Authentication module
**Functions to implement:**
```python
hash_password(password: str) -> str                  # bcrypt
verify_password(password: str, hash: str) -> bool    # bcrypt
create_jwt(user_id: str) -> str                      # JWT with expiry
verify_jwt(token: str) -> str | None                 # Returns user_id or None
auth_middleware(handler)                              # aiohttp middleware decorator
```

- [ ] Write `auth.py`
- [ ] Test with: create user → login → get JWT → decode JWT → verify user_id matches

#### 2.3 Route handlers — All CRUD endpoints
Each route file follows the same pattern:
```python
# routes/auth_routes.py
async def register(request):    # POST /api/auth/register
async def login(request):       # POST /api/auth/login

# routes/device_routes.py  
async def register_device(request):   # POST /api/devices
async def list_devices(request):      # GET /api/devices?user_id=
async def update_device(request):     # PUT /api/devices/:id
async def delete_device(request):     # DELETE /api/devices/:id

# routes/persona_routes.py
async def create_persona(request):    # POST /api/personas
async def list_personas(request):     # GET /api/personas?user_id=
async def update_persona(request):    # PUT /api/personas/:id
async def delete_persona(request):    # DELETE /api/personas/:id

# routes/settings_routes.py
async def get_settings(request):      # GET /api/settings?user_id=
async def update_settings(request):   # PUT /api/settings

# routes/memory_routes.py
async def get_facts(request):         # GET /api/memory/facts?device_id=
async def update_fact(request):       # PUT /api/memory/facts/:id
async def delete_fact(request):       # DELETE /api/memory/facts/:id

# routes/conversation_routes.py
async def list_conversations(request):    # GET /api/conversations?user_id=
async def get_messages(request):          # GET /api/conversations/:id/messages
```

- [ ] Write all 6 route files
- [ ] Wire all routes into `main.py` using `app.router.add_route()`
- [ ] Add CORS middleware to `main.py`
- [ ] Add JWT auth middleware to protected routes (everything except /auth/register, /auth/login, /health)

#### 2.4 `main.py` — Rewrite app entry
```python
# main.py structure:
# 1. Import all route modules
# 2. Create aiohttp app
# 3. Add CORS middleware
# 4. Register all routes
# 5. On startup: init_db(), seed default personas, init AI services
# 6. Run app on config.SERVER_HOST:config.SERVER_PORT
```

- [ ] Write `main.py`
- [ ] Verify: `python main.py` → server starts → `curl /health` returns OK
- [ ] Test all CRUD endpoints with `curl` or Postman

#### 2.5 `seed_personas.py` — Pre-built personas
- [ ] Write script that inserts 4 default personas (Buddy Bear, Luna, Artie, Prof Numbers) on first run
- [ ] Skip if personas with `is_default=1` already exist
- [ ] Call from `main.py` on startup

**✅ Phase 2 Deliverable**: Full REST API working. Can register user, login (get JWT), CRUD devices/personas/settings/memory, view conversations. All data persists in SQLite.

---

### Phase 3: Streaming AI Pipeline (Core)
**Goal**: Build the brain — STT, LLM, TTS services with streaming, and the pipeline orchestrator.

#### 3.1 `services/stt_service.py` — Speech-to-Text
```python
class STTService:
    def __init__(self, model_name: str, compute_type: str):
        self.model = None
    
    async def initialize(self):
        """Load faster-whisper model (called once on startup)."""
    
    async def transcribe(self, audio_buffer: bytes, sample_rate: int = 16000) -> str:
        """Transcribe PCM audio bytes to text.
        Uses VAD filter, beam_size=1 (greedy), int8 quantization."""
    
    def _pcm_to_numpy(self, pcm_bytes: bytes) -> np.ndarray:
        """Convert raw PCM bytes to float32 numpy array."""
```

- [ ] Write `stt_service.py`
- [ ] Test: record 5s audio → transcribe → verify text output
- [ ] Benchmark: measure latency for 2s, 5s, 10s audio clips

#### 3.2 `services/llm_service.py` — LLM with streaming
```python
class LLMService:
    def __init__(self, base_url: str, model: str):
        self.base_url = base_url
        self.model = model
        self.session: aiohttp.ClientSession = None
    
    async def initialize(self):
        """Create persistent HTTP session to Ollama."""
    
    async def generate_streamed(
        self, 
        user_text: str, 
        system_prompt: str, 
        history: list[dict],
        max_tokens: int = 150,
        temperature: float = 0.7
    ) -> AsyncGenerator[str, None]:
        """Stream complete sentences from Ollama /api/chat.
        
        Accumulates tokens in a buffer.
        Yields when sentence boundary (.!?) detected.
        Yields remaining buffer when generation ends.
        """
    
    async def generate_single(self, prompt: str, max_tokens: int = 100) -> str:
        """Non-streaming generation for utility tasks (summarization, fact extraction)."""
    
    async def close(self):
        """Close HTTP session."""
```

- [ ] Write `llm_service.py`
- [ ] Test streaming: send prompt → receive sentences one at a time → print each
- [ ] Test sentence boundary detection with various punctuation (.!?...)
- [ ] Benchmark: time to first sentence, total generation time

#### 3.3 `services/tts_service.py` — Pocket TTS streaming
```python
class TTSService:
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.session: aiohttp.ClientSession = None
    
    async def initialize(self):
        """Create persistent HTTP session to Pocket TTS."""
    
    async def synthesize_streamed(
        self, text: str, voice: str = "alba"
    ) -> AsyncGenerator[bytes, None]:
        """Stream PCM audio chunks from Pocket TTS /v1/audio/speech.
        Yields 4KB chunks as they arrive (chunked transfer encoding)."""
    
    async def synthesize_full(self, text: str, voice: str = "alba") -> bytes:
        """Non-streaming synthesis (for short UI sounds, etc.)."""
    
    async def close(self):
        """Close HTTP session."""
```

- [ ] Write `tts_service.py`
- [ ] Test: send text → receive PCM chunks → save to WAV → play and verify audio quality
- [ ] Benchmark: time to first chunk for short (5 words) and long (30 words) text

#### 3.4 `services/pipeline.py` — Streaming orchestrator
```python
class StreamingPipeline:
    def __init__(self, stt: STTService, llm: LLMService, tts: TTSService):
        self.stt = stt
        self.llm = llm
        self.tts = tts
    
    async def process_utterance(
        self,
        audio_buffer: bytes,
        session: "Session",
        device_ws: WebSocketResponse,
        monitor_ws: WebSocketResponse | None = None
    ):
        """Full streaming pipeline:
        1. Decode audio (Opus → PCM if needed)
        2. STT: transcribe full utterance
        3. Send user transcript to device + monitor
        4. Add user message to memory
        5. Build context (persona prompt + memory + user text)
        6. Stream LLM sentences:
           a. Content filter each sentence
           b. If blocked → send safe redirect, stop
           c. Stream TTS for each sentence
           d. Send PCM chunks to device via WS binary
           e. Send transcript to monitor
        7. Save assistant message to memory
        8. Save messages to DB
        """
    
    async def handle_barge_in(self, session: "Session", device_ws: WebSocketResponse):
        """Cancel ongoing generation, stop playback, save partial response."""
```

- [ ] Write `pipeline.py`
- [ ] Test end-to-end with mock WebSocket: audio bytes → STT → LLM → TTS → PCM output
- [ ] Benchmark full pipeline latency (time to first audio chunk)

#### 3.5 Prerequisites — Install external services
```bash
# 1. Install Ollama
winget install Ollama.Ollama         # Windows
ollama pull qwen3:0.5b               # Download model (~400MB)
ollama serve                         # Start on :11434

# 2. Install Pocket TTS
pip install pocket-tts               # or: pipx install pocket-tts
uvx pocket-tts serve                 # Start on :8000

# 3. Verify services
curl http://localhost:11434/api/tags  # Should list qwen3:0.5b
curl http://localhost:8000/           # Should show Pocket TTS UI
```

- [ ] Install and verify Ollama + qwen3:0.5b
- [ ] Install and verify Pocket TTS
- [ ] Document startup commands in README

**✅ Phase 3 Deliverable**: Can feed audio bytes into `pipeline.process_utterance()` and receive streamed PCM audio back. Each stage works independently and streams to the next.

---

### Phase 4: Memory System & Content Filter
**Goal**: Build the 3-layer memory system and the child safety content filter.

#### 4.1 `memory.py` — ConversationMemory class (v3.1 async-safe)
```python
class ConversationMemory:
    def __init__(self, window_size: int = 10, llm_service: "LLMService" = None):
        """Initialize with sliding window size and injected LLM service."""
    
    async def add_message(self, role: str, content: str):
        """Add message to sliding window. If overflow, schedule background summary.
        
        ASYNC because eviction triggers LLM summarization via create_task().
        The summary runs in background — does NOT block the calling pipeline.
        All callers MUST use 'await memory.add_message(...)'."""
    
    async def _update_summary_safe(self, evicted: list[dict]):
        """Lock-protected wrapper. Catches errors, logs failures, keeps stale summary."""
    
    async def _update_summary(self, evicted_messages: list[dict]):
        """Use LLM (1.5b utility model) to update rolling summary."""
    
    async def wait_for_pending_tasks(self, timeout: float = 10.0):
        """Wait for background summary tasks. Called on session end before DB save."""
    
    def get_context(self) -> list[dict]:
        """Build full context. SYNC — reads only, called on critical path."""
    
    async def extract_facts(self, llm: LLMService) -> list[str]:
        """At end of session: use LLM to extract key facts from conversation."""
    
    def load_facts(self, facts: list[str]):
        """Load long-term facts from DB on session start."""
    
    def load_summary(self, summary: str):
        """Load previous conversation summary on session start."""
    
    def to_dict(self) -> dict:
        """Serialize for DB storage."""
    
    @classmethod
    def from_dict(cls, data: dict) -> "ConversationMemory":
        """Deserialize from DB."""
```

- [ ] Write `memory.py` with async `add_message()` and background task tracking
- [ ] Test sliding window: add 15 messages → verify only last 10 remain
- [ ] Test async summary: verify `asyncio.create_task()` is called with evicted messages
- [ ] Test error handling: simulate LLM failure → verify summary stays stale, error logged
- [ ] Test `wait_for_pending_tasks()`: verify it blocks until background tasks complete
- [ ] Test fact extraction: have a conversation, extract facts, verify relevance
- [ ] Test `get_context()`: verify output format matches Ollama message structure

#### 4.2 `session_manager.py` — Session lifecycle
```python
@dataclass
class Session:
    session_id: str
    device_id: str
    user_id: str
    persona: dict                          # FROZEN snapshot from DB
    memory: ConversationMemory             # Active memory instance
    conversation_id: str                   # DB conversation record
    parental_settings: dict                # FROZEN snapshot
    started_at: datetime
    cancel_generation: bool = False        # For barge-in
    partial_response: str = ""             # Accumulated response text
    monitor_ws: WebSocketResponse | None = None  # Dashboard listener

class SessionManager:
    def __init__(self):
        self.active_sessions: dict[str, Session] = {}  # device_id → Session
    
    async def create_session(self, device_id: str) -> Session:
        """1. Look up device → get user_id, persona_id
        2. Load persona from DB → freeze as snapshot
        3. Load parental settings → freeze as snapshot
        4. Load long-term facts for this device
        5. Create conversation record in DB
        6. Create ConversationMemory with facts loaded
        7. Return Session object"""
    
    def get_session(self, device_id: str) -> Session | None:
        """Get active session for device."""
    
    async def end_session(self, device_id: str):
        """1. ✅ v3.1: Wait for pending memory background tasks (summary updates)
        2. Extract facts from conversation via LLM
        3. Save new facts to DB
        4. Update conversation end time + duration
        5. Save conversation summary to DB
        6. Remove from active_sessions"""
    
    def check_session_limits(self, session: Session) -> dict:
        """Check parental time limits. Returns:
        {allowed: bool, remaining_seconds: int, reason: str}"""
```

- [ ] Write `session_manager.py`
- [ ] Test: create session → verify persona is frozen → modify persona in DB → verify session unaffected
- [ ] Test: create session → check limits → pass/fail correctly
- [ ] Test: end session → verify facts extracted and saved

#### 4.3 `services/content_filter.py` — Child safety
```python
# Default blocked topics
BLOCKED_TOPICS = [
    "violence", "fight", "kill", "weapon", "gun", "knife", "sword",
    "drug", "alcohol", "beer", "wine", "cigarette", "smoke",
    "sexual", "sex", "nude", "naked",
    "swear", "damn", "hell", "stupid", "idiot", "shut up",
    "self-harm", "suicide", "die", "death",
    "gambling", "bet",
]

class ContentFilter:
    def __init__(self, settings: dict):
        """Initialize with parental settings (filter level, custom blocked topics, redirect message)."""
    
    def filter_sentence(self, text: str) -> tuple[str, bool]:
        """Check a single sentence against blocked topics.
        Returns: (output_text, was_blocked)
        If blocked: output_text = redirect message from settings
        If clean: output_text = original text unchanged"""
    
    def filter_user_input(self, text: str) -> tuple[str, bool]:
        """Filter user input (less strict — just log concerning topics)."""
    
    @staticmethod
    def get_safety_system_prompt() -> str:
        """Return the non-negotiable safety prefix for all personas."""
```

- [ ] Write `content_filter.py`
- [ ] Test with 20+ test cases: clean text, blocked words, edge cases, partial matches
- [ ] Test custom blocked topics from parental settings
- [ ] Test redirect message customization

**✅ Phase 4 Deliverable**: Memory system stores/retrieves context across sessions. Content filter blocks unsafe content. Sessions are fully managed with frozen configs.

---

### Phase 5: WebSocket Handler (Connecting Everything)
**Goal**: Wire the pipeline, sessions, and memory into the WebSocket handler that talks to ESP32 devices and the dashboard monitor.

#### 5.1 `ws_handler.py` — Device + Monitor WebSocket
```python
# Device WebSocket: ws://:8080/ws/device?device_id=X&api_key=Y
async def device_ws_handler(request):
    """
    1. Validate device_id + api_key
    2. Create session via SessionManager
    3. Send session_ok to device
    4. Enter message loop:
       a. JSON {"type": "start_listen"} → set session to recording mode
       b. Binary frame → accumulate in audio buffer
       c. JSON {"type": "stop_listen"} → trigger pipeline.process_utterance()
       d. JSON {"type": "barge_in"} → cancel generation, stop playback
    5. On disconnect → end session, save memory
    6. Periodic: check session time limits, send warnings
    """

# Monitor WebSocket: ws://:8080/ws/monitor?token=T&device_id=X
async def monitor_ws_handler(request):
    """
    1. Validate JWT token
    2. Attach to existing session as monitor_ws
    3. Receive forwarded transcripts + status updates
    4. Handle commands: end_session, mute_ai
    5. On disconnect → detach from session
    """
```

- [ ] Write `ws_handler.py`
- [ ] Register routes in `main.py`
- [ ] Test with a Python WebSocket client simulating ESP32:
  - Connect → receive session_ok
  - Send start_listen → send audio bytes → send stop_listen
  - Receive transcript + audio chunks back
- [ ] Test monitor: connect → see live transcripts from device session
- [ ] Test barge-in: send audio while receiving response → verify cancellation
- [ ] Test session time limit: set 1-minute limit → verify session_end message

**✅ Phase 5 Deliverable**: WebSocket fully works. A Python test client can have a voice conversation through the pipeline. Monitor shows live transcripts.

---

### Phase 6: Next.js Frontend Dashboard (From Scratch)
**Goal**: Build the complete web dashboard with all pages, components, and real-time features.

#### 6.1 Foundation
- [ ] `globals.css` — Full design system from scratch:
  - CSS variables for colors, spacing, radii, shadows
  - Dark mode support with `prefers-color-scheme`
  - Base typography (Inter/Outfit from Google Fonts)
  - Component classes: `.btn`, `.card`, `.input`, `.badge`, `.sidebar`
  - Animations: fadeIn, slideUp, pulse, breathing
  - Responsive breakpoints
- [ ] `layout.tsx` — Root layout with `<html>`, `<body>`, font imports
- [ ] `lib/auth.ts` — Token helpers:
  - `saveToken(token)`, `getToken()`, `removeToken()`, `isLoggedIn()`
  - `authFetch(url, options)` — wrapper that adds `Authorization: Bearer <token>` header
- [ ] `lib/api.ts` — Rewrite all API functions using `authFetch()`:
  - Auth: `register()`, `login()`
  - Devices: `getDevices()`, `registerDevice()`, `updateDevice()`, `deleteDevice()`
  - Personas: `getPersonas()`, `createPersona()`, `updatePersona()`, `deletePersona()`
  - Settings: `getSettings()`, `updateSettings()`
  - Memory: `getFacts()`, `updateFact()`, `deleteFact()`
  - Conversations: `getConversations()`, `getMessages()`

#### 6.2 Auth Pages
- [ ] `/login/page.tsx` — Email + password form → call `login()` → save JWT → redirect to `/dashboard`
- [ ] `/signup/page.tsx` — Username + email + password → call `register()` → auto-login → redirect

#### 6.3 Dashboard Overview
- [ ] `/dashboard/layout.tsx` — Sidebar layout with navigation links:
  - 📊 Overview, 📱 Devices, 🎭 Personas, 📜 History, ⚙️ Settings, 📡 Live Monitor
- [ ] `/dashboard/page.tsx` — Overview cards:
  - Total devices (online/offline count)
  - Total conversations today
  - Active sessions right now
  - Quick links to add device / create persona

#### 6.4 Device Management
- [ ] `/dashboard/devices/page.tsx`:
  - List all devices as cards (name, type, status, last seen, assigned persona)
  - "Add Device" button → modal form (name, device type)
  - On add: show API key **once** (copy to clipboard)
  - Per-device: assign persona dropdown, delete button
  - Online/offline status indicator (green/gray dot)

#### 6.5 Persona Management
- [ ] `components/PersonaForm.tsx` — Reusable form component:
  - Fields: name, description, system prompt (textarea), tone rules (textarea), behavior rules (textarea), voice (dropdown), max tokens (slider), temperature (slider)
  - Used for both create and edit
- [ ] `/dashboard/personas/page.tsx`:
  - List all personas as cards (name, description, voice, default badge)
  - "Create Persona" button → expand PersonaForm
  - Per-persona: edit button → PersonaForm pre-filled, delete button
  - Show pre-built personas with a "Default" badge (non-deletable)

#### 6.6 Conversation History
- [ ] `/dashboard/history/page.tsx`:
  - List conversations (date, device name, persona name, duration, message count)
  - Click to expand → show full transcript with role icons (🧒 / 🤖)
  - Filter by device, date range
  - Search within transcripts

#### 6.7 Parental Settings
- [ ] `/dashboard/settings/page.tsx`:
  - Session limits: max duration (slider), daily limit (slider), allowed hours (time pickers)
  - Content safety: filter level (strict/moderate radio), blocked topics (tag input), redirect message (text input)
  - Memory: view/edit/clear stored facts for each device
  - Save button with success toast notification

#### 6.8 Live Monitor
- [ ] `/dashboard/live/page.tsx`:
  - Device selection dropdown
  - Connect via WebSocket to `ws/monitor?token=T&device_id=X`
  - Real-time transcript display (auto-scroll)
  - Session timer (elapsed / max)
  - "End Session" and "Mute AI" control buttons
  - Content block alerts (highlighted in red)

#### 6.9 Browser Voice Chat (Dev/Testing)
- [ ] `/chat/page.tsx` — Rewrite:
  - Connect WebSocket as a browser device (simulates ESP32)
  - Use `navigator.mediaDevices.getUserMedia()` for mic input
  - MediaRecorder → capture audio chunks → send over WS
  - Receive PCM audio → play via `AudioContext`
  - Show live transcript
  - Mic on/off toggle with visual feedback (animated circle)

**✅ Phase 6 Deliverable**: Complete dashboard working in browser. Can manage devices, personas, settings. Can view conversation history. Live monitor shows real-time transcripts. Browser voice chat simulates an ESP32 device.

---

### Phase 7: ESP32-S3 Firmware (Complete Rewrite)
**Goal**: Rebuild the firmware from scratch with proper modules, ring buffer, LED feedback, barge-in support, and hybrid wake word interaction model (v3.1).

#### 7.1 `config.h` — All constants
```cpp
// Pin Definitions
#define I2S_MIC_WS     15
#define I2S_MIC_SCK    2
#define I2S_MIC_SD     22
#define I2S_SPK_BCLK   25
#define I2S_SPK_LRC    26
#define I2S_SPK_DIN    27
#define BUTTON_PIN     0
#define LED_PIN        48    // Built-in RGB on most ESP32-S3

// Audio Config
#define SAMPLE_RATE    16000
#define AUDIO_CHANNELS 1
#define BITS_PER_SAMPLE 16
#define RING_BUFFER_SIZE 16384  // 16KB
#define PLAYBACK_THRESHOLD 4096 // Start playing at 25% full

// Network
#define WS_PORT        8080
#define RECONNECT_BASE_MS 1000
#define RECONNECT_MAX_MS  30000

// Wake Word (v3.1)
#define WAKE_WORD_FRAME_MS   80     // 80ms frames for idle listening
#define WAKE_WORD_FRAME_SIZE 1280   // 80ms at 16kHz = 1280 samples

// NVS Keys
#define NVS_WIFI_SSID     "wifi_ssid"
#define NVS_WIFI_PASS     "wifi_pass"
#define NVS_SERVER_IP      "server_ip"
#define NVS_SERVER_PORT    "server_port"
#define NVS_DEVICE_ID      "device_id"
#define NVS_API_KEY        "api_key"
```
- [ ] Write `config.h` (including WAKE_WORD_* constants)

#### 7.2 `wifi_manager.h/cpp` — Rewrite with server config
- [ ] Rewrite captive portal HTML to include:
  - WiFi SSID + password fields
  - Server IP + port fields
  - Device ID + API key fields
- [ ] Save all fields to NVS (Preferences)
- [ ] `loadConfig()` → returns struct with all saved values
- [ ] `startCaptivePortal()` → AP mode with config form
- [ ] `factoryReset()` → clear all NVS

#### 7.3 `audio_manager.h/cpp` — I2S + Ring buffer
```cpp
// Functions to implement:
void initMicrophone();                    // I2S config for INMP441
void initSpeaker();                       // I2S config for MAX98357A
size_t readMicData(uint8_t* buffer, size_t maxLen);  // Read from mic
void writeToRingBuffer(uint8_t* data, size_t len);   // Write PCM to ring buffer
size_t readFromRingBuffer(uint8_t* buffer, size_t maxLen); // Read for I2S output
bool isRingBufferReady();                 // >= PLAYBACK_THRESHOLD
void clearRingBuffer();                   // For barge-in
void audioPlaybackTask(void* param);      // FreeRTOS task: ring buffer → I2S out
void audioRecordTask(void* param);        // FreeRTOS task: I2S in → WS send
```
- [ ] Write `audio_manager.h` and `audio_manager.cpp`

#### 7.4 `ws_client.h/cpp` — WebSocket with reconnect
```cpp
// Functions to implement:
void initWebSocket(const char* ip, uint16_t port, const char* deviceId, const char* apiKey);
void onWebSocketEvent(WStype_t type, uint8_t* payload, size_t length);
void sendStartListen();                   // JSON: {"type": "start_listen"}
void sendStopListen();                    // JSON: {"type": "stop_listen"}
void sendAudioChunk(uint8_t* data, size_t len);  // Binary: raw audio
void handleIncomingAudio(uint8_t* data, size_t len);  // → ring buffer
void handleControlMessage(const char* json);  // session_ok, stop_playback, etc.
void reconnectWithBackoff();              // Exponential backoff
```
- [ ] Write `ws_client.h` and `ws_client.cpp`

#### 7.5 `led_manager.h/cpp` — Status LEDs
```cpp
void initLED();
void setLEDState(LEDState state);  // CONNECTING, IDLE, WAKE_LISTENING, LISTENING, PROCESSING, PLAYING, ERROR
void ledTask(void* param);         // FreeRTOS task: runs LED animations
```
- [ ] Write `led_manager.h` and `led_manager.cpp` (include WAKE_LISTENING = soft cyan breathing)

#### 7.6 `main.cpp` — Clean rewrite
```cpp
void setup() {
    Serial.begin(115200);
    initLED();
    setLEDState(CONNECTING);
    
    // Load config from NVS
    Config cfg = loadConfig();
    if (cfg.ssid.isEmpty()) {
        startCaptivePortal();  // First-time setup
        return;
    }
    
    // Connect WiFi
    connectWiFi(cfg.ssid, cfg.password);
    setLEDState(IDLE);
    
    // Init audio hardware
    initMicrophone();
    initSpeaker();
    
    // Connect WebSocket
    initWebSocket(cfg.serverIp, cfg.serverPort, cfg.deviceId, cfg.apiKey);
    
    // Start FreeRTOS tasks
    xTaskCreatePinnedToCore(audioPlaybackTask, "playback", 8192, NULL, 2, NULL, 1);
    xTaskCreatePinnedToCore(ledTask, "led", 2048, NULL, 0, NULL, 0);
}

void loop() {
    webSocket.loop();
    handleButton();     // Debounced button press → start/stop recording
    checkConnection();  // Reconnect if disconnected
}
```
- [ ] Write `main.cpp` with InteractionState state machine (v3.1)
- [ ] Compile with PlatformIO: `pio run` → fix any errors
- [ ] Flash to ESP32: `pio run --target upload`
- [ ] Test: power on → captive portal → configure → connect → listen → speak → hear response

#### 7.7 `wake_word_relay.h/cpp` — Idle audio streaming (v3.1)
```cpp
// Functions to implement:
void startIdleListening();         // Begin continuous mic → Opus → WS stream (80ms frames)
void stopIdleListening();          // Stop idle streaming (transitioning to active recording)
bool isIdleListening();            // Check current idle listening state
void handleWakeDetected();         // Called when server sends {"type": "wake_detected"}
void idleListenTask(void* param);  // FreeRTOS task: continuous mic capture at 80ms intervals
```
- [ ] Write `wake_word_relay.h` and `wake_word_relay.cpp`
- [ ] Test: verify continuous audio stream to server during IDLE_LISTENING
- [ ] Test: verify transition from IDLE_LISTENING → ACTIVE_RECORDING on wake_detected
- [ ] Test: verify button press overrides wake word state correctly
- [ ] Measure power consumption in IDLE_LISTENING vs IDLE

**✅ Phase 7 Deliverable**: Complete ESP32 firmware with hybrid interaction model. Device connects to WiFi via captive portal, connects to server via WebSocket, supports both button-press and wake-word activation, records audio, streams audio, receives and plays response with LED feedback (including cyan breathing for wake word listening state).

---

### Phase 8: Integration Testing & Polish
**Goal**: End-to-end testing, latency benchmarks, edge cases, and documentation.

#### 8.1 Unit Tests (Python)
- [ ] `tests/test_db.py` — All CRUD operations, constraints, edge cases
- [ ] `tests/test_auth.py` — bcrypt hashing, JWT create/verify/expiry
- [ ] `tests/test_content_filter.py` — Blocked topics, custom blocks, edge cases
- [ ] `tests/test_memory.py` — Sliding window, summarization, fact extraction, context building
- [ ] `tests/test_pipeline.py` — Mock STT/LLM/TTS, verify pipeline orchestration

```bash
cd server-python
python -m pytest tests/ -v --tb=short
```

#### 8.2 Integration Tests
- [ ] **Full voice loop** (Python client): Send audio → get back transcript + audio → verify correct
- [ ] **Multi-device**: Connect 2 Python WS clients simultaneously → both get independent sessions
- [ ] **Session limits**: Set 1-minute limit → verify session_end fires
- [ ] **Content filter**: Ask about blocked topics → verify redirect response
- [ ] **Memory persistence**: Conversation 1 → teach facts → Conversation 2 → ask about facts → verify recall
- [ ] **Memory async safety (v3.1)**: Add 15 messages rapidly → verify summary tasks complete → verify no silent failures in logs
- [ ] **Barge-in**: Start receiving response → send new audio → verify old response cancelled
- [ ] **Persona freeze**: Start session → change persona in DB → verify session uses OLD persona
- [ ] **Wake word flow (v3.1)**: Enable wake word → send continuous audio → send wake word audio → verify wake_detected → send speech → verify VAD end → verify response
- [ ] **Wake word + button coexistence (v3.1)**: During wake word idle listening, press button → verify it overrides to ACTIVE_RECORDING correctly

#### 8.3 Latency Benchmark
```
Target: < 1000ms from end-of-speech to first audio playback

Measure each stage independently:
┌──────────────────────────────────────────────┐
│ Stage                    │ Target   │ Actual  │
├──────────────────────────┼──────────┼─────────│
│ Opus decode (if used)    │ < 20ms   │         │
│ STT (faster-whisper)     │ < 500ms  │         │
│ LLM first sentence       │ < 250ms  │         │
│ Content filter            │ < 5ms    │         │
│ TTS first chunk           │ < 250ms  │         │
│ WS send + ESP32 buffer    │ < 100ms  │         │
│ TOTAL                     │ < 1000ms │         │
└──────────────────────────────────────────────┘
```
- [ ] Write `benchmark.py` script that measures each stage
- [ ] Run 10 iterations, report mean/p50/p95

#### 8.4 ESP32 End-to-End
- [ ] Flash firmware → configure via captive portal
- [ ] Press button → speak → hear AI response through speaker
- [ ] Verify LED states transition correctly
- [ ] Test WiFi reconnection (power cycle router)
- [ ] Test barge-in on hardware (press button while AI is speaking)
- [ ] Test continuous 15-minute conversation (stability)

#### 8.5 Dashboard End-to-End
- [ ] Register → Login → Dashboard loads
- [ ] Add device → see API key → copy
- [ ] Create persona → assign to device
- [ ] Start ESP32 → device shows "Online" in dashboard
- [ ] Open live monitor → see real-time transcript while ESP32 converses
- [ ] View conversation in history after session ends
- [ ] Change parental settings → verify enforced on next session
- [ ] Edit persona → verify change appears on next session only

#### 8.6 Documentation
- [ ] Write `README.md` at project root:
  - Project overview
  - Hardware requirements + wiring diagram
  - Software prerequisites (Python 3.11, Node 18, Ollama, Pocket TTS)
  - Step-by-step setup guide (backend → frontend → ESP32)
  - FAQ / troubleshooting
- [ ] Update `SPEC.md` to match final implementation

**✅ Phase 8 Deliverable**: All tests pass. Latency is under 1 second. Full system works end-to-end. Documentation complete.

---

### Phase Summary

| Phase | Focus | Key Output | Duration |
|---|---|---|---|
| **1** | Project skeleton & config | Directory structure, empty files, config | 2 days |
| **2** | Database & Auth & Routes | Full REST API, all CRUD working | 3 days |
| **3** | Streaming AI Pipeline | STT + LLM + TTS services, pipeline orchestrator | 4 days |
| **4** | Memory & Content Filter | 3-layer async-safe memory (v3.1), session manager, safety filter | 3 days |
| **5** | WebSocket Handler | Device + Monitor WS, full pipeline wired, wake word integration (v3.1) | 3 days |
| **6** | Next.js Dashboard | All pages, components, real-time features, wake word settings (v3.1) | 5 days |
| **7** | ESP32 Firmware | Complete rewrite, ring buffer, LED, barge-in, wake word relay (v3.1) | 5 days |
| **8** | Testing & Polish | Unit tests, integration, benchmarks, wake word tests, docs | 3 days |
| | | **TOTAL** | **~28 days** |

---

## 13. API Reference

### Auth
| Method | Endpoint | Body | Response |
|---|---|---|---|
| POST | `/api/auth/register` | `{username, email, password}` | `{user_id, token}` |
| POST | `/api/auth/login` | `{email, password}` | `{user_id, token}` |

### Devices
| Method | Endpoint | Body/Query | Response |
|---|---|---|---|
| POST | `/api/devices` | `{user_id, name, persona_id?}` | `{device, api_key}` |
| GET | `/api/devices?user_id=` | — | `{devices: [...]}` |
| PUT | `/api/devices/:id` | `{name?, persona_id?}` | `{device}` |
| DELETE | `/api/devices/:id` | — | `{success}` |

### Personas
| Method | Endpoint | Body/Query | Response |
|---|---|---|---|
| POST | `/api/personas` | `{user_id, name, system_prompt, tone_rules, behavior_rules, voice_id}` | `{persona}` |
| GET | `/api/personas?user_id=` | — | `{personas: [...]}` |
| PUT | `/api/personas/:id` | `{name?, system_prompt?, ...}` | `{persona}` |
| DELETE | `/api/personas/:id` | — | `{success}` |

### Parental Controls
| Method | Endpoint | Body/Query | Response |
|---|---|---|---|
| GET | `/api/settings?user_id=` | — | `{settings}` |
| PUT | `/api/settings` | `{user_id, max_session_minutes, ...}` | `{settings}` |

### Memory
| Method | Endpoint | Body/Query | Response |
|---|---|---|---|
| GET | `/api/memory/facts?device_id=` | — | `{facts: [...]}` |
| PUT | `/api/memory/facts/:id` | `{fact}` | `{fact}` |
| DELETE | `/api/memory/facts/:id` | — | `{success}` |

### Conversations
| Method | Endpoint | Query | Response |
|---|---|---|---|
| GET | `/api/conversations?user_id=` | — | `{conversations: [...]}` |
| GET | `/api/conversations/:id/messages` | — | `{messages: [...]}` |

### WebSocket Endpoints
| Endpoint | Auth | Purpose |
|---|---|---|
| `ws://:8080/ws/device?device_id=X&api_key=Y` | API key | ESP32 streaming voice |
| `ws://:8080/ws/monitor?token=T&device_id=X` | JWT | Live dashboard monitor |

### WebSocket Message Protocol
```json
// ESP32 → Server
{"type": "start_listen"}                    // Button pressed
{"type": "stop_listen"}                     // Button released / VAD end
// + binary frames (Opus-encoded audio)

// Server → ESP32
{"type": "session_ok", "persona": "Luna"}   // Connection confirmed
{"type": "transcript", "role": "user", "text": "..."}
{"type": "transcript", "role": "assistant", "text": "..."}
{"type": "stop_playback"}                   // Barge-in: stop playing
{"type": "session_limit", "remaining": 300} // 5 min warning
{"type": "session_end", "reason": "time_limit"}
// + binary frames (PCM audio chunks)

// Server → Dashboard Monitor
{"type": "transcript", "role": "user", "text": "..."}
{"type": "transcript", "role": "assistant", "text": "..."}
{"type": "session_status", "duration": 720, "limit": 1800}
{"type": "content_blocked", "original": "...", "reason": "violence"}
```
