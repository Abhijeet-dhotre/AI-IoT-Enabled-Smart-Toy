# 🧸 AI-IoT Smart Toy: Implementation Guide for AI Developers

This document serves as a comprehensive, step-by-step technical manual for building the **AI-IoT Enabled Smart Toy**. This system features a fully-local, real-time streaming voice AI pipeline using **faster-whisper** (STT), **Ollama** (LLM), and **Pocket TTS**.

---

## 🧭 Phase 1: Project Skeleton & Environment Setup

### 🎯 Objective
Establish the directory structure for Backend (Python), Frontend (Next.js), and Firmware (Arduino/PlatformIO), and configure the development environment.

### 🤖 AI Prompt
```text
Initialize a new project structure for an AI-IoT system with three main directories:
1. 'server-python': Aiohttp backend. Create 'main.py', 'config.py', 'requirements.txt', and folders: 'routes', 'services', 'tests'.
2. 'frontend-nextjs': A Next.js 14+ TypeScript app.
3. 'firmware-arduino': A PlatformIO project for ESP32-S3.

In 'server-python/config.py', define constants for:
- SERVER_PORT = 8080
- OLLAMA_URL = "http://localhost:11434"
- POCKET_TTS_URL = "http://localhost:8000"
- DB_PATH = "smart_toy.db"
- WHISPER_MODEL = "base"

In 'server-python/requirements.txt', include: aiohttp, aiohttp-cors, numpy, faster-whisper, bcrypt, PyJWT, opuslib, webrtcvad, openwakeword.

Ensure 'main.py' starts a basic aiohttp server with CORS enabled.
```

### 🧪 Testing & Validation
- **Test Case**: Run `python main.py`.
- **Expected Result**: Server starts on port 8080 without errors.
- **Verification**: `curl http://localhost:8080` returns a 404 (standard for empty routes) but connection is successful.
- **If this fails, check**: Python version (3.11+ required) and missing dependencies in `pip install -r requirements.txt`.

---

## 🧭 Phase 2: Database Schema & Authentication

### 🎯 Objective
Implement the SQLite database layer and JWT-based authentication to manage users, devices, and child-safe personas.

### 🤖 AI Prompt
```text
Implement the database layer in 'server-python/db.py' using 'sqlite3'. 
Requirements:
1. Create tables: 'profiles' (users), 'auth' (passwords), 'devices' (IoT hardware), 'personas' (AI characters), 'conversations', 'messages', 'memory_facts', 'parental_settings'.
2. Use WAL mode for SQLite.
3. Implement CRUD functions for Users, Devices, and Personas.
4. Generate unique API keys for each device registration.

Implement 'server-python/auth.py':
1. Password hashing with 'bcrypt'.
2. JWT generation and verification with 'PyJWT'.
3. An aiohttp middleware to protect '/api/dashboard/*' routes.
```

### 🧪 Testing & Validation
- **Test Case**: Create a user via a script and attempt to log in.
- **Expected Result**: Valid password returns a JWT; invalid password returns 401.
- **Edge Case**: Registering a device with a duplicate name for the same user.
- **If this fails, check**: SQL syntax errors in `init_db()` and JWT secret configuration.

---

## 🧭 Phase 3: Streaming AI Pipeline (STT, LLM, TTS)

### 🎯 Objective
Build the real-time "brain" of the toy. The goal is <1s latency to first audio chunk.

### 🤖 AI Prompt
```text
Create three core services in 'server-python/services/':

1. 'stt_service.py': Use 'faster-whisper'. Implement 'transcribe(audio_bytes)' using 'int8' quantization and VAD filtering.
2. 'llm_service.py': Interface with Ollama's '/api/chat'. Implement 'generate_streamed()' to yield complete sentences (detect .!? boundaries) for low-latency TTS. Use 'qwen3:0.5b' for speed.
3. 'tts_service.py': Interface with 'Pocket TTS'. Implement 'synthesize_streamed()' to return raw PCM chunks.

Create 'pipeline.py' to orchestrate: Audio Buffer -> STT -> LLM (Sentence Stream) -> TTS (PCM Stream) -> WebSocket.
```

### 🧪 Testing & Validation
- **Test Case**: Provide a 5-second WAV file to the pipeline.
- **Expected Result**: Sequential text transcription, LLM sentence generation, and PCM audio chunks are produced.
- **Failure Scenario**: Ollama model is not pulled.
- **If this fails, check**: `ollama pull qwen3:0.5b` and ensure Pocket TTS server is running on port 8000.

---

## 🧭 Phase 4: Persona & Memory Systems (v3.1 Fix)

### 🎯 Objective
Give the toy a persistent personality and the ability to "remember" the child's name and favorites.

### 🤖 AI Prompt
```text
Implement the Memory System in 'server-python/memory.py':
1. 'ConversationMemory': A sliding window of the last 10 messages.
2. Async Summarization: When the window overflows, use a smarter model ('qwen3:1.5b') in the background to summarize old messages.
3. Fact Extraction: On session end, extract key facts (e.g., "Child likes dinosaurs") and save to any 'memory_facts' table.

Update 'persona_routes.py' to handle 'system_prompt', 'tone_rules' (simple words), and 'behavior_rules' (safety).
```

### 🧪 Testing & Validation
- **Test Case**: Say "My name is Leo" and talk for 15 turns.
- **Expected Result**: After 10 turns, earlier messages are summarized. After session end, "Leo" is stored in `memory_facts`.
- **Integration Check**: Ensure `get_context()` blends Summary + Facts + Window into the LLM prompt.

---

## 🧭 Phase 5: ESP32-S3 Firmware & WebSocket Transport

### 🎯 Objective
Program the toy hardware to capture audio via I2S, encode it, and play response PCM audio.

### 🤖 AI Prompt
```text
Write PlatformIO firmware for ESP32-S3:
1. Audio Input: Capture 16kHz 16-bit mono PCM from INMP441 mic via I2S.
2. Encode: Use 'libopus' to compress audio to ~24kbps.
3. Transport: Send Opus frames over WebSocket.
4. Audio Output: Receive raw PCM chunks, write to a 16KB ring buffer, and play via I2S to MAX98357A DAC.
5. Interaction State: Handle 'Button Press' (Start Recording) and 'Button Release' (End Recording).
6. LED Feedback: Idle (Dim), Recording (Blue), Processing (Pulse), Playing (Green).
```

### 🧪 Testing & Validation
- **Test Case**: Hold button and speak.
- **Expected Result**: LEDs change logically; server receives binary WebSocket messages.
- **Failure Scenario**: Wi-Fi disconnect.
- **If this fails, check**: I2S pin mappings in `config.h` and Opus encoder complexity settings.

---

## 🧭 Phase 6: Web Dashboard & Parental Controls

### 🎯 Objective
Build a premium Next.js interface for parents to monitor conversations and configure the toy.

### 🤖 AI Prompt
```text
Build the Next.js frontend in 'frontend-nextjs/src/app':
1. 'Dashboard': Overview of connected devices.
2. 'Persona Editor': Form to customize AI name, voice, and prompts.
3. 'Live Monitor': A real-time transcript viewer using WebSockets.
4. 'Safety Settings': Set session time limits and blocked topics.

Use a modern, premium aesthetic: Dark mode, glassmorphism, Framer Motion animations, and Outfit/Inter fonts.
```

### 🧪 Testing & Validation
- **Test Case**: Change the toy's persona to "Luna the Astronaut" on the dashboard.
- **Expected Result**: The next conversation session uses the new persona prompt and voice.
- **UI Check**: Verify responsiveness on mobile (tablet/phone).

---

## 🧭 Phase 7: Integration & End-to-End Testing

### 🎯 Objective
Connect all modules and verify the full interaction loop.

### 🤖 AI Prompt
```text
Write an integration test script 'server-python/tests/e2e_test.py' that:
1. Simulates a WebSocket device connection.
2. Sends a sequence of Opus frames mimicking "Hello, what is your name?".
3. Asserts that the response contains PCM audio and a valid transcript JSON.
4. Verifies the message is saved to the SQLite database.
```

### 🧪 Final System Testing
- **Input**: "Hey Buddy, tell me a story about a dragon." (Button Press)
- **Processing**: <400ms STT -> <200ms LLM Sentence -> <200ms TTS Chunk.
- **Output**: First words audible in <1 second.
- **Stability**: Run for 2 hours; check for memory leaks in the Python process.

---

## 🔄 Iteration & Debugging Strategy

| If this happens... | Check this... |
| :--- | :--- |
| **High Latency (>3s)** | Check if GPU/NPU is being used for Whisper/Ollama. Ensure sentences are being streamed. |
| **Audio Glitches** | Verify ESP32 Ring Buffer size. Ensure network jitter isn't exceeding 500ms. |
| **AI Hallucinations** | Refine the Persona System Prompt. Lower the temperature (try 0.5). |
| **WebSocket Disconnects** | Implement exponential backoff in Firmware. Check Server Max Message Size. |

---

### ⚙️ Final Check
Ensure all local servers (Ollama, Pocket TTS, Python Backend) are on the same network subnet. The ESP32 `config.h` must point to the server's local IP (e.g., `192.168.1.50`).
