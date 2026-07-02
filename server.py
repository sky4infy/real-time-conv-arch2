"""
Architecture 2 — FastAPI WebSocket Server
Real-time multilingual translation backend.
"""

import asyncio
import json
import os
import time
import base64
import numpy as np
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from contextlib import asynccontextmanager
from dotenv import load_dotenv

load_dotenv()

from src.translate import Translator
from src.session import session_manager
from src.deepgram_stt import DeepgramSTT, WhisperFallbackSTT
from src.elevenlabs_tts import get_tts

# ─── GLOBALS ──────────────────────────────────────────────────
translator     = None
stt_engine     = None
tts_engine     = None
tts_type       = None
USE_DEEPGRAM   = bool(os.getenv("DEEPGRAM_API_KEY", "").strip())
USE_ELEVENLABS = bool(os.getenv("ELEVENLABS_API_KEY", "").strip())


@asynccontextmanager
async def lifespan(app: FastAPI):
    global translator, stt_engine, tts_engine, tts_type

    print("=" * 55)
    print("Architecture 2 — Loading models...")
    print(f"  Deepgram:    {'YES' if USE_DEEPGRAM else 'NO — whisper fallback'}")
    print(f"  ElevenLabs:  {'YES' if USE_ELEVENLABS else 'NO — gTTS fallback'}")
    print("=" * 55)

    # translation always Helsinki-NLP — only preload verified existing models
    translator = Translator()
    translator.preload([
        ("en", "hi"), ("hi", "en"),
        ("en", "ta"), ("ta", "en"),
        ("en", "te"), ("te", "en"),
        ("en", "fr"), ("fr", "en"),
        ("en", "de"), ("de", "en"),
        ("en", "es"), ("es", "en"),
        ("en", "zh"), ("zh", "en"),
        ("en", "ar"), ("ar", "en"),
    ])

    # STT
    if USE_DEEPGRAM:
        try:
            stt_engine = DeepgramSTT()
            print("[Server] STT: Deepgram Nova-2 ✓")
        except Exception as e:
            print(f"[Server] Deepgram init failed: {e} — using Whisper fallback")
            stt_engine = WhisperFallbackSTT()
    else:
        print("[Server] STT: faster-whisper (local fallback)")
        stt_engine = WhisperFallbackSTT()

    # TTS
    tts_engine, tts_type = get_tts()
    print(f"[Server] TTS: {tts_type} ✓")

    asyncio.create_task(cleanup_loop())
    print("\n[Server] Ready. Listening for connections...\n")
    yield
    print("[Server] Shutting down.")


app = FastAPI(title="Lensara Multilingual Platform", lifespan=lifespan)

# FIXED: explicit CORS for localhost dev
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "http://127.0.0.1:3000", "*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


async def cleanup_loop():
    while True:
        await asyncio.sleep(300)
        session_manager.cleanup_expired()


@app.get("/health")
async def health():
    return {
        "status":          "ok",
        "stt":             "deepgram" if USE_DEEPGRAM else "whisper_fallback",
        "tts":             tts_type,
        "translation":     "helsinki-nlp",
        "active_sessions": session_manager.active_count,
    }


@app.websocket("/ws/{session_id}/{user_id}")
async def websocket_endpoint(websocket: WebSocket,
                               session_id: str,
                               user_id: str):
    await websocket.accept()
    print(f"[WS] Connected: session={session_id} user={user_id}")

    session = session_manager.get_or_create(session_id)

    # wait for init message with language
    try:
        init_raw = await asyncio.wait_for(websocket.receive_text(), timeout=10.0)
        init     = json.loads(init_raw)
        language = init.get("language", "en")
    except asyncio.TimeoutError:
        await websocket.send_json({"type": "error", "message": "Init timeout — send language first"})
        await websocket.close()
        return
    except Exception as e:
        await websocket.send_json({"type": "error", "message": f"Init failed: {e}"})
        await websocket.close()
        return

    session.add_user(user_id, websocket, language)
    session.touch()

    # confirm connected
    await websocket.send_json({
        "type":    "connected",
        "message": f"Connected as {user_id}, language: {language}",
        "stt":     "deepgram" if USE_DEEPGRAM else "whisper",
        "tts":     tts_type,
    })
    print(f"[WS] {user_id} joined session {session_id} language={language}")

    # route to correct handler
    if USE_DEEPGRAM and isinstance(stt_engine, DeepgramSTT):
        await handle_deepgram_user(websocket, session, session_id, user_id, language)
    else:
        await handle_whisper_user(websocket, session, session_id, user_id, language)


async def handle_deepgram_user(websocket: WebSocket, session, session_id, user_id, language):
    audio_q  = asyncio.Queue()
    result_q = asyncio.Queue()

    stream_task  = asyncio.create_task(
        stt_engine.transcribe_stream(audio_q, result_q, language=language)
    )
    process_task = asyncio.create_task(
        process_transcripts(result_q, session, session_id, user_id, language)
    )

    try:
        while True:
            data = await websocket.receive()
            if "bytes" in data and data["bytes"]:
                await audio_q.put(data["bytes"])
                session.touch()
            elif "text" in data:
                try:
                    msg = json.loads(data["text"])
                    if msg.get("type") == "ping":
                        await safe_send_json(websocket, {"type": "pong"})
                    elif msg.get("type") == "stop":
                        break
                    elif msg.get("type") == "language_change":
                        new_lang = msg.get("language", language)
                        if user_id in session.users:
                            session.users[user_id].language = new_lang
                        print(f"[WS] {user_id} changed language to {new_lang}")
                        await safe_send_json(websocket, {"type": "language_updated", "language": new_lang})
                except Exception:
                    pass
    except WebSocketDisconnect:
        print(f"[WS] Disconnected: {user_id}")
    except Exception as e:
        print(f"[WS] Error {user_id}: {e}")
    finally:
        await audio_q.put(None)
        stream_task.cancel()
        process_task.cancel()
        session.remove_user(user_id)


async def handle_whisper_user(websocket: WebSocket, session, session_id, user_id, language):
    audio_buffer  = bytearray()
    last_audio_t  = time.time()
    SILENCE_SECS  = 1.5
    MIN_BYTES     = int(16000 * 0.5 * 2)  # 0.5s minimum

    async def process_buffer():
        nonlocal audio_buffer
        buf = bytes(audio_buffer)
        audio_buffer.clear()

        if len(buf) < MIN_BYTES:
            return

        audio_np = np.frombuffer(buf, dtype=np.int16).astype(np.float32) / 32768.0
        result   = stt_engine.transcribe(audio_np, language=language,
                                          allowed_languages=[language, "en"])
        text = result.get("text", "").strip()
        if not text:
            return

        await safe_send_json(websocket, {
            "type":     "transcript",
            "text":     text,
            "language": result["language"],
            "is_final": True,
        })
        await translate_and_deliver(text, result["language"], session, session_id, user_id)

    try:
        while True:
            try:
                data = await asyncio.wait_for(websocket.receive(), timeout=0.1)
                if "bytes" in data and data["bytes"]:
                    audio_buffer.extend(data["bytes"])
                    last_audio_t = time.time()
                    session.touch()
                elif "text" in data:
                    try:
                        msg = json.loads(data["text"])
                        if msg.get("type") == "ping":
                            await safe_send_json(websocket, {"type": "pong"})
                        elif msg.get("type") == "language_change":
                            new_lang = msg.get("language", language)
                            language = new_lang
                            if user_id in session.users:
                                session.users[user_id].language = new_lang
                            print(f"[WS] {user_id} changed language to {new_lang}")
                            await safe_send_json(websocket, {"type": "language_updated", "language": new_lang})
                    except Exception:
                        pass
            except asyncio.TimeoutError:
                if audio_buffer and (time.time() - last_audio_t) > SILENCE_SECS:
                    await process_buffer()
    except WebSocketDisconnect:
        print(f"[WS] Disconnected: {user_id}")
    except Exception as e:
        print(f"[WS] Error {user_id}: {e}")
    finally:
        if audio_buffer:
            await process_buffer()
        session.remove_user(user_id)


async def process_transcripts(result_q, session, session_id, user_id, language):
    while True:
        try:
            result = await asyncio.wait_for(result_q.get(), timeout=60.0)
        except asyncio.TimeoutError:
            continue
        except asyncio.CancelledError:
            break

        if not result or "error" in result:
            continue

        text     = result.get("text", "").strip()
        is_final = result.get("is_final", False)
        lang     = result.get("language", language)

        if not text:
            continue

        user_state = session.users.get(user_id)
        if user_state:
            await safe_send_json(user_state.websocket, {
                "type":     "transcript",
                "text":     text,
                "language": lang,
                "is_final": is_final,
            })

        if is_final:
            await translate_and_deliver(text, lang, session, session_id, user_id)


async def translate_and_deliver(text, source_lang, session, session_id, sender_user_id):
    for other_id in session.get_other_users(sender_user_id):
        other = session.users.get(other_id)
        if not other:
            continue

        target_lang = other.language

        # translate (runs in thread — it's CPU bound)
        loop   = asyncio.get_event_loop()
        result = await loop.run_in_executor(
            None, lambda: translator.translate(text, source_lang, target_lang)
        )
        translated = result["translated_text"].strip()
        if not translated:
            continue

        # send translation text
        await safe_send_json(other.websocket, {
            "type":        "translation",
            "text":        translated,
            "source_lang": source_lang,
            "target_lang": target_lang,
            "original":    text,
        })

        # synthesize and send audio
        audio_b64 = await synthesize_audio(translated, target_lang)
        if audio_b64:
            await safe_send_json(other.websocket, {
                "type":        "audio",
                "data":        audio_b64,
                "target_lang": target_lang,
            })


async def synthesize_audio(text: str, lang_code: str):
    """Synthesize speech — returns base64 MP3 string or None."""
    try:
        if tts_type == "elevenlabs":
            result = await tts_engine.synthesize(text, lang_code)
            if result.get("audio_bytes"):
                return base64.b64encode(result["audio_bytes"]).decode("utf-8")

        # gTTS fallback in executor (blocking IO)
        loop   = asyncio.get_event_loop()
        result = await loop.run_in_executor(
            None, lambda: tts_engine.synthesize_to_file(text, lang_code)
        )
        fp = result.get("filepath")
        if fp and os.path.exists(fp):
            with open(fp, "rb") as f:
                audio_bytes = f.read()
            os.unlink(fp)
            return base64.b64encode(audio_bytes).decode("utf-8")

    except Exception as e:
        print(f"[Server] TTS error: {e}")
    return None


async def safe_send_json(ws: WebSocket, data: dict):
    """Send JSON — silently ignore if connection is closed."""
    try:
        await ws.send_json(data)
    except Exception:
        pass


# ─── SERVE REACT FRONTEND (production build) ──────────────────
frontend_dist = os.path.join(os.path.dirname(__file__), "frontend", "dist")
if os.path.exists(frontend_dist):
    app.mount("/assets", StaticFiles(directory=f"{frontend_dist}/assets"), name="assets")

    @app.get("/{full_path:path}")
    async def serve_spa(full_path: str):
        return FileResponse(os.path.join(frontend_dist, "index.html"))
else:
    @app.get("/")
    async def root():
        return {"message": "Frontend not built yet. Run: cd frontend && npm run build"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "server:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        ws_ping_interval=20,
        ws_ping_timeout=20,
    )
