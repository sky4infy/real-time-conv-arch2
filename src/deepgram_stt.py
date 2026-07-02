"""
Deepgram real-time streaming STT.
Sends results on UtteranceEnd (fast) rather than waiting only on is_final.
"""

import asyncio
import os
import numpy as np
import time
from dotenv import load_dotenv

load_dotenv()

DEEPGRAM_API_KEY = os.getenv("DEEPGRAM_API_KEY", "")
SAMPLE_RATE      = 16000


class DeepgramSTT:
    def __init__(self):
        if not DEEPGRAM_API_KEY or "your_" in DEEPGRAM_API_KEY:
            raise ValueError("[DeepgramSTT] DEEPGRAM_API_KEY not set in .env")
        from deepgram import DeepgramClient
        self.client = DeepgramClient(DEEPGRAM_API_KEY)
        print("[DeepgramSTT] Deepgram client ready.")

    async def transcribe_stream(self,
                                audio_queue: asyncio.Queue,
                                result_queue: asyncio.Queue,
                                language: str = None):
        from deepgram import LiveTranscriptionEvents, LiveOptions

        options = LiveOptions(
            model="nova-2",
            language=language or "en",
            smart_format=True,
            encoding="linear16",
            channels=1,
            sample_rate=SAMPLE_RATE,
            interim_results=True,
            utterance_end_ms="1000",   # min allowed value by Deepgram API
            vad_events=True,
            endpointing=300,           # ms of silence before considering a pause
        )

        conn = self.client.listen.asynclive.v("1")
        last_transcript = {"text": "", "lang": language or "en"}

        async def on_transcript(_, result, **kwargs):
            alt      = result.channel.alternatives[0]
            sentence = alt.transcript.strip()
            if not sentence:
                return

            is_final = result.is_final
            langs    = getattr(alt, "languages", None)
            lang     = langs[0] if langs else (language or "en")

            last_transcript["text"] = sentence
            last_transcript["lang"] = lang

            # send EVERY transcript (interim AND final) so frontend shows
            # live text immediately. Server only triggers translation
            # on is_final OR utterance_end (see below) to avoid spam.
            await result_queue.put({
                "text":     sentence,
                "is_final": is_final,
                "language": lang,
                "latency":  0.3,
                "source":   "deepgram",
            })

        async def on_utterance_end(_, utterance_end, **kwargs):
            """
            Fires ~300-1000ms after speech stops — independent of is_final.
            This is what makes translation feel real-time instead of
            waiting for the mic to be manually turned off.
            """
            if last_transcript["text"]:
                await result_queue.put({
                    "text":     last_transcript["text"],
                    "is_final": True,
                    "language": last_transcript["lang"],
                    "latency":  0.3,
                    "source":   "deepgram_utterance_end",
                })
                last_transcript["text"] = ""

        async def on_error(_, error, **kwargs):
            print(f"[DeepgramSTT] Error: {error}")
            await result_queue.put({"error": str(error), "text": ""})

        conn.on(LiveTranscriptionEvents.Transcript,   on_transcript)
        conn.on(LiveTranscriptionEvents.UtteranceEnd, on_utterance_end)
        conn.on(LiveTranscriptionEvents.Error,        on_error)

        started = await conn.start(options)
        if not started:
            print("[DeepgramSTT] Failed to start connection.")
            await result_queue.put({"error": "Failed to start Deepgram connection", "text": ""})
            return

        print("[DeepgramSTT] Streaming started.")

        try:
            while True:
                try:
                    chunk = await asyncio.wait_for(audio_queue.get(), timeout=30.0)
                    if chunk is None:
                        break
                    await conn.send(chunk)
                except asyncio.TimeoutError:
                    break
        finally:
            await conn.finish()
            print("[DeepgramSTT] Streaming stopped.")


class WhisperFallbackSTT:
    def __init__(self):
        from faster_whisper import WhisperModel
        print("[WhisperFallback] Loading faster-whisper tiny...")
        self.model = WhisperModel(
            "tiny", device="cpu", compute_type="int8",
            download_root="models/whisper"
        )
        dummy = np.zeros(16000, dtype=np.float32)
        list(self.model.transcribe(dummy, language="en", beam_size=1)[0])
        print("[WhisperFallback] Ready.")

    def transcribe(self, audio: np.ndarray,
                   language: str = None,
                   allowed_languages: list = None) -> dict:
        audio = audio.astype(np.float32)
        m     = np.abs(audio).max()
        if m > 1.0:
            audio = audio / 32768.0
            m     = np.abs(audio).max()
        if m > 0:
            audio = audio / m * 0.9

        t0 = time.time()
        segments, info = self.model.transcribe(
            audio,
            language=language,
            beam_size=1, best_of=1,
            vad_filter=True,
            condition_on_previous_text=False,
            temperature=0.0,
        )
        text = " ".join(s.text.strip() for s in segments).strip()

        if info.language_probability < 0.6 and language is None:
            segments, info = self.model.transcribe(
                audio, language="en",
                beam_size=1, best_of=1,
                vad_filter=True,
                condition_on_previous_text=False,
                temperature=0.0,
            )
            text = " ".join(s.text.strip() for s in segments).strip()

        detected = info.language
        if allowed_languages and detected not in allowed_languages:
            detected = allowed_languages[0]

        return {
            "text":     text,
            "language": detected,
            "latency":  round(time.time() - t0, 2),
            "source":   "whisper_fallback",
        }
