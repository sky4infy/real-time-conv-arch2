import { useState, useRef, useEffect, useCallback } from "react";

const SAMPLE_RATE   = 16000;
const CHUNK_SAMPLES = 2048;

export default function TranslationPanel({
  userId, label, language, setLanguage, languages,
  websocket, connected, sessionActive,
  transcript, translation, audioUrl, targetLabel
}) {
  const [recording, setRecording] = useState(false);
  const [micError,  setMicError]  = useState(null);
  const [volume,    setVolume]    = useState(0);

  const mediaStreamRef  = useRef(null);
  const audioCtxRef     = useRef(null);
  const processorRef    = useRef(null);
  const analyserRef     = useRef(null);
  const rafRef          = useRef(null);
  const audioPlayerRef  = useRef(null);
  const recordingRef    = useRef(false);

  useEffect(() => {
    if (!audioUrl || !audioPlayerRef.current) return;
    audioPlayerRef.current.pause();
    audioPlayerRef.current.src = audioUrl;
    audioPlayerRef.current.load();
    audioPlayerRef.current.play().catch(() => {});
  }, [audioUrl]);

  useEffect(() => () => stopRecording(), []);

  const stopRecording = useCallback(() => {
    recordingRef.current = false;
    if (rafRef.current)       { cancelAnimationFrame(rafRef.current); rafRef.current = null; }
    if (processorRef.current) { processorRef.current.disconnect(); processorRef.current = null; }
    if (analyserRef.current)  { analyserRef.current.disconnect();  analyserRef.current  = null; }
    if (mediaStreamRef.current) {
      mediaStreamRef.current.getTracks().forEach(t => t.stop());
      mediaStreamRef.current = null;
    }
    if (audioCtxRef.current && audioCtxRef.current.state !== "closed") {
      audioCtxRef.current.close();
      audioCtxRef.current = null;
    }
    setRecording(false);
    setVolume(0);
  }, []);

  async function startRecording() {
    if (!sessionActive || !connected) return;
    setMicError(null);

    let stream;
    try {
      stream = await navigator.mediaDevices.getUserMedia({
        audio: {
          sampleRate:       SAMPLE_RATE,
          channelCount:     1,
          echoCancellation: true,
          noiseSuppression: true,
          autoGainControl:  true,
        }
      });
    } catch (err) {
      if (err.name === "NotAllowedError" || err.name === "PermissionDeniedError") {
        setMicError("Mic blocked. Click 🔒 in address bar → Allow microphone → try again.");
      } else if (err.name === "NotFoundError") {
        setMicError("No microphone found. Check Windows Sound settings.");
      } else {
        setMicError(`Mic error: ${err.message}`);
      }
      return;
    }

    mediaStreamRef.current = stream;
    const ctx = new AudioContext();
    audioCtxRef.current = ctx;
    const source = ctx.createMediaStreamSource(stream);

    const analyser = ctx.createAnalyser();
    analyser.fftSize = 256;
    analyserRef.current = analyser;
    source.connect(analyser);

    const volBuf = new Uint8Array(analyser.frequencyBinCount);
    function tickVolume() {
      if (!recordingRef.current) return;
      analyser.getByteFrequencyData(volBuf);
      const avg = volBuf.reduce((a, b) => a + b, 0) / volBuf.length;
      setVolume(Math.min(100, avg * 2));
      rafRef.current = requestAnimationFrame(tickVolume);
    }
    recordingRef.current = true;
    rafRef.current = requestAnimationFrame(tickVolume);

    const processor = ctx.createScriptProcessor(CHUNK_SAMPLES, 1, 1);
    processorRef.current = processor;

    processor.onaudioprocess = (evt) => {
      if (!websocket.current || websocket.current.readyState !== WebSocket.OPEN) return;

      const float32 = evt.inputBuffer.getChannelData(0);

      let samples = float32;
      if (ctx.sampleRate !== SAMPLE_RATE) {
        const ratio    = ctx.sampleRate / SAMPLE_RATE;
        const outLen   = Math.round(float32.length / ratio);
        const resampled = new Float32Array(outLen);
        for (let i = 0; i < outLen; i++) {
          resampled[i] = float32[Math.min(Math.round(i * ratio), float32.length - 1)];
        }
        samples = resampled;
      }

      const int16 = new Int16Array(samples.length);
      for (let i = 0; i < samples.length; i++) {
        const s  = Math.max(-1, Math.min(1, samples[i]));
        int16[i] = s < 0 ? s * 32768 : s * 32767;
      }
      websocket.current.send(int16.buffer);
    };

    source.connect(processor);
    processor.connect(ctx.destination);
    setRecording(true);
  }

  function toggleRecording() {
    if (recording) stopRecording();
    else startRecording();
  }

  const isActive = sessionActive && connected;

  return (
    <div className={`panel ${recording ? "panel-recording" : ""}`}>

      <div className="panel-header">
        <div className="panel-title">
          <span className="panel-user-id">{userId}</span>
          <span className="panel-label">{label}</span>
        </div>
        <div className={`connection-dot ${connected ? "dot-green" : "dot-gray"}`} />
      </div>

      <div className="panel-section">
        <label className="field-label">Speaking language</label>
        <select
          className="lang-select"
          value={language}
          onChange={e => {
            const newLang = e.target.value;
            setLanguage(newLang);
            if (websocket.current && websocket.current.readyState === WebSocket.OPEN) {
              websocket.current.send(JSON.stringify({
                type: "language_change",
                language: newLang
              }));
            }
          }}
          disabled={recording}
        >
          {languages.map(l => (
            <option key={l.code} value={l.code}>{l.label}</option>
          ))}
        </select>
      </div>

      <div className="panel-section center">
        <button
          className={`mic-btn ${recording ? "mic-btn-active" : ""} ${!isActive ? "mic-btn-disabled" : ""}`}
          onClick={toggleRecording}
          disabled={!isActive}
          title={!isActive ? "Start session first" : recording ? "Stop" : "Speak"}
        >
          <span className="mic-icon">{recording ? "⏹" : "🎙"}</span>
          <span className="mic-label">{recording ? "Stop" : "Speak"}</span>
        </button>

        {recording && (
          <div className="volume-bar-wrap">
            <div className="volume-bar" style={{ width: `${volume}%` }} />
          </div>
        )}

        {micError && <p className="error-text">{micError}</p>}
      </div>

      <div className="panel-section">
        <label className="field-label">{label} said ({language}):</label>
        <div className="text-box">
          {transcript || <span className="placeholder">Transcript appears here...</span>}
        </div>
      </div>

      <div className="panel-section">
        <label className="field-label">Translated for {targetLabel}:</label>
        <div className="text-box text-box-translated">
          {translation || <span className="placeholder">Translation appears here...</span>}
        </div>
      </div>

      <div className="panel-section">
        <label className="field-label">Audio for {targetLabel}</label>
        <audio
          ref={audioPlayerRef}
          controls
          className="audio-player"
        />
      </div>

    </div>
  );
}
