"""
Vantage · Voice — recognise the advisor's own voice.

Open-source speaker embeddings: WeSpeaker ResNet34 (VoxCeleb) run via sherpa-onnx, on the backend.
Nothing leaves our servers for voice recognition.

    POST   /voice/enroll    audio (≥ 20 s of speech) → voiceprint saved / refined (users/{uid}/voice/profile)
    POST   /voice/verify    audio → similarity score against your voiceprint
    GET    /voice/profile   enrolment status
    DELETE /voice/profile   remove voiceprint

Used by Capture (label "you" in every recording) and by live Fluid (is the current speaker you?).

Env:
    VOICE_MODEL_URL     optional override for the ONNX model
    VOICE_MATCH         optional similarity threshold (default 0.45)
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import subprocess
import tempfile
import threading
import urllib.request
from typing import Dict, List, Optional, Tuple

import numpy as np
from fastapi import APIRouter, Depends, File, HTTPException, UploadFile
from fastapi.concurrency import run_in_threadpool

from capture_router import current_advisor

log = logging.getLogger("voice")
router = APIRouter(prefix="/voice", tags=["voice"])

MODEL_URL = os.environ.get(
    "VOICE_MODEL_URL",
    "https://github.com/k2-fsa/sherpa-onnx/releases/download/speaker-recongition-models/wespeaker_en_voxceleb_resnet34_LM.onnx")
MODEL_NAME = "wespeaker_en_voxceleb_resnet34_LM"
MODEL_PATH = os.path.join(tempfile.gettempdir(), "vantage_models", MODEL_NAME + ".onnx")
SR = 16000
MATCH = float(os.environ.get("VOICE_MATCH", "0.45"))          # speaker-level (averaged) threshold
LINE_MATCH = float(os.environ.get("VOICE_LINE_MATCH", "0.6"))  # single-utterance threshold (noisier)
MARGIN = 0.08
MIN_ENROLL_SPEECH = 20.0
_lock = threading.Lock()
_ex = None


# ------------------------------------------------------------------ model
def extractor():
    global _ex
    if _ex is not None:
        return _ex
    with _lock:
        if _ex is None:
            import sherpa_onnx
            if not os.path.exists(MODEL_PATH):
                os.makedirs(os.path.dirname(MODEL_PATH), exist_ok=True)
                tmp = MODEL_PATH + ".part"
                urllib.request.urlretrieve(MODEL_URL, tmp)
                os.replace(tmp, MODEL_PATH)
            cfg = sherpa_onnx.SpeakerEmbeddingExtractorConfig(model=MODEL_PATH, num_threads=1, debug=False, provider="cpu")
            _ex = sherpa_onnx.SpeakerEmbeddingExtractor(cfg)
    return _ex


def _norm(v: np.ndarray) -> np.ndarray:
    n = float(np.linalg.norm(v))
    return v / n if n > 0 else v


def embed(samples: np.ndarray) -> Optional[np.ndarray]:
    """Unit-length speaker embedding for 16 kHz mono float32 audio (≥ ~1 s)."""
    if samples is None or len(samples) < SR:
        return None
    ex = extractor()
    s = ex.create_stream()
    s.accept_waveform(SR, samples.astype(np.float32))
    s.input_finished()
    if not ex.is_ready(s):
        return None
    return _norm(np.array(ex.compute(s), dtype=np.float32))


# ------------------------------------------------------------------ audio
def load_audio(path: str) -> np.ndarray:
    import imageio_ffmpeg
    p = subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), "-v", "error", "-i", path, "-ac", "1", "-ar", str(SR),
                        "-f", "f32le", "-"], capture_output=True)
    if p.returncode != 0:
        raise HTTPException(400, "Could not read audio")
    return np.frombuffer(p.stdout, dtype=np.float32).copy()


def speech_mask(x: np.ndarray, frame: int = 400, hop: int = 160) -> Tuple[np.ndarray, float]:
    """Simple energy VAD → (mask per hop, seconds of speech)."""
    if len(x) < frame:
        return np.zeros(0, bool), 0.0
    n = 1 + (len(x) - frame) // hop
    idx = np.arange(frame)[None, :] + hop * np.arange(n)[:, None]
    rms = np.sqrt((x[idx] ** 2).mean(axis=1) + 1e-12)
    floor = np.percentile(rms, 20)
    thr = max(floor * 3.0, 0.005)
    m = rms > thr
    return m, float(m.sum() * hop / SR)


def speech_only(x: np.ndarray) -> np.ndarray:
    m, _ = speech_mask(x)
    if not m.any():
        return x
    hop = 160
    keep = np.repeat(m, hop)[: len(x)]
    return x[: len(keep)][keep]


def window_embeddings(x: np.ndarray, win_s: float = 6.0) -> List[np.ndarray]:
    sp = speech_only(x)
    w = int(win_s * SR)
    out = []
    for i in range(0, max(1, len(sp) - w // 2), w):
        e = embed(sp[i:i + w])
        if e is not None:
            out.append(e)
    return out


# ------------------------------------------------------------------ profile storage
def _db():
    from capture_router import db
    return db()


def _profile_ref(uid: str):
    return _db().collection("users").document(uid).collection("voice").document("profile")


def get_profile(uid: str) -> Optional[dict]:
    snap = _profile_ref(uid).get()
    return snap.to_dict() if snap.exists else None


def user_threshold(uid: str, default: float) -> float:
    p = get_profile(uid) or {}
    return float(p.get("threshold") or default)


def profile_vector(uid: str) -> Optional[np.ndarray]:
    p = get_profile(uid)
    if not p or not p.get("embedding"):
        return None
    return _norm(np.array(p["embedding"], dtype=np.float32))


def score(vec: np.ndarray, emb: Optional[np.ndarray]) -> Optional[float]:
    return None if emb is None or vec is None else float(np.dot(vec, emb))


# ------------------------------------------------------------------ matching recordings (Capture)
def match_recording(uid: str, audio_path: str, utterances: List[dict]) -> Optional[dict]:
    """Score each diarized speaker and each longer utterance against the advisor's voiceprint.
    Returns {"me_speaker": id|None, "speaker_scores": {...}, "utt_scores": {i: score}} or None if not enrolled."""
    vec = profile_vector(uid)
    if vec is None:
        return None
    thr = user_threshold(uid, MATCH)
    x = load_audio(audio_path)
    by_spk: Dict[str, List[np.ndarray]] = {}
    utt_scores: Dict[int, float] = {}
    for u in sorted(utterances, key=lambda u: -(u.get("end", 0) - u.get("start", 0))):
        a, b = int(u.get("start", 0) * SR), int(u.get("end", 0) * SR)
        if b - a < int(1.5 * SR):
            continue
        sid = str(u.get("speaker_id", "0"))
        if len(by_spk.get(sid, [])) >= 12 and len(utt_scores) > 120:
            continue
        e = embed(x[a:b])
        if e is None:
            continue
        by_spk.setdefault(sid, []).append(e)
        utt_scores[int(u["i"])] = round(float(np.dot(vec, e)), 3)
    spk_scores = {sid: round(float(np.dot(vec, _norm(np.mean(es, axis=0)))), 3) for sid, es in by_spk.items() if es}
    me, mixed = None, []
    if spk_scores:
        ranked = sorted(spk_scores.items(), key=lambda kv: -kv[1])
        top, best = ranked[0]
        second = ranked[1][1] if len(ranked) > 1 else -1.0
        if best >= thr and best - second >= MARGIN:
            me = top
    # a diarized "speaker" that is really you + others (diarization merged voices): don't label it wholesale
    spk_of = {int(u["i"]): str(u.get("speaker_id", "0")) for u in utterances}
    for sid in list(spk_scores):
        sc = [v for i, v in utt_scores.items() if spk_of.get(i) == sid]
        # clearly-you lines AND a sizeable share of clearly-not-you lines under one speaker id
        if len(sc) >= 3 and sum(v >= 0.75 for v in sc) >= 1 and sum(v < LINE_MATCH for v in sc) / len(sc) > 0.25:
            mixed.append(sid)
    if me in mixed:
        me = None
    return {"me_speaker": me, "mixed_speakers": mixed, "speaker_scores": spk_scores, "utt_scores": utt_scores,
            "threshold": thr, "line_threshold": max(LINE_MATCH, thr), "model": MODEL_NAME}


# ------------------------------------------------------------------ endpoints
@router.get("/profile")
def profile(uid: str = Depends(current_advisor)):
    p = get_profile(uid)
    if not p:
        return {"enrolled": False, "min_speech_sec": MIN_ENROLL_SPEECH}
    return {"enrolled": True, "speech_sec": p.get("speech_sec"), "enrollments": len(p.get("enrollments", [])),
            "updated_at": (p.get("updated_at").isoformat() if isinstance(p.get("updated_at"), dt.datetime) else p.get("updated_at")),
            "model": p.get("model"), "self_consistency": p.get("self_consistency"),
            "threshold": p.get("threshold"), "calibration": {"me": p.get("cal_me") or [], "other": p.get("cal_other") or []}}


async def _save_upload(file: UploadFile, td: str) -> str:
    path = os.path.join(td, "in" + (os.path.splitext(file.filename or "")[1][:8] or ".bin"))
    with open(path, "wb") as f:
        while chunk := await file.read(1 << 20):
            f.write(chunk)
    return path


@router.post("/enroll")
async def enroll(file: UploadFile = File(...), uid: str = Depends(current_advisor)):
    with tempfile.TemporaryDirectory() as td:
        path = await _save_upload(file, td)
        x = await run_in_threadpool(load_audio, path)
    _, speech = speech_mask(x)
    if speech < MIN_ENROLL_SPEECH:
        raise HTTPException(400, f"Only {speech:.0f}s of speech detected — please speak for at least {MIN_ENROLL_SPEECH:.0f}s.")
    embs = await run_in_threadpool(window_embeddings, x)
    if len(embs) < 2:
        raise HTTPException(400, "Could not extract a stable voiceprint — try a quieter room.")
    new = _norm(np.mean(embs, axis=0))
    consistency = float(np.mean([np.dot(new, e) for e in embs]))
    ref = _profile_ref(uid)
    old = get_profile(uid) or {}
    enrollments = (old.get("enrollments") or [])[-9:] + [{"embedding": new.tolist(), "speech_sec": round(speech, 1),
                                                          "at": dt.datetime.now(dt.timezone.utc).isoformat()}]
    w = np.array([e["speech_sec"] for e in enrollments], dtype=np.float32)
    combined = _norm(np.average(np.array([e["embedding"] for e in enrollments], dtype=np.float32), axis=0, weights=w))
    ref.set({**{k: old[k] for k in ("threshold",) if k in old},
             "embedding": combined.tolist(), "enrollments": enrollments, "speech_sec": round(float(w.sum()), 1),
             "model": MODEL_NAME, "self_consistency": round(consistency, 3),
             "updated_at": dt.datetime.now(dt.timezone.utc)})
    return {"ok": True, "speech_sec": round(speech, 1), "windows": len(embs), "self_consistency": round(consistency, 3),
            "enrollments": len(enrollments),
            "quality": "good" if consistency >= 0.7 else "ok" if consistency >= 0.55 else "noisy — re-record in a quieter place"}


def _calibrate(p: dict) -> Optional[float]:
    me, other = p.get("cal_me") or [], p.get("cal_other") or []
    if len(me) >= 2 and len(other) >= 2:
        lo, hi = max(other), min(me)
        if hi > lo:                       # clean separation: midpoint between closest you / not-you samples
            return round((hi + lo) / 2, 3)
        return round((float(np.mean(me)) + float(np.mean(other))) / 2, 3)
    return None


@router.post("/verify")
async def verify(file: UploadFile = File(...), label: str = "", uid: str = Depends(current_advisor)):
    """label = 'me' | 'other' records the result as a calibration sample for your personal threshold."""
    vec = profile_vector(uid)
    if vec is None:
        raise HTTPException(400, "Not enrolled yet")
    with tempfile.TemporaryDirectory() as td:
        path = await _save_upload(file, td)
        x = await run_in_threadpool(load_audio, path)
    e = await run_in_threadpool(lambda: embed(speech_only(x)))
    if e is None:
        raise HTTPException(400, "Too little speech")
    sc = float(np.dot(vec, e))
    p = get_profile(uid) or {}
    if label in ("me", "other"):
        key = "cal_me" if label == "me" else "cal_other"
        p[key] = (p.get(key) or [])[-9:] + [round(sc, 3)]
        thr = _calibrate(p)
        if thr is not None:
            p["threshold"] = thr
        _profile_ref(uid).set(p)
    thr = float(p.get("threshold") or LINE_MATCH)
    return {"score": round(sc, 3), "threshold": thr, "is_you": sc >= thr,
            "calibrated": bool(p.get("threshold")), "samples": {"me": len(p.get("cal_me") or []), "other": len(p.get("cal_other") or [])}}


@router.delete("/profile")
def delete_profile(uid: str = Depends(current_advisor)):
    _profile_ref(uid).delete()
    return {"ok": True}
