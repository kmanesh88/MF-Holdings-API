"""
Vantage · Fluid Live — real-time co-pilot.

Browser (Fluid, laptop mic) streams 16 kHz mono PCM16 over a WebSocket. For every utterance:
  1. energy VAD cuts the stream into utterances
  2. voiceprint decides: the advisor (you) or someone else
  3. Sarvam transcribes it (any Indian language, code-mixed)
  4. someone else asked / raised something  → PREP  ("before you answer": points, opener, Fluid cards)
     you spoke                             → NEXT  ("after you answer": follow-ups to steer the conversation)
Every live session is also saved as a Capture recording (audio + lines + voice scores) so it feeds the dataset.

WS  /live/ws        first message: {"type":"start","token":<Firebase ID token>,"conversation_type":"client|rm|org_call",
                                    "client_name":"...","client_context":"<compact portfolio summary>","language":""}
                    then binary PCM16 frames; {"type":"stop"} to end.
Server → client:    {"type":"ready"} | {"type":"line",...} | {"type":"prep",...} | {"type":"next",...} | {"type":"saved",...} | {"type":"error",...}

Env: LIVE_MODEL (default claude-haiku-5-5), SARVAM_API_KEY, ANTHROPIC_API_KEY
"""
from __future__ import annotations

import asyncio
import datetime as dt
import io
import json
import logging
import os
import re
import tempfile
import time
import wave
from typing import List, Optional

import numpy as np
from fastapi import APIRouter, WebSocket, WebSocketDisconnect

log = logging.getLogger("live")
router = APIRouter(prefix="/live", tags=["live"])

LIVE_MODEL = os.environ.get("LIVE_MODEL", "claude-haiku-5-5")
SR = 16000
FRAME = 480                 # 30 ms
END_SILENCE = 0.7           # s of silence that ends an utterance
MAX_UTT = 15.0              # s, force a cut
MIN_UTT = 0.8               # s of speech to bother

CARD_IDS = ["f_tax_equity", "f_tax_harvest", "f_tax_debt", "f_tax_gold", "f_tax_entity", "f_tax_nri", "f_tax_dtaa",
            "f_tax_home", "f_tax_residency", "f_tax_planning", "f_tax_changes", "f_tax_calc", "f_house_view",
            "f_bear_market", "f_sip_lumpsum", "f_market_valuation", "f_inflation", "f_asset_class", "f_gold",
            "f_fed_cycle", "f_fii", "f_dii", "f_us_treasury", "f_inr", "f_oil_macro", "f_geopolitical",
            "f_global_recession", "f_trade_war", "f_us_correlation", "f_china", "f_dxy", "f_it_benefit", "f_oil_sector"]

SYSTEM = """You are Fluid, a live co-pilot for an Indian wealth advisor during a real conversation (client meeting, RM discussion or team call).
You see the recent transcript (who spoke: ADVISOR = the advisor using you, OTHER = anyone else) and the newest line.
Lines may be in Tamil, Malayalam, Hindi, English or mixed.

Rules:
- Be brief and usable at a glance while talking: short phrases, no preamble.
- Only use numbers, rates and facts that appear in CONTEXT or the transcript. Otherwise stay qualitative. Never invent figures.
- Investment-related focus; ignore pleasantries.
- cards: choose up to 3 ids from CARD_IDS that would help on screen.

If the newest line is from OTHER, return:
{"mode":"prep","heard_en":"English meaning","needs_response":true|false,"intent":"short_snake_case","topic":"2-4 words",
 "headline":"what they are really asking/worried about","points":["≤3 points the advisor can make"],"say":"one natural opening line",
 "ask_back":"a clarifying question, or empty","cards":[...]}
needs_response=false for small talk, acknowledgements, or lines not directed at the advisor.

If the newest line is from ADVISOR, return:
{"mode":"next","heard_en":"English meaning","covered":["what the advisor just covered, ≤2 items"],
 "next":["2-3 moves: a follow-up question to ask, a point to add, or how to steer toward the right product/decision"],
 "missed":"one thing worth adding, or empty","cards":[...]}

JSON only. No code fences."""


# ------------------------------------------------------------------ helpers
def _pcm_to_wav(pcm: bytes) -> bytes:
    b = io.BytesIO()
    with wave.open(b, "wb") as w:
        w.setnchannels(1); w.setsampwidth(2); w.setframerate(SR); w.writeframes(pcm)
    return b.getvalue()


def _parse(text: str) -> dict:
    t = re.sub(r"^```(?:json)?\s*|\s*```$", "", (text or "").strip())
    try:
        return json.loads(t)
    except json.JSONDecodeError:
        a, b = t.find("{"), t.rfind("}")
        return json.loads(t[a:b + 1]) if a >= 0 and b > a else {}


def _context_block(uid: str, client_name: str, client_context: str) -> str:
    parts = []
    try:
        from capture_router import db
        best = None
        today = dt.date.today().isoformat()
        for d in db().collection("fluid_insights").where("advisor_id", "==", uid).stream():
            x = d.to_dict()
            if x.get("status") == "approved" and (x.get("valid_until") or "9999") >= today:
                if not best or (x.get("call_date") or "") > (best.get("call_date") or ""):
                    best = x
        if best:
            parts.append("HOUSE VIEW (" + str(best.get("call_date")) + "): " + json.dumps(
                {k: best.get(k) for k in ("summary", "house_views", "events", "talking_points")}, ensure_ascii=False)[:2500])
    except Exception as e:  # noqa: BLE001
        log.warning("house view unavailable: %s", e)
    try:
        from tax_router import rules
        r = rules()
        eq = next(a for a in r["capital_gains"]["assets"] if a["id"] == "listed_equity")
        parts.append(f"TAX (TY {r['meta']['tax_year']}): equity LTCG {eq['ltcg']}% above ₹1.25 lakh after {eq['lt_months']} months, "
                     f"STCG {eq['stcg']}%; debt funds bought after 1 Apr 2023 at slab; hybrids/intl/gold FoF 12.5% after 24 months; "
                     f"new-regime rebate up to ₹12 lakh; NRI dividends 20% or treaty rate.")
    except Exception:
        pass
    if client_name or client_context:
        parts.append(f"CLIENT: {client_name}\n{(client_context or '')[:3000]}")
    return "\n\n".join(parts) or "(no extra context)"


# ------------------------------------------------------------------ session
class LiveSession:
    def __init__(self, ws: WebSocket, uid: str, start: dict):
        self.ws, self.uid = ws, uid
        self.ctype = start.get("conversation_type") or "client"
        self.client_name = (start.get("client_name") or "").strip()
        self.context = _context_block(uid, self.client_name, start.get("client_context") or "")
        self.language = start.get("language") or "unknown"
        self.history: List[dict] = []
        self.buf = bytearray()          # current utterance
        self.silence = 0.0
        self.speech = 0.0
        self.t = 0.0                    # stream clock (s)
        self.utt_start = 0.0
        self.noise = 0.003
        self.i = 0
        self.pcm_file = tempfile.NamedTemporaryFile(delete=False, suffix=".pcm")
        self.sid = None
        self.llm_lock = asyncio.Lock()
        self.tasks: List[asyncio.Task] = []
        from voice_router import profile_vector, user_threshold, LINE_MATCH
        self.vec = profile_vector(uid)
        self.thr = user_threshold(uid, LINE_MATCH) if self.vec is not None else None
        import anthropic
        from sarvamai import SarvamAI
        self.llm = anthropic.Anthropic()
        self.stt = SarvamAI(api_subscription_key=os.environ["SARVAM_API_KEY"])

    async def send(self, msg: dict):
        try:
            await self.ws.send_text(json.dumps(msg, ensure_ascii=False))
        except Exception:
            pass

    def open_capture(self):
        from capture_router import db, now, COL, SCHEMA_VERSION
        ref = db().collection(COL).document()
        self.sid = ref.id
        ref.set({"schema_version": SCHEMA_VERSION, "org_id": None, "consent": None, "advisor_id": self.uid,
                 "client_id": self.client_name or None, "channel": "in_person", "conversation_type": self.ctype,
                 "source": "live", "language_hint": None, "detected_language": None, "num_speakers": 0,
                 "audio_path": f"capture/{self.uid}/{self.sid}/audio.mp3", "duration_sec": 0,
                 "recorded_at": now().isoformat(), "status": "live", "error": None,
                 "speaker_map": {"me": "advisor", "other": {"client": "client", "rm": "colleague", "org_call": "presenter"}.get(self.ctype, "other")},
                 "speaker_map_source": "voice", "me_speaker": "me", "speakers": ["me", "other"],
                 "utterance_count": 0, "created_at": now(), "updated_at": now()})

    # ---- audio in
    async def feed(self, data: bytes):
        self.pcm_file.write(data)
        x = np.frombuffer(data, dtype=np.int16).astype(np.float32) / 32768.0
        for k in range(0, len(x), FRAME):
            f = x[k:k + FRAME]
            if not len(f):
                continue
            dur = len(f) / SR
            rms = float(np.sqrt((f ** 2).mean() + 1e-12))
            voiced = rms > max(self.noise * 3.0, 0.006)
            if not voiced:
                self.noise = 0.98 * self.noise + 0.02 * rms
            if voiced:
                if not self.buf:
                    self.utt_start = self.t
                self.speech += dur
                self.silence = 0.0
                self.buf += (f * 32767).astype(np.int16).tobytes()
            elif self.buf:
                self.silence += dur
                self.buf += (f * 32767).astype(np.int16).tobytes()
            self.t += dur
            if self.buf and (self.silence >= END_SILENCE or len(self.buf) / 2 / SR >= MAX_UTT):
                await self.flush()

    async def flush(self):
        pcm, speech, start = bytes(self.buf), self.speech, self.utt_start
        self.buf, self.speech, self.silence = bytearray(), 0.0, 0.0
        if speech < MIN_UTT:
            return
        self.tasks.append(asyncio.create_task(self.process(pcm, start, start + len(pcm) / 2 / SR)))

    # ---- one utterance
    async def process(self, pcm: bytes, start: float, end: float):
        idx = self.i
        self.i += 1
        x = np.frombuffer(pcm, dtype=np.int16).astype(np.float32) / 32768.0
        me_score = None
        if self.vec is not None:
            from voice_router import embed
            e = await asyncio.to_thread(embed, x)
            me_score = None if e is None else round(float(np.dot(self.vec, e)), 3)
        is_me = me_score is not None and me_score >= self.thr
        try:
            wav = _pcm_to_wav(pcm)

            def _stt():
                last = None
                for model in (os.environ.get("LIVE_STT_MODEL", "saaras:v4"), "saaras:v3"):
                    try:
                        return self.stt.speech_to_text.transcribe(file=("u.wav", wav, "audio/wav"), model=model,
                                                                  mode="codemix", language_code=self.language or "unknown")
                    except Exception as ex:  # noqa: BLE001
                        last = ex
                raise last
            r = await asyncio.to_thread(_stt)
            text = (getattr(r, "transcript", "") or "").strip()
            lang = getattr(r, "language_code", None)
        except Exception as ex:  # noqa: BLE001
            await self.send({"type": "error", "message": f"transcription failed: {ex}"[:200]})
            return
        if not text:
            return
        who = "ADVISOR" if is_me else "OTHER"
        line = {"i": idx, "who": "you" if is_me else "other", "text": text, "me_score": me_score, "start": round(start, 2),
                "end": round(end, 2), "lang": lang}
        self.history.append({"who": who, "text": text, "i": idx})
        await self.send({"type": "line", **line})
        self._save_line(line)
        words = len(text.split())
        if (who == "OTHER" and words >= 3) or (who == "ADVISOR" and words >= 6):
            await self.think(idx, who)

    async def think(self, idx: int, who: str):
        if self.llm_lock.locked() and who == "ADVISOR":
            return                      # don't pile up follow-ups while one is being written
        async with self.llm_lock:
            if self.history and self.history[-1]["i"] > idx + 2:
                return                  # conversation has moved on
            recent = "\n".join(f"{h['who']}: {h['text']}" for h in self.history[-12:])
            prompt = (f"CONVERSATION TYPE: {self.ctype}\nCARD_IDS: {', '.join(CARD_IDS)}\n\nCONTEXT:\n{self.context}\n\n"
                      f"RECENT TRANSCRIPT:\n{recent}\n\nNEWEST LINE ({who}): {self.history[-1]['text'] if self.history else ''}")
            t0 = time.time()
            try:
                msg = await asyncio.to_thread(lambda: self.llm.messages.create(
                    model=LIVE_MODEL, max_tokens=700, system=SYSTEM, messages=[{"role": "user", "content": prompt}]))
                out = _parse("".join(getattr(b, "text", "") for b in msg.content))
            except Exception as ex:  # noqa: BLE001
                await self.send({"type": "error", "message": f"co-pilot failed: {ex}"[:200]})
                return
            out["cards"] = [c for c in (out.get("cards") or []) if c in CARD_IDS][:3]
            mode = out.get("mode") or ("prep" if who == "OTHER" else "next")
            if mode == "prep" and not out.get("needs_response", True):
                await self.send({"type": "heard", "i": idx, "heard_en": out.get("heard_en")})
                return
            await self.send({"type": mode, "i": idx, "ms": int((time.time() - t0) * 1000), **out})
            self._save_insight(idx, mode, out)

    # ---- persistence (Capture)
    def _save_line(self, line: dict):
        try:
            from capture_router import db, COL
            db().collection(COL).document(self.sid).collection("utterances").document(f"{line['i']:05d}").set({
                "i": line["i"], "speaker_id": "me" if line["who"] == "you" else "other", "start": line["start"],
                "end": line["end"], "text_codemix": line["text"], "text_en": None, "ai_tags": None, "human_tags": None,
                "reviewed": False, "me_score": line["me_score"]})
        except Exception as e:  # noqa: BLE001
            log.warning("save line failed: %s", e)

    def _save_insight(self, idx: int, mode: str, out: dict):
        try:
            from capture_router import db, COL
            db().collection(COL).document(self.sid).collection("utterances").document(f"{idx:05d}").update(
                {"text_en": out.get("heard_en"), "live_" + mode: {k: out.get(k) for k in
                 ("intent", "topic", "headline", "points", "say", "ask_back", "covered", "next", "missed", "cards") if k in out}})
        except Exception as e:  # noqa: BLE001
            log.warning("save insight failed: %s", e)

    async def close(self):
        if self.buf:
            await self.flush()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        self.pcm_file.close()
        try:
            await asyncio.to_thread(self._finalise)
            await self.send({"type": "saved", "session_id": self.sid, "lines": self.i})
        except Exception as e:  # noqa: BLE001
            log.warning("finalise failed: %s", e)
        finally:
            try:
                os.unlink(self.pcm_file.name)
            except OSError:
                pass

    def _finalise(self):
        import imageio_ffmpeg, subprocess
        from capture_router import db, bucket, now, COL, process_session
        ref = db().collection(COL).document(self.sid)
        mp3 = self.pcm_file.name + ".mp3"
        subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), "-y", "-f", "s16le", "-ar", str(SR), "-ac", "1",
                        "-i", self.pcm_file.name, "-b:a", "48k", mp3], capture_output=True)
        if os.path.exists(mp3) and os.path.getsize(mp3) > 0:
            bucket().blob(f"capture/{self.uid}/{self.sid}/audio.mp3").upload_from_filename(mp3, content_type="audio/mpeg")
            os.unlink(mp3)
        ref.update({"status": "uploaded", "duration_sec": round(self.t, 1), "utterance_count": self.i, "updated_at": now()})
        process_session(self.sid, "tag")     # adds English + full tags so the session joins the dataset


@router.websocket("/ws")
async def live_ws(ws: WebSocket):
    await ws.accept()
    sess: Optional[LiveSession] = None
    try:
        first = json.loads(await ws.receive_text())
        if first.get("type") != "start" or not first.get("token"):
            await ws.send_text(json.dumps({"type": "error", "message": "start message with token required"}))
            await ws.close()
            return
        from capture_router import _init_firebase
        from firebase_admin import auth as fb_auth
        _init_firebase()
        try:
            uid = fb_auth.verify_id_token(first["token"])["uid"]
        except Exception:
            await ws.send_text(json.dumps({"type": "error", "message": "invalid token"}))
            await ws.close()
            return
        sess = LiveSession(ws, uid, first)
        await asyncio.to_thread(sess.open_capture)
        await sess.send({"type": "ready", "session_id": sess.sid, "voiceprint": sess.vec is not None,
                         "threshold": sess.thr})
        while True:
            msg = await ws.receive()
            if msg.get("type") == "websocket.disconnect":
                break
            if msg.get("bytes"):
                await sess.feed(msg["bytes"])
            elif msg.get("text"):
                m = json.loads(msg["text"])
                if m.get("type") == "stop":
                    break
    except WebSocketDisconnect:
        pass
    except Exception as e:  # noqa: BLE001
        log.exception("live session error")
        try:
            await ws.send_text(json.dumps({"type": "error", "message": str(e)[:200]}))
        except Exception:
            pass
    finally:
        if sess:
            await sess.close()
        try:
            await ws.close()
        except Exception:
            pass
