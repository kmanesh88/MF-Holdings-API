"""
Vantage · Capture module
Recording engine that builds Fluid's real-world, multilingual conversation dataset.

Pipeline:
  upload (any audio) -> ffmpeg to 16 kHz mono mp3 -> Firebase Storage
  -> Sarvam batch STT (codemix + diarization + keyterms)
  -> Claude: English translation + intent / emotion / entity tags + advisor-speaker guess
  -> Firestore: capture_sessions/{sid} + capture_sessions/{sid}/utterances/{00000}
  -> advisor reviews / corrects tags in capture.html -> export JSONL dataset

Mount in main.py:
    from capture_router import router as capture_router
    app.include_router(capture_router)

Env vars:
    FIREBASE_SERVICE_ACCOUNT_JSON   (already on Render)
    FIREBASE_STORAGE_BUCKET         optional, defaults to <project_id>.firebasestorage.app
    SARVAM_API_KEY
    ANTHROPIC_API_KEY
    SARVAM_STT_MODEL                optional, default saaras:v4
    CAPTURE_TAG_MODEL               optional, default claude-sonnet-5-5
"""
import os
import re
import json
import logging
import tempfile
import subprocess
import datetime as dt
from typing import Any, Optional, List, Dict

from fastapi import (APIRouter, UploadFile, File, Form, Header, HTTPException,
                     BackgroundTasks, Depends, Query)
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

import firebase_admin
from firebase_admin import credentials, firestore, auth as fb_auth, storage

log = logging.getLogger("capture")
router = APIRouter(prefix="/capture", tags=["capture"])

# ---------------------------------------------------------------- config
SCHEMA_VERSION = 1
COL = "capture_sessions"
STT_MODEL = os.environ.get("SARVAM_STT_MODEL", "saaras:v4")
TAG_MODEL = os.environ.get("CAPTURE_TAG_MODEL", "claude-sonnet-5-5")
MAX_SECONDS = 2 * 60 * 60          # Sarvam batch limit per file
TAG_CHUNK = 40                     # utterances per Claude call
CHANNELS = {"in_person", "phone", "video"}
ROLES = {"advisor", "client", "colleague", "presenter", "other"}
# client   = advisor with a client (often the whole family)
# rm       = advisor with relationship managers (questions, coaching, client cases)
# org_call = organisation / team calls (market views, house views, announcements)
CONVERSATION_TYPES = {"client", "rm", "org_call"}
CTYPE_ALIASES = {"team": "rm"}
PROCESSING = {"uploaded", "transcribing", "tagging"}

INTENTS: Dict[str, str] = {
    "stop_sip_pause":        "Wants to stop / pause SIP",
    "redeem_withdraw":       "Wants to redeem or withdraw money",
    "market_fear":           "Worried about market fall / volatility",
    "return_dissatisfaction": "Unhappy with returns",
    "fund_performance":      "Asks why a fund / category is doing well or badly",
    "compare_safe_assets":   "Compares with FD, gold, real estate, insurance, other 'safe' options",
    "new_investment":        "Has money to invest / wants to add",
    "product_inquiry":       "Asks about a specific product (PMS, AIF, SIF, NFO, stock, bond, NPS)",
    "tax_query":             "General tax question: how much tax, slab, regime, ELSS / 80C",
    "tax_harvesting":        "Booking gains/losses for tax: ₹1.25 lakh harvesting, set-off, timing a redemption",
    "tax_crossborder":       "NRI / OCI / returning NRI / DTAA / TDS / US-UK home-country tax (PFIC etc.)",
    "tax_structure":         "Which entity should hold it: HUF, trust, LLP, company, gifting, clubbing",
    "goal_planning":         "Talks about goals: education, retirement, house, marriage",
    "liquidity_need":        "Upcoming need for cash / emergency",
    "risk_appetite":         "States how much risk they can or can't take",
    "trust_service":         "Complaint or doubt about advisor, platform or service",
    "third_party_opinion":   "Cites friend, relative, YouTube, news or tip",
    "fees_costs":            "Expense ratio, commission, charges",
    "admin_request":         "KYC, nominee, statements, mandate, address change",
    "small_talk":            "Rapport / non-finance chat",
    "acknowledgement":       "Ok / yes / understood with no new content",
    "other":                 "Nothing above fits",
}
# What the person explaining says (advisor, presenter, senior colleague) — tagged too, so Fluid learns answers, not just questions
SPEAK_INTENTS: Dict[str, str] = {
    "market_view":           "View on markets / economy / rates / global events",
    "house_view_allocation": "House view or recommended asset allocation / over-underweight",
    "data_point":            "A specific number, fact or dated event (index level, Fed date, valuation)",
    "product_explanation":   "Explains how a fund / product / structure works",
    "recommendation":        "Recommends a specific action, fund or switch",
    "risk_explanation":      "Explains risk, volatility, drawdowns, time horizon",
    "tax_explanation":       "Explains tax treatment or tax planning",
    "reassurance":           "Behavioural reassurance — stay invested, don't panic",
    "objection_handling":    "Answers a doubt or pushback",
    "discovery_question":    "Asks the client/RM about goals, needs, situation",
    "coaching":              "Guidance to RMs on how to handle clients / pitch / process",
    "process_next_steps":    "Next steps, paperwork, follow-ups, logistics",
    "announcement":          "Organisational update, target, policy, launch",
}
ASK_INTENTS = dict(INTENTS)
INTENTS = {**ASK_INTENTS, **SPEAK_INTENTS}
# Intent → Fluid cards that should appear (lets the dataset score and train Fluid's triggers)
FLUID_CARDS = {
    "stop_sip_pause": ["f_bear_market", "f_sip_lumpsum"], "market_fear": ["f_bear_market", "f_market_valuation"],
    "redeem_withdraw": ["f_bear_market", "f_tax_calc"], "return_dissatisfaction": ["f_bear_market"],
    "compare_safe_assets": ["f_inflation", "f_asset_class", "f_tax_debt"],
    "tax_query": ["f_tax_equity", "f_tax_changes"], "tax_harvesting": ["f_tax_harvest", "f_tax_equity"],
    "tax_crossborder": ["f_tax_nri", "f_tax_dtaa", "f_tax_home", "f_tax_residency"],
    "tax_structure": ["f_tax_entity", "f_tax_planning"], "fees_costs": [], "third_party_opinion": [],
    "market_view": ["f_house_view", "f_market_valuation"], "house_view_allocation": ["f_house_view", "f_asset_class"],
    "tax_explanation": ["f_tax_equity"], "reassurance": ["f_bear_market"], "risk_explanation": ["f_bear_market"],
}

EMOTIONS = ["calm", "curious", "anxious", "frustrated", "skeptical", "excited", "confused"]

# Up to 50 keyterms (Sarvam limit), client-specific fund names first.
BASE_KEYTERMS = [
    "Parag Parikh", "PPFAS", "HDFC", "ICICI Prudential", "SBI", "Kotak", "Axis", "Nippon",
    "Mirae", "Aditya Birla Sun Life", "DSP", "Sundaram", "Tata", "UTI", "Franklin Templeton",
    "Motilal Oswal", "Quant", "Canara Robeco", "Edelweiss", "Invesco", "Bandhan", "HSBC",
    "Baroda BNP Paribas", "Mahindra Manulife", "WhiteOak", "360 ONE", "Scripbox",
    "SIP", "SWP", "STP", "NAV", "XIRR", "NPS", "PMS", "AIF", "SIF", "ELSS", "NFO",
    "arbitrage", "flexi cap", "small cap", "mid cap", "large cap", "liquid fund",
    "gilt", "FD", "LTCG", "STCG",
]

# ---------------------------------------------------------------- clients
_db = None


def _init_firebase():
    if not firebase_admin._apps:
        sa = json.loads(os.environ["FIREBASE_SERVICE_ACCOUNT_JSON"])
        firebase_admin.initialize_app(credentials.Certificate(sa))


def db():
    global _db
    _init_firebase()
    if _db is None:
        _db = firestore.client()
    return _db


def bucket():
    _init_firebase()
    name = os.environ.get("FIREBASE_STORAGE_BUCKET")
    if not name:  # default bucket for projects created after Sept 2024
        name = json.loads(os.environ["FIREBASE_SERVICE_ACCOUNT_JSON"])["project_id"] + ".firebasestorage.app"
    return storage.bucket(name)


def sarvam():
    from sarvamai import SarvamAI
    return SarvamAI(api_subscription_key=os.environ["SARVAM_API_KEY"])


def now():
    return dt.datetime.now(dt.timezone.utc)


# ---------------------------------------------------------------- auth
def current_advisor(authorization: Optional[str] = Header(None)) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "Missing token")
    _init_firebase()
    try:
        return fb_auth.verify_id_token(authorization[7:])["uid"]
    except Exception:
        raise HTTPException(401, "Invalid token")


def _owned(sid: str, uid: str):
    ref = db().collection(COL).document(sid)
    snap = ref.get()
    if not snap.exists or snap.to_dict().get("advisor_id") != uid:
        raise HTTPException(404, "Session not found")
    return ref, snap.to_dict()


# ---------------------------------------------------------------- audio
_TIME_RE = re.compile(r"time=(\d+):(\d+):(\d+(?:\.\d+)?)")
_DUR_RE = re.compile(r"Duration: (\d+):(\d+):(\d+(?:\.\d+)?)")


def _hms(m):
    return int(m[0]) * 3600 + int(m[1]) * 60 + float(m[2])


def to_mp3(src: str, dst: str) -> float:
    """Normalise any input (webm/opus, m4a, amr, wav, mp4...) to 16 kHz mono mp3. Returns seconds."""
    import imageio_ffmpeg
    ff = imageio_ffmpeg.get_ffmpeg_exe()
    p = subprocess.run([ff, "-y", "-i", src, "-vn", "-ac", "1", "-ar", "16000", "-b:a", "48k", dst],
                       capture_output=True, text=True)
    if p.returncode != 0 or not os.path.exists(dst) or os.path.getsize(dst) == 0:
        raise HTTPException(400, "Could not read this audio file")
    times = _TIME_RE.findall(p.stderr)          # progress lines; last one = output length
    if times:
        return round(_hms(times[-1]), 1)
    d = _DUR_RE.search(p.stderr)
    return round(_hms(d.groups()), 1) if d else 0.0


# ---------------------------------------------------------------- keyterms
def keyterms(client_id: Optional[str]) -> List[str]:
    terms: List[str] = []
    if client_id:
        try:
            snap = db().collection("client_holdings").document(client_id).get()
            if snap.exists:
                d = snap.to_dict() or {}
                rows = d.get("holdings") or d.get("funds") or []
                for r in rows:
                    if isinstance(r, dict):
                        name = r.get("fund_name") or r.get("scheme") or r.get("name")
                        if name:
                            terms.append(str(name)[:64])
        except Exception:
            log.warning("keyterms: could not read client_holdings for %s", client_id)
    seen, out = set(), []
    for t in terms[:20] + BASE_KEYTERMS:
        k = t.lower()
        if k not in seen:
            seen.add(k)
            out.append(t)
    return out[:50]


# ---------------------------------------------------------------- pipeline
def process_session(sid: str, stage: str = "all"):
    ref = db().collection(COL).document(sid)
    snap = ref.get()
    if not snap.exists:
        return
    s = snap.to_dict()
    try:
        if stage == "all":
            ref.update({"status": "transcribing", "error": None, "updated_at": now()})
            entries, lang, job_id = transcribe(s)
            write_utterances(ref, entries)
            identify_me(ref)
            ref.update({
                "detected_language": lang,
                "sarvam_job_id": job_id,
                "utterance_count": len(entries),
                "speakers": sorted({str(e.get("speaker_id", "0")) for e in entries}),
            })
        cur = ref.get().to_dict() or {}
        if stage == "tag" and not cur.get("voice_match") and cur.get("source") != "live":
            identify_me(ref)          # voiceprint may have been enrolled after the first run
        ref.update({"status": "tagging", "updated_at": now()})
        tag_session(ref)
        ref.update({"status": "ready", "processed_at": now(), "updated_at": now()})
    except Exception as e:  # noqa: BLE001
        log.exception("capture: session %s failed", sid)
        ref.update({"status": "failed", "error": str(e)[:500], "updated_at": now()})


def transcribe(s: dict):
    folder = os.path.dirname(s["audio_path"])
    with tempfile.TemporaryDirectory() as td:
        local = os.path.join(td, "audio.mp3")
        bucket().blob(s["audio_path"]).download_to_filename(local)

        kwargs = dict(model=STT_MODEL, mode="codemix", with_diarization=True)
        if int(s.get("num_speakers") or 0) > 0:      # 0 / missing = let Sarvam detect how many people spoke
            kwargs["num_speakers"] = int(s["num_speakers"])
        if s.get("language_hint"):
            kwargs["language_code"] = s["language_hint"]
        terms = keyterms(s.get("client_id"))
        if terms:
            kwargs["keyterms"] = terms

        job = sarvam().speech_to_text_job.create_job(**kwargs)
        job.upload_files(file_paths=[local])
        job.start()
        job.wait_until_complete(poll_interval=10, timeout=3600)

        res = job.get_file_results()
        if not res.get("successful"):
            err = (res.get("failed") or [{}])[0].get("error_message", "unknown error")
            raise RuntimeError(f"Sarvam: {err}")

        out = os.path.join(td, "out")
        os.makedirs(out)
        job.download_outputs(output_dir=out)
        files = [f for f in os.listdir(out) if f.endswith(".json")]
        if not files:
            raise RuntimeError("Sarvam returned no transcript")
        with open(os.path.join(out, files[0]), encoding="utf-8") as f:
            data = json.load(f)

    # keep raw output so we can re-process without paying for STT again
    bucket().blob(f"{folder}/sarvam.json").upload_from_string(
        json.dumps(data, ensure_ascii=False), content_type="application/json")

    entries = (data.get("diarized_transcript") or {}).get("entries") or []
    if not entries:   # no diarization returned: fall back to timestamp chunks, single speaker
        ts = data.get("timestamps") or {}
        entries = [{"transcript": c, "start_time_seconds": a, "end_time_seconds": b, "speaker_id": "0"}
                   for c, a, b in zip(ts.get("chunks", []), ts.get("start_time_seconds", []),
                                      ts.get("end_time_seconds", []))]
    entries = [e for e in entries if (e.get("transcript") or "").strip()]
    return entries, data.get("language_code"), getattr(job, "job_id", None)


def identify_me(ref):
    """Find the advisor's own voice among diarized speakers (no-op if no voiceprint enrolled)."""
    try:
        from voice_router import match_recording
        s = ref.get().to_dict() or {}
        utts = [d.to_dict() for d in ref.collection("utterances").stream()]
        with tempfile.TemporaryDirectory() as td:
            local = os.path.join(td, "a.mp3")
            bucket().blob(s["audio_path"]).download_to_filename(local)
            res = match_recording(s["advisor_id"], local, utts)
        if not res:
            return
        b, n = db().batch(), 0
        for i, sc in res.pop("utt_scores", {}).items():
            b.update(ref.collection("utterances").document(f"{int(i):05d}"), {"me_score": sc})
            n += 1
            if n == 400:
                b.commit(); b, n = db().batch(), 0
        if n:
            b.commit()
        ref.update({"voice_match": res, "me_speaker": res.get("me_speaker")})
    except Exception as e:  # noqa: BLE001 — voice ID must never break a recording
        log.warning("voice identification skipped: %s", e)


def _delete_collection(col):
    while True:
        docs = list(col.limit(400).stream())
        if not docs:
            return
        b = db().batch()
        for d in docs:
            b.delete(d.reference)
        b.commit()


def write_utterances(ref, entries):
    col = ref.collection("utterances")
    _delete_collection(col)
    b, n = db().batch(), 0
    for i, e in enumerate(entries):
        b.set(col.document(f"{i:05d}"), {
            "i": i,
            "speaker_id": str(e.get("speaker_id", "0")),
            "start": float(e.get("start_time_seconds") or 0),
            "end": float(e.get("end_time_seconds") or 0),
            "text_codemix": e["transcript"].strip(),
            "text_en": None,
            "ai_tags": None,
            "human_tags": None,
            "reviewed": False,
        })
        n += 1
        if n == 400:
            b.commit()
            b, n = db().batch(), 0
    if n:
        b.commit()


TAG_SYSTEM = f"""You annotate transcripts of Indian wealth-management conversations to build a training dataset for an advisor co-pilot.
Every line matters — tag what EVERY speaker says, whoever they are.

Transcripts are code-mixed: English words in Latin script; Tamil, Malayalam, Hindi or other Indic words in native script.
Speech-to-text can mangle fund or company names; correct obvious ones in the translation.
There may be many speakers (a client's whole family, several RMs, several presenters).

For EVERY utterance under "Annotate", return:
- i: the index shown after #
- en: faithful English translation. Keep tone and hedging ("I'm a little scared", not "I am concerned"). Keep finance terms as spoken.
- intent: ONE code. Questions, concerns, needs and situations → ASK codes. Explanations, views, answers, advice → SPEAK codes.
  Anyone can use either list (a client can state a fact; an RM can explain). "other" only if nothing fits.
- emotion: one of {", ".join(EMOTIONS)}
- intensity: 1 (mild) to 3 (strong)
- entities: funds, AMCs, stocks, instruments, amounts, dates or events mentioned, as short strings ([] if none)

Also return speaker_roles: a role for every speaker id seen in this chunk —
  advisor   = the recording advisor (leads a client meeting, or the senior person answering RMs)
  client    = any client or client family member
  colleague = relationship managers / team members asking or discussing
  presenter = someone presenting a market / house view or organisational update on a team call
  other

ASK codes:
""" + "\n".join(f"- {k}: {v}" for k, v in ASK_INTENTS.items()) + """

SPEAK codes:
""" + "\n".join(f"- {k}: {v}" for k, v in SPEAK_INTENTS.items()) + """

Respond with JSON only, no prose, no code fences:
{"speaker_roles":{"0":"advisor","1":"client"},"utterances":[{"i":0,"en":"...","intent":"...","emotion":"...","intensity":1,"entities":[]}]}"""

CTYPE_CONTEXT = {
    "client": "Conversation type: CLIENT MEETING — the advisor with a client, possibly several family members.",
    "rm": "Conversation type: RM CONVERSATION — the senior advisor with relationship managers (questions, client cases, coaching).",
    "org_call": "Conversation type: ORGANISATION CALL — internal team call with presenters (market views, house views, updates) and listeners.",
}


def _parse_json(text: str) -> dict:
    text = text.strip()
    text = re.sub(r"^```(?:json)?\s*|\s*```$", "", text)
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        a, b = text.find("{"), text.rfind("}")
        if a >= 0 and b > a:
            return json.loads(text[a:b + 1])
        raise


def _tag_chunk(client, chunk, ctx, conversation_type="client", me=None) -> dict:
    lines = [CTYPE_CONTEXT.get(conversation_type, CTYPE_CONTEXT["client"])]
    if me is not None:
        lines.append(f"Speaker {me} is the recording advisor — confirmed by voice recognition. Give speaker {me} the role 'advisor' "
                     "and no other speaker that role.")
    lines.append("Lines marked (advisor voice) were spoken by the recording advisor (voice recognition), even if the speaker id is shared.")
    lines.append("")
    if ctx:
        lines.append("Context (do not annotate):")
        lines += [f"[speaker {u['speaker_id']}] {u['text_codemix']}" for u in ctx]
        lines.append("")
    lines.append("Annotate:")
    lines += [f"#{u['i']} [speaker {u['speaker_id']}]{' (advisor voice)' if (u.get('me_score') or 0) >= 0.6 else ''} {u['text_codemix']}"
              for u in chunk]
    msg = client.messages.create(model=TAG_MODEL, max_tokens=8000, system=TAG_SYSTEM,
                                 messages=[{"role": "user", "content": "\n".join(lines)}])
    text = "".join(getattr(b, "text", "") for b in msg.content)
    return _parse_json(text)


def tag_session(ref):
    import anthropic
    client = anthropic.Anthropic()
    docs = sorted((d.to_dict() for d in ref.collection("utterances").stream()), key=lambda u: u["i"])
    if not docs:
        return
    ctype = CTYPE_ALIASES.get((ref.get().to_dict() or {}).get("conversation_type", "client"),
                              (ref.get().to_dict() or {}).get("conversation_type", "client"))
    votes: Dict[str, Dict[str, int]] = {}
    me = (ref.get().to_dict() or {}).get("me_speaker")
    for start in range(0, len(docs), TAG_CHUNK):
        chunk = docs[start:start + TAG_CHUNK]
        ctx = docs[max(0, start - 6):start]
        try:
            result = _tag_chunk(client, chunk, ctx, ctype, me)
        except Exception:  # one retry, then give up on this chunk only
            log.warning("tag chunk %s failed, retrying", start)
            result = _tag_chunk(client, chunk, ctx, ctype, me)
        for sp, role in (result.get("speaker_roles") or {}).items():
            if role in ROLES:
                n_lines = sum(1 for u in chunk if u["speaker_id"] == str(sp)) or 1
                votes.setdefault(str(sp), {}).setdefault(role, 0)
                votes[str(sp)][role] += n_lines
        by_i = {int(u["i"]): u for u in result.get("utterances", []) if "i" in u}
        b = db().batch()
        for u in chunk:
            t = by_i.get(u["i"])
            if not t:
                continue
            intent = t.get("intent") if t.get("intent") in INTENTS else "other"
            emotion = t.get("emotion") if t.get("emotion") in EMOTIONS else "calm"
            try:
                intensity = max(1, min(3, int(t.get("intensity") or 1)))
            except (TypeError, ValueError):
                intensity = 1
            b.update(ref.collection("utterances").document(f"{u['i']:05d}"), {
                "text_en": t.get("en"),
                "ai_tags": {"intent": intent, "emotion": emotion, "intensity": intensity,
                            "entities": [str(x) for x in (t.get("entities") or [])][:10]},
            })
        b.commit()

    session = ref.get().to_dict()
    if session.get("speaker_map_source") not in ("human", "voice"):
        speakers = sorted({u["speaker_id"] for u in docs})
        default = {"client": "client", "rm": "colleague", "org_call": "presenter"}.get(ctype, "other")
        smap = {sp: (max(votes[sp], key=votes[sp].get) if votes.get(sp) else default) for sp in speakers}
        if me is not None:
            smap = {sp: ("advisor" if sp == me else (default if r == "advisor" else r)) for sp, r in smap.items()}
        ref.update({"speaker_map": smap, "speaker_map_source": "ai", "speakers": speakers})
    if ctype == "org_call":
        try:
            extract_insights(ref, client)
        except Exception as e:  # noqa: BLE001 — insights are a bonus; never fail the session
            log.warning("insight extraction failed: %s", e)


INSIGHT_SYSTEM = """You turn an internal wealth-management team call into structured, dated market context for advisors.
Use only what was said. Do not add outside knowledge. Keep each item short and specific.
Return JSON only, no prose, no code fences:
{"summary": "3-5 sentences",
 "house_views": [{"asset": "e.g. Equity / Mid & small cap / Debt duration / Gold / US equity", "stance": "overweight | neutral | underweight | add | reduce | hold", "rationale": "..."}],
 "events": [{"date": "YYYY-MM-DD or null", "event": "...", "why_it_matters": "..."}],
 "data_points": [{"fact": "...", "as_of": "YYYY-MM-DD or null"}],
 "talking_points": ["ready-to-say lines for client conversations"],
 "valid_until": "YYYY-MM-DD — when this view should be treated as stale (default ~30 days after the call)"}"""


def extract_insights(ref, client):
    docs = sorted((d.to_dict() for d in ref.collection("utterances").stream()), key=lambda u: u["i"])
    s = ref.get().to_dict() or {}
    call_date = (s.get("recorded_at") or now().isoformat())[:10]
    text = "\n".join(f"[{(s.get('speaker_map') or {}).get(u['speaker_id'], u['speaker_id'])}] "
                     f"{u.get('text_en') or u['text_codemix']}" for u in docs)[:150000]
    msg = client.messages.create(model=TAG_MODEL, max_tokens=4000, system=INSIGHT_SYSTEM,
                                 messages=[{"role": "user", "content": f"Call date: {call_date}\n\nTranscript:\n{text}"}])
    data = _parse_json("".join(getattr(b, "text", "") for b in msg.content))
    data["call_date"] = call_date
    ref.update({"insights": data})
    db().collection("fluid_insights").document(ref.id).set({
        **data, "session_id": ref.id, "advisor_id": s.get("advisor_id"), "status": "pending",
        "created_at": now(), "updated_at": now(),
    })


# ---------------------------------------------------------------- endpoints
@router.get("/taxonomy")
def taxonomy():
    return {"intents": INTENTS, "ask_intents": ASK_INTENTS, "speak_intents": SPEAK_INTENTS, "emotions": EMOTIONS,
            "channels": sorted(CHANNELS), "roles": sorted(ROLES), "conversation_types": sorted(CONVERSATION_TYPES)}


@router.post("/sessions")
async def create_session(bg: BackgroundTasks,
                         file: UploadFile = File(...),
                         client_id: str = Form(""),
                         channel: str = Form("in_person"),
                         language_hint: str = Form(""),
                         num_speakers: int = Form(0),
                         recorded_at: str = Form(""),
                         source: str = Form("recorded"),
                         conversation_type: str = Form("client"),
                         uid: str = Depends(current_advisor)):
    if channel not in CHANNELS:
        raise HTTPException(400, f"channel must be one of {sorted(CHANNELS)}")
    ref = db().collection(COL).document()
    sid = ref.id
    ext = os.path.splitext(file.filename or "")[1][:8] or ".bin"
    with tempfile.TemporaryDirectory() as td:
        raw = os.path.join(td, "raw" + ext)
        with open(raw, "wb") as f:
            while chunk := await file.read(1 << 20):
                f.write(chunk)
        mp3 = os.path.join(td, "audio.mp3")
        secs = await run_in_threadpool(to_mp3, raw, mp3)
        if secs > MAX_SECONDS:
            raise HTTPException(400, "Recording is longer than 2 hours; split it and upload in parts")
        if 0 < secs < 3:
            raise HTTPException(400, "Recording is too short")
        path = f"capture/{uid}/{sid}/audio.mp3"
        await run_in_threadpool(lambda: bucket().blob(path).upload_from_filename(mp3, content_type="audio/mpeg"))

    ref.set({
        "schema_version": SCHEMA_VERSION,
        # commercial-readiness slots: unused for now, populated at launch
        "org_id": None,
        "consent": None,
        # core
        "advisor_id": uid,
        "client_id": client_id.strip() or None,
        "channel": channel,
        "conversation_type": (CTYPE_ALIASES.get(conversation_type, conversation_type)
                              if CTYPE_ALIASES.get(conversation_type, conversation_type) in CONVERSATION_TYPES else "client"),
        "source": source if source in {"recorded", "uploaded"} else "recorded",
        "language_hint": language_hint or None,
        "detected_language": None,
        "num_speakers": max(0, min(10, num_speakers)),
        "audio_path": path,
        "duration_sec": secs,
        "recorded_at": recorded_at or now().isoformat(),
        "status": "uploaded",
        "error": None,
        "speaker_map": None,
        "speaker_map_source": None,
        "utterance_count": 0,
        "created_at": now(),
        "updated_at": now(),
    })
    bg.add_task(process_session, sid)
    return {"session_id": sid, "duration_sec": secs, "status": "uploaded"}


def _session_out(sid, d):
    d = dict(d)
    d["id"] = sid
    for k in ("created_at", "updated_at", "processed_at"):
        if isinstance(d.get(k), dt.datetime):
            d[k] = d[k].isoformat()
    return d


@router.get("/sessions")
def list_sessions(trash: bool = False, uid: str = Depends(current_advisor)):
    snaps = db().collection(COL).where("advisor_id", "==", uid).stream()
    rows = [_session_out(s.id, s.to_dict()) for s in snaps]
    rows = [r for r in rows if bool(r.get("deleted_at")) == trash]
    for r in rows:
        if isinstance(r.get("deleted_at"), dt.datetime):
            r["deleted_at"] = r["deleted_at"].isoformat()
    rows.sort(key=lambda r: r.get("created_at") or "", reverse=True)
    for r in rows:   # reviewed counts are cheap enough at this scale
        if r["status"] == "ready":
            ref = db().collection(COL).document(r["id"]).collection("utterances")
            r["reviewed_count"] = sum(1 for _ in ref.where("reviewed", "==", True).stream())
    return rows


@router.get("/sessions/{sid}")
def get_session(sid: str, uid: str = Depends(current_advisor)):
    ref, d = _owned(sid, uid)
    utts = sorted((u.to_dict() for u in ref.collection("utterances").stream()), key=lambda u: u["i"])
    return {"session": _session_out(sid, d), "utterances": utts}


@router.get("/sessions/{sid}/audio")
def audio_url(sid: str, uid: str = Depends(current_advisor)):
    _, d = _owned(sid, uid)
    url = bucket().blob(d["audio_path"]).generate_signed_url(
        expiration=dt.timedelta(hours=2), version="v4", method="GET")
    return {"url": url}


class SpeakerMap(BaseModel):
    speaker_map: Dict[str, str]


@router.patch("/sessions/{sid}/speakers")
def set_speakers(sid: str, body: SpeakerMap, uid: str = Depends(current_advisor)):
    ref, _ = _owned(sid, uid)
    if any(v not in ROLES for v in body.speaker_map.values()):
        raise HTTPException(400, f"roles must be in {sorted(ROLES)}")
    ref.update({"speaker_map": body.speaker_map, "speaker_map_source": "human", "updated_at": now()})
    return {"ok": True}


class SessionUpdate(BaseModel):
    conversation_type: Optional[str] = None
    client_id: Optional[str] = None
    num_speakers: Optional[int] = None


@router.patch("/sessions/{sid}")
def update_session(sid: str, body: SessionUpdate, uid: str = Depends(current_advisor)):
    ref, _ = _owned(sid, uid)
    upd = {"updated_at": now()}
    if body.conversation_type is not None:
        ct = CTYPE_ALIASES.get(body.conversation_type, body.conversation_type)
        if ct not in CONVERSATION_TYPES:
            raise HTTPException(400, f"conversation_type must be one of {sorted(CONVERSATION_TYPES)}")
        upd["conversation_type"] = ct
        upd["speaker_map_source"] = None   # let the AI re-guess roles for the new type
    if body.client_id is not None:
        upd["client_id"] = body.client_id.strip() or None
    if body.num_speakers is not None:
        upd["num_speakers"] = max(0, min(10, body.num_speakers))
    ref.update(upd)
    return {"ok": True}


# ---------------------------------------------------------------- Fluid insights (from organisation calls)
@router.get("/insights")
def list_insights(status: str = "approved", active: bool = False, uid: str = Depends(current_advisor)):
    q = db().collection("fluid_insights").where("advisor_id", "==", uid)
    rows = []
    today = dt.date.today().isoformat()
    for d in q.stream():
        x = d.to_dict()
        if status != "all" and x.get("status") != status:
            continue
        if active and (x.get("valid_until") or "9999") < today:
            continue
        rows.append({"id": d.id, **{k: (v.isoformat() if isinstance(v, dt.datetime) else v) for k, v in x.items()}})
    rows.sort(key=lambda r: r.get("call_date") or "", reverse=True)
    return rows


class InsightDecision(BaseModel):
    insight: Optional[Dict[str, Any]] = None   # edited content
    status: str = "approved"


@router.post("/insights/{iid}")
def decide_insight(iid: str, body: InsightDecision, uid: str = Depends(current_advisor)):
    ref = db().collection("fluid_insights").document(iid)
    snap = ref.get()
    if not snap.exists or snap.to_dict().get("advisor_id") != uid:
        raise HTTPException(404, "Not found")
    if body.status not in ("approved", "rejected", "pending"):
        raise HTTPException(400, "status must be approved | rejected | pending")
    upd = {"status": body.status, "decided_at": now(), "updated_at": now()}
    if body.insight:
        for k in ("summary", "house_views", "events", "data_points", "talking_points", "valid_until"):
            if k in body.insight:
                upd[k] = body.insight[k]
    ref.update(upd)
    return {"ok": True}


class TagUpdate(BaseModel):
    intent: str
    emotion: Optional[str] = None
    intensity: Optional[int] = None
    entities: List[str] = []
    text_en: Optional[str] = None
    note: Optional[str] = None


@router.patch("/sessions/{sid}/utterances/{i}")
def review_utterance(sid: str, i: int, body: TagUpdate, uid: str = Depends(current_advisor)):
    ref, _ = _owned(sid, uid)
    uref = ref.collection("utterances").document(f"{i:05d}")
    if not uref.get().exists:
        raise HTTPException(404, "Utterance not found")
    intent = re.sub(r"[^a-z0-9_]", "_", body.intent.strip().lower())[:40] or "other"
    upd = {
        "human_tags": {
            "intent": intent,
            "custom_intent": intent not in INTENTS,
            "emotion": body.emotion if body.emotion in EMOTIONS else None,
            "intensity": max(1, min(3, body.intensity)) if body.intensity else None,
            "entities": [e.strip() for e in body.entities if e.strip()][:10],
            "note": (body.note or "").strip()[:500] or None,
            "reviewed_by": uid,
            "reviewed_at": now().isoformat(),
            "bulk": False,
        },
        "reviewed": True,
    }
    if body.text_en is not None:
        upd["text_en_human"] = body.text_en.strip()
    uref.update(upd)
    return {"ok": True}


@router.post("/sessions/{sid}/confirm-remaining")
def confirm_remaining(sid: str, uid: str = Depends(current_advisor)):
    """Accept AI tags as-is for every unreviewed line (flagged bulk=True in export)."""
    ref, d = _owned(sid, uid)
    smap = d.get("speaker_map") or {}
    b, n, total = db().batch(), 0, 0
    for snap in ref.collection("utterances").where("reviewed", "==", False).stream():
        u = snap.to_dict()
        if not u.get("ai_tags"):
            continue
        b.update(snap.reference, {"reviewed": True, "human_tags": {
            **u["ai_tags"], "custom_intent": False, "note": None, "reviewed_by": uid,
            "reviewed_at": now().isoformat(), "bulk": True}})
        n += 1
        total += 1
        if n == 400:
            b.commit()
            b, n = db().batch(), 0
    if n:
        b.commit()
    return {"confirmed": total}


@router.post("/sessions/{sid}/reprocess")
def reprocess(sid: str, bg: BackgroundTasks, stage: str = Query("all", pattern="^(all|tag)$"),
              uid: str = Depends(current_advisor)):
    ref, d = _owned(sid, uid)
    if d.get("status") in PROCESSING and d.get("status") != "uploaded":
        raise HTTPException(409, "Already processing")
    ref.update({"status": "uploaded", "error": None, "updated_at": now()})
    bg.add_task(process_session, sid, stage)
    return {"ok": True}


TRASH_DAYS = 30


def _hard_delete(ref, d):
    _delete_collection(ref.collection("utterances"))
    for blob in bucket().list_blobs(prefix=os.path.dirname(d["audio_path"]) + "/"):
        blob.delete()
    ref.delete()


@router.delete("/sessions/{sid}")
def delete_session(sid: str, uid: str = Depends(current_advisor)):
    """Moves to trash. Permanently removed after 30 days (or via /purge)."""
    ref, d = _owned(sid, uid)
    ref.update({"deleted_at": now(), "deleted_by": uid})
    return {"ok": True, "trashed": True, "purge_after_days": TRASH_DAYS}


@router.post("/sessions/{sid}/restore")
def restore_session(sid: str, uid: str = Depends(current_advisor)):
    ref, d = _owned(sid, uid)
    ref.update({"deleted_at": None, "deleted_by": None})
    return {"ok": True}


def purge_trash(older_than_days: int = TRASH_DAYS) -> int:
    cutoff = now() - dt.timedelta(days=older_than_days)
    n = 0
    for s in db().collection(COL).stream():
        d = s.to_dict()
        if d.get("deleted_at") and d["deleted_at"] < cutoff:
            _hard_delete(s.reference, d)
            n += 1
    return n


def _client_rows(uid: str, reviewed_only: bool):
    for s in db().collection(COL).where("advisor_id", "==", uid).stream():
        d = s.to_dict()
        if d.get("status") != "ready" or d.get("deleted_at"):
            continue
        smap = d.get("speaker_map") or {}
        utts = sorted((u.to_dict() for u in s.reference.collection("utterances").stream()),
                      key=lambda u: u["i"])
        prev_line = None
        for u in utts:
            role = smap.get(u["speaker_id"], "other")
            text_en = u.get("text_en_human") or u.get("text_en") or u["text_codemix"]
            if reviewed_only and not u.get("reviewed"):
                prev_line = (role, text_en)
                continue
            tags = u.get("human_tags") or u.get("ai_tags") or {}
            intent = tags.get("intent")
            yield {
                "session_id": s.id,
                "utterance": u["i"],
                "client_id": d.get("client_id"),
                "channel": d.get("channel"),
                "conversation_type": CTYPE_ALIASES.get(d.get("conversation_type", "client"), d.get("conversation_type", "client")),
                "speaker_id": u["speaker_id"],
                "speaker_role": role,
                "is_advisor_voice": bool(d.get("me_speaker") is not None and u["speaker_id"] == d.get("me_speaker"))
                                    or (u.get("me_score") or 0) >= 0.6,
                "intent_group": "speak" if intent in SPEAK_INTENTS else "ask",
                "language": d.get("detected_language") or d.get("language_hint"),
                "text_codemix": u["text_codemix"],
                "text_en": u.get("text_en_human") or u.get("text_en"),
                "intent": tags.get("intent"),
                "expected_fluid_cards": FLUID_CARDS.get(tags.get("intent"), []),
                "emotion": tags.get("emotion"),
                "intensity": tags.get("intensity"),
                "entities": tags.get("entities") or [],
                "prev_line": {"role": prev_line[0], "text_en": prev_line[1]} if prev_line else None,
                "label_source": ("human_bulk" if (u.get("human_tags") or {}).get("bulk")
                                 else "human" if u.get("human_tags") else "ai"),
                "start": u.get("start"),
            }
            prev_line = (role, text_en)


@router.get("/stats")
def stats(uid: str = Depends(current_advisor)):
    sessions = [s.to_dict() for s in db().collection(COL).where("advisor_id", "==", uid).stream()]
    sessions = [x for x in sessions if not x.get("deleted_at")]
    rows = list(_client_rows(uid, reviewed_only=False))
    by_intent: Dict[str, Dict[str, int]] = {}
    by_lang: Dict[str, int] = {}
    for r in rows:
        k = r["intent"] or "untagged"
        by_intent.setdefault(k, {"total": 0, "reviewed": 0})
        by_intent[k]["total"] += 1
        if r["label_source"] != "ai":
            by_intent[k]["reviewed"] += 1
        lang = r["language"] or "unknown"
        by_lang[lang] = by_lang.get(lang, 0) + 1
    return {
        "sessions": len(sessions),
        "ready_sessions": sum(1 for s in sessions if s.get("status") == "ready"),
        "hours": round(sum(s.get("duration_sec") or 0 for s in sessions) / 3600, 2),
        "client_utterances": len(rows),   # all tagged lines (name kept for the UI)
        "by_conversation_type": {c: sum(1 for s in sessions if CTYPE_ALIASES.get(s.get("conversation_type", "client"), s.get("conversation_type", "client")) == c) for c in CONVERSATION_TYPES},
        "reviewed": sum(1 for r in rows if r["label_source"] != "ai"),
        "by_intent": by_intent,
        "by_language": by_lang,
        "by_channel": {c: sum(1 for s in sessions if s.get("channel") == c) for c in CHANNELS},
    }


@router.get("/export")
def export(reviewed_only: bool = True, uid: str = Depends(current_advisor)):
    def gen():
        for r in _client_rows(uid, reviewed_only):
            yield json.dumps(r, ensure_ascii=False) + "\n"
    name = f"fluid_dataset_{now():%Y%m%d}.jsonl"
    return StreamingResponse(gen(), media_type="application/x-ndjson",
                             headers={"Content-Disposition": f'attachment; filename="{name}"'})
