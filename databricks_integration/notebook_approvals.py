"""Batch 8.3 candidate: Ed25519 stage approvals; no network, no key generation."""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import uuid
from datetime import datetime, timezone
from pathlib import Path

# Separate source-level deployment gates; never enable in the candidate.
LIVE_SIGNED_APPROVAL_VERIFICATION_READY = False
LIVE_APPROVAL_ISSUANCE_READY = False
REQUIRE_SIGNED_APPROVALS = False
# Deployment review must pin the same raw public key in local and remote source.
TRUSTED_PUBLIC_KEY_HEX = "7ffae9c87ff9df58829ccadfda2df53376594e8f057520f85e8062e636973a09"
JOB_ID = 295409441281973
AUDIENCE = "india-air-quality:daily-notebook:v2"
PARAMETER = "execution_approvals"
STAGES = ("ingestion", "bronze", "silver", "gold")
MAX_BUNDLE_BYTES = 4096
MAX_TTL_SECONDS = 7200
FIELDS = {"schema_version", "audience", "job_id", "stage", "date_scope",
          "plan_sha256", "extraction_run_id", "live_run_id", "issued_at",
          "expires_at", "approval_id", "key_id"}

class ApprovalError(RuntimeError):
    pass

def require(ok, message):
    if not ok:
        raise ApprovalError(message)

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("ascii")

def unique(pairs):
    result = {}
    for k, v in pairs:
        require(k not in result, "Duplicate approval field.")
        result[k] = v
    return result

def reject_constant(_):
    raise ApprovalError("Invalid approval constant.")

def _hex(value, size):
    return type(value) is str and re.fullmatch("[0-9a-f]{"+str(size)+"}",value) is not None

def _instant(value):
    require(type(value) is int and 0 < value <= 253402300799, "Invalid approval time.")
    return datetime.fromtimestamp(value, timezone.utc)

def _now():
    return datetime.now(timezone.utc)

def binding(plan, checksum):
    require(_hex(checksum,64), "Invalid plan checksum.")
    return {"date_scope":plan["date_scope"],"plan_sha256":checksum,
            "extraction_run_id":plan["extraction_run_id"],"live_run_id":plan["live_run_id"]}

def parse_bundle(raw, plan, checksum):
    """Structural and immutable binding checks only; safe for historical ledger reads."""
    require(type(raw) is str and 0 < len(raw) <= MAX_BUNDLE_BYTES and raw.isascii(),
            "Invalid approval bundle size or encoding.")
    try:
        doc = json.loads(raw,object_pairs_hook=unique,parse_constant=reject_constant)
        require(canonical(doc).decode("ascii")==raw,"Noncanonical approval bundle.")
    except (ValueError,TypeError,RecursionError,UnicodeError):
        raise ApprovalError("Malformed approval bundle.") from None
    require(type(doc) is dict and set(doc)==set(STAGES),"All four stage approvals required.")
    expected = binding(plan,checksum)
    ids=set()
    common=None
    for stage in STAGES:
        item=doc[stage]
        require(type(item) is dict and set(item)=={"claims","signature"},"Invalid approval envelope.")
        c=item["claims"]
        require(type(c) is dict and set(c)==FIELDS and type(c["schema_version"]) is int
                and c["schema_version"]==2 and c["audience"]==AUDIENCE
                and type(c["job_id"]) is int and c["job_id"]==JOB_ID and c["stage"]==stage,
                "Approval scope mismatch.")
        require(all(c[k]==v for k,v in expected.items()),"Approval plan binding mismatch.")
        require(_hex(c["approval_id"],32) and _hex(c["key_id"],64)
                and _hex(item["signature"],128) and c["approval_id"] not in ids,
                "Invalid or duplicate approval identity.")
        ids.add(c["approval_id"])
        start,end=_instant(c["issued_at"]),_instant(c["expires_at"])
        require(0 < c["expires_at"]-c["issued_at"] <= MAX_TTL_SECONDS
                and start.date()==end.date(),"Approval lifetime outside UTC-day limit.")
        require(plan["measurement_date_utc"] < start.date().isoformat(),"Measurement date not completed at issuance.")
        info=(c["issued_at"],c["expires_at"],c["key_id"])
        require(common is None or common==info,"Mixed approval issuance or key.")
        common=info
    return doc

def _public_key():
    require(_hex(TRUSTED_PUBLIC_KEY_HEX,64),"Trusted approval key not provisioned.")
    try:
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
        raw=bytes.fromhex(TRUSTED_PUBLIC_KEY_HEX)
        return Ed25519PublicKey.from_public_bytes(raw), hashlib.sha256(raw).hexdigest()
    except Exception:
        raise ApprovalError("Ed25519 verification unavailable.") from None

def verify(raw, plan, checksum, *, stage=None):
    """Verify pinned key, signature, exact scope and freshness; never falls back."""
    require(LIVE_SIGNED_APPROVAL_VERIFICATION_READY is True,"Signed approval verification disabled.")
    require(stage is None or stage in STAGES,"Unknown approval stage.")
    doc=parse_bundle(raw,plan,checksum)
    key,kid=_public_key()
    now=_now()
    require(now.tzinfo is not None and now.utcoffset()==timezone.utc.utcoffset(None),
            "UTC clock required.")
    # Verify all signatures so a partially tampered bundle cannot reach any stage.
    for name in STAGES:
        item=doc[name]; c=item["claims"]
        start,end=_instant(c["issued_at"]),_instant(c["expires_at"])
        require(c["key_id"]==kid and start<=now<end and start.date()==now.date(),
                "Approval expired, future-issued or key mismatch.")
        try:
            key.verify(bytes.fromhex(item["signature"]),canonical(c))
        except Exception:
            raise ApprovalError("Approval signature invalid.") from None
    return True

def verify_parameters(parameters):
    """Run only immediately before an execution submission, not historical reads."""
    if PARAMETER not in parameters:
        require(REQUIRE_SIGNED_APPROVALS is False,"Signed approval required by deployment policy.")
        return
    plan=json.loads(parameters["daily_ingestion_plan"],object_pairs_hook=unique,parse_constant=reject_constant)
    verify(parameters[PARAMETER],plan,parameters["plan_sha256"])

def verify_stage(validated,stage):
    """Return False only for an explicitly permitted legacy manual request."""
    require(stage in STAGES,"Unknown approval stage.")
    if PARAMETER not in validated:
        require(REQUIRE_SIGNED_APPROVALS is False,"Signed approval required by deployment policy.")
        return False
    verify(validated[PARAMETER],validated["plan"],validated["plan_sha256"],stage=stage)
    return True

def _load_private_key():
    # Local provisioned key only. No creation or export.
    path=Path.home()/".config/india-air-quality-approvals/signing.pem"
    try:
        require(path.resolve(strict=True)==path,"Noncanonical signing path.")
        for parent in (path.parent,path.parent.parent,Path.home()):
            info=parent.lstat()
            require(stat.S_ISDIR(info.st_mode) and info.st_uid==os.getuid()
                    and not info.st_mode&0o022,"Unsafe signing directory.")
        require(stat.S_IMODE(path.parent.stat().st_mode)==0o700,"Signing directory must be 0700.")
        fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        with os.fdopen(fd,"rb") as f:
            s=os.fstat(f.fileno())
            require(stat.S_ISREG(s.st_mode) and s.st_uid==os.getuid()
                    and stat.S_IMODE(s.st_mode)==0o600 and s.st_nlink==1
                    and 0<s.st_size<=4096,"Unsafe signing file.")
            data=f.read(4097); after=os.fstat(f.fileno())
            require(len(data)==s.st_size and (s.st_size,s.st_mtime_ns,s.st_ctime_ns)==
                    (after.st_size,after.st_mtime_ns,after.st_ctime_ns),"Signing file changed.")
        from cryptography.hazmat.primitives.serialization import load_pem_private_key
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        key=load_pem_private_key(data,password=None)
        require(isinstance(key,Ed25519PrivateKey),"Wrong signing key type.")
        return key
    except ApprovalError:
        raise
    except Exception:
        raise ApprovalError("Private signing key unavailable.") from None

def _sign(key,plan,checksum,*,now,ttl):
    from cryptography.hazmat.primitives.serialization import Encoding,PublicFormat
    raw=key.public_key().public_bytes(Encoding.Raw,PublicFormat.Raw)
    require(raw.hex()==TRUSTED_PUBLIC_KEY_HEX,"Signing key does not match pinned verification key.")
    require(type(ttl) is int and 0<ttl<=MAX_TTL_SECONDS,"Invalid approval TTL.")
    issued=int(now.timestamp())
    expiry=issued+ttl
    require(_instant(issued).date()==_instant(expiry).date(),"Approval may not cross UTC midnight.")
    common={"schema_version":2,"audience":AUDIENCE,"job_id":JOB_ID,**binding(plan,checksum),
            "issued_at":issued,"expires_at":expiry,"key_id":hashlib.sha256(raw).hexdigest()}
    doc={}
    for stage in STAGES:
        claims={**common,"stage":stage,"approval_id":uuid.uuid4().hex}
        doc[stage]={"claims":claims,"signature":key.sign(canonical(claims)).hex()}
    bundle=canonical(doc).decode("ascii")
    parse_bundle(bundle,plan,checksum)
    return bundle

def issue_for_handoff(live_manifest,*,expected_plan_sha256,expected_report_sha256,
                      ttl_seconds=MAX_TTL_SECONDS,authorized=False,project_root=None):
    """Issue exactly one bundle from independently reconstructed local ingestion evidence.

    Future explicit authorization only. Caller must retain exact request bytes and
    separately approve the resulting request checksum before submission.
    """
    require(authorized is True and LIVE_APPROVAL_ISSUANCE_READY is True
            and LIVE_SIGNED_APPROVAL_VERIFICATION_READY is True
            and os.environ.get("DATABRICKS_APPROVAL_ISSUANCE_ENABLED")=="true",
            "Approval issuance disabled or unauthorized.")
    from databricks_integration import daily_handoff as h
    from notifications.pipeline_control import require_pipeline_unpaused
    require_pipeline_unpaused()
    h.validate_checksum(expected_report_sha256)
    handoff=h.prepare_daily_handoff(live_manifest,expected_plan_sha256=expected_plan_sha256,
          authorized=authorized,project_root=h.PROJECT_ROOT if project_root is None else project_root)
    require(handoff["report_sha256"]==expected_report_sha256,"Ingestion report approval mismatch.")
    plan=json.loads(handoff["request"]["job_parameters"]["daily_ingestion_plan"])
    require_pipeline_unpaused()
    bundle=_sign(_load_private_key(),plan,expected_plan_sha256,now=_now(),ttl=ttl_seconds)
    verify(bundle,plan,expected_plan_sha256)
    return bundle
