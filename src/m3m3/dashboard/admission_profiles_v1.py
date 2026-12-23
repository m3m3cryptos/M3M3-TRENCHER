"""Local immutable admission profile revisions in the v0 analyzer format."""
from __future__ import annotations

from hashlib import sha256
import json
import math
from pathlib import Path
import re
from typing import Any

from ..campaign.local_settings_v1 import SETTINGS_RELATIVE, _atomic_write, _now
from ..campaign.admission_market_v1 import FIELDS, MARKET_STATES
from ..core.interprocess_lock_v1 import InterProcessLock, LockTimeout


PROFILE_SCHEMA = "m3m3-admission-profile/v0"
STORE_SCHEMA = "m3m3-dashboard-admission-profiles/v1"
CHAINS = ("solana", "robinhood")
_LEGACY_EXTRA_FIELDS = {"holder_count", "volume_24h_usd", "buy_count_24h", "sell_count_24h", "price_usd",
                        "buy_tx_share_24h", "average_swap_usd_24h", "volume_5m_usd", "volume_6h_usd"}
MISSING_POLICIES = ("pending", "pass", "reject")
_DIGEST = re.compile(r"[0-9a-f]{64}")
_RULE_KEYS = {"field", "enabled", "min", "max", "missing_policy"}
_PROFILE_KEYS = {"schema_version", "name", "version", "created_by", "parent_digest", "chains", "sample"}
_EXAMPLES = Path(__file__).with_name("admission_profile_examples_v0.json")


class AdmissionProfileError(ValueError):
    """Invalid profile or operation."""


class AdmissionProfileConflict(AdmissionProfileError):
    """A conflicting profile name, revision, or selection needs review."""


class AdmissionProfileNotFound(AdmissionProfileError):
    """The requested revision is unavailable."""


class AdmissionProfileStoreUnavailable(AdmissionProfileError):
    """The store cannot be read or updated safely."""


def profile_digest(profile: dict[str, Any]) -> str:
    canonical = json.dumps(profile, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise AdmissionProfileError("Duplicate JSON key.")
    return result


def _keys(value: Any, label: str, required: set[str], optional: set[str] = frozenset()) -> None:
    if not isinstance(value, dict) or not required <= value.keys() <= required | optional:
        raise AdmissionProfileError(f"{label} has unknown or missing fields.")


def _name(value: Any) -> str:
    if isinstance(value, str):
        name = value.strip()
        if (1 <= len(name) <= 64 and name[0].isalnum()
                and all(char.isalnum() or char in " _-" for char in name)):
            return name
    raise AdmissionProfileError("Enter a name of 1–64 letters, numbers, spaces, hyphens or underscores, starting with a letter or number.")


def _integer(value: Any, label: str, minimum: int = 0) -> None:
    if type(value) is not int or value < minimum:
        raise AdmissionProfileError(f"{label} must be a whole number of at least {minimum}.")


def _bound(value: Any, label: str, maximum: int | None = None) -> None:
    if type(value) in (int, float):
        try:
            if math.isfinite(value) and value >= 0 and (maximum is None or value <= maximum):
                return
        except OverflowError:
            pass
    limit = "nonnegative and finite" if maximum is None else f"between 0 and {maximum}"
    raise AdmissionProfileError(f"{label} must be a number {limit}.")


def _validate_rules(rules: Any, label: str, *, legacy_fields: bool = False, state_rules: bool = False) -> None:
    if not isinstance(rules, list) or len(rules) > len(FIELDS) + (len(_LEGACY_EXTRA_FIELDS) if legacy_fields else 0):
        raise AdmissionProfileError(f"{label} needs a list of rules, with one rule per field.")
    seen = set()
    for index, rule in enumerate(rules, 1):
        context = f"{label} rule {index}"
        _keys(rule, context, _RULE_KEYS, {"pending_ttl_seconds"})
        field, policy = rule["field"], rule["missing_policy"]
        allowed = isinstance(field, str) and (field in FIELDS or legacy_fields and field in _LEGACY_EXTRA_FIELDS)
        if not allowed or field in seen:
            raise AdmissionProfileError(f"{context} has an unknown or duplicate filter field.")
        seen.add(field)
        if type(rule["enabled"]) is not bool or policy not in MISSING_POLICIES:
            raise AdmissionProfileError(f"{context} has an invalid enabled flag or missing policy.")
        if state_rules and rule["enabled"] and field == "market_cap_usd":
            raise AdmissionProfileError(f"{context} cannot filter on circulating market cap.")
        low, high = rule["min"], rule["max"]
        if low is not None:
            _bound(low, f"{context} minimum")
        if high is not None:
            _bound(high, f"{context} maximum")
        if low is not None and high is not None and low > high:
            raise AdmissionProfileError(f"{context} minimum exceeds its maximum.")
        _integer(rule.get("pending_ttl_seconds", 0), f"{context} pending TTL", 1 if policy == "pending" else 0)


def _validate_chains(chains: Any, *, legacy_fields: bool) -> None:
    _keys(chains, "Chains", set(CHAINS))
    for chain, config in chains.items():
        label = chain.capitalize()
        _keys(config, label, {"stale_max_age_seconds", "filters"},
              {"launch_curve_policy", "state_rules"} if chain == "solana" else frozenset())
        if config.get("launch_curve_policy", "exclude") not in ("exclude", "include"):
            raise AdmissionProfileError("Solana launch-curve policy must be exclude or include.")
        _integer(config["stale_max_age_seconds"], f"{label} maximum data age")
        _validate_rules(config["filters"], label, legacy_fields=legacy_fields)
        if "state_rules" in config:
            if config.get("launch_curve_policy") != "include" or config["filters"]:
                raise AdmissionProfileError("Solana market-state rules require launch-curve inclusion and empty shared filters.")
            _keys(config["state_rules"], "Solana market-state rules", set(MARKET_STATES))
            for state, rules in config["state_rules"].items():
                _validate_rules(rules, f"{label} {state}", state_rules=True)


def _validate_sample(sample: Any) -> None:
    _keys(sample, "Sample", {"rate", "near_limit_band_pct", "seed"})
    _bound(sample["rate"], "Sample rate", 1)
    _bound(sample["near_limit_band_pct"], "Sample near-limit band percentage", 100)
    try:
        sample["seed"].encode("utf-8")
    except (AttributeError, UnicodeError) as error:
        raise AdmissionProfileError("Sample seed must be UTF-8 text.") from error


def validate_profile(profile: Any, *, legacy_fields: bool = False) -> None:
    _keys(profile, "Profile", _PROFILE_KEYS)
    if (profile["schema_version"] != PROFILE_SCHEMA or profile["created_by"] != "manual"
            or _name(profile["name"]) != profile["name"]):
        raise AdmissionProfileError("Invalid profile identity.")
    _integer(profile["version"], "Profile version", 1)
    if profile["parent_digest"] is not None:
        _validate_digest(profile["parent_digest"])
    _validate_chains(profile["chains"], legacy_fields=legacy_fields)
    _validate_sample(profile["sample"])


def _validate_digest(value: Any) -> None:
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise AdmissionProfileError("A valid profile digest is required.")


def _record(profile: dict[str, Any], created_at: str | None) -> dict[str, Any]:
    validate_profile(profile)
    return {"profile": profile, "digest": profile_digest(profile), "created_at_utc": created_at}


def _find(document: dict[str, Any], digest: Any) -> dict[str, Any]:
    _validate_digest(digest)
    try:
        return document["versions"][digest]
    except KeyError as error:
        raise AdmissionProfileNotFound("That profile version is unavailable.") from error


def _reference(record: dict[str, Any]) -> dict[str, Any]:
    profile = record["profile"]
    return {"name": profile["name"], "version": profile["version"], "digest": record["digest"]}


class AdmissionProfileStoreV1:
    def __init__(self, root: Path) -> None:
        self.path = root / SETTINGS_RELATIVE.with_name("admission-profiles.json")

    def _load(self) -> dict[str, Any]:
        try:
            try:
                document = json.loads(self.path.read_text(encoding="utf-8"), object_pairs_hook=unique_json_object)
            except FileNotFoundError:
                starters = [_record(row, None) for row in json.loads(_EXAMPLES.read_text(encoding="utf-8"))["profiles"]]
                return {"schema_version": STORE_SCHEMA, "versions": {row["digest"]: row for row in starters},
                        "selections": dict.fromkeys(CHAINS), "audit": []}
            _keys(document, "Profile store", {"schema_version", "versions", "selections", "audit"})
            if document["schema_version"] != STORE_SCHEMA or not isinstance(document["audit"], list):
                raise AdmissionProfileError("Invalid profile store schema.")
            names = {}
            for digest, row in document["versions"].items():
                _keys(row, "Version", {"digest", "profile", "created_at_utc"})
                profile = row["profile"]
                validate_profile(profile, legacy_fields=True)
                if digest != row["digest"] or digest != profile_digest(profile):
                    raise AdmissionProfileError("Profile digest mismatch.")
                name = profile["name"]
                previous = names.get(name.casefold())
                if previous and (previous["name"] != name or profile["parent_digest"] != previous["digest"]):
                    raise AdmissionProfileError("Profile lineage mismatch.")
                if profile["version"] != (previous["version"] + 1 if previous else 1):
                    raise AdmissionProfileError("Profile version mismatch.")
                names[name.casefold()] = _reference(row)
            _keys(document["selections"], "Saved selections", set(CHAINS))
            for selection in document["selections"].values():
                if selection is not None:
                    _keys(selection, "Saved selection", {"digest", "revision"})
                    _integer(selection["revision"], "Selection revision", 1)
                    _find(document, selection["digest"])
            return document
        except (OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError) as error:
            raise AdmissionProfileStoreUnavailable("Local admission profiles are unreadable.") from error

    @staticmethod
    def _payload(document: dict[str, Any]) -> dict[str, Any]:
        profiles = {}
        for record in document["versions"].values():
            name = record["profile"]["name"]
            profiles.setdefault(name, []).append({
                "version": record["profile"]["version"], "digest": record["digest"],
                "created_at_utc": record["created_at_utc"],
            })
        return {
            "schema_version": STORE_SCHEMA, "applies_to": "OFFLINE_ANALYSIS",
            "profiles": [{"name": name, "versions": profiles[name][::-1]} for name in sorted(profiles, key=str.casefold)],
            "selections": {
                chain: ({**_reference(_find(document, selection["digest"])), "revision": selection["revision"]}
                        if selection is not None else None)
                for chain, selection in document["selections"].items()
            },
            "fields": FIELDS, "missing_policies": MISSING_POLICIES,
            "recent_changes": document["audit"][-20:][::-1],
        }

    def payload(self) -> dict[str, Any]:
        return self._payload(self._load())

    def version(self, digest: str) -> dict[str, Any]:
        return _find(self._load(), digest)

    def update(self, body: Any) -> dict[str, Any]:
        operation = body.get("operation") if isinstance(body, dict) else None
        if operation == "select":
            _keys(body, "Select request", {"operation", "chain", "digest", "expected_revision"})
        elif operation == "new":
            _keys(body, "New request", {"operation", "name"}, {"chains", "sample"})
        elif operation == "clone":
            _keys(body, "Clone request", {"operation", "name", "base_digest"}, {"chains"})
        elif operation == "edit":
            _keys(body, "Edit request", {"operation", "base_digest"}, {"chains"})
        else:
            raise AdmissionProfileError("Choose a supported profile operation.")
        lock = InterProcessLock(self.path.with_suffix(".lock"))
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            lock.acquire()
            try:
                return self._update_locked(body, operation)
            finally:
                lock.release()
        except (OSError, LockTimeout) as error:
            raise AdmissionProfileStoreUnavailable("Local admission profiles could not be saved. Try again.") from error

    def _update_locked(self, body: dict[str, Any], operation: str) -> dict[str, Any]:
        document = self._load()
        now = _now()
        if operation == "select":
            record = _find(document, body["digest"])
            validate_profile(record["profile"])
            chain = body["chain"]
            if chain not in CHAINS:
                raise AdmissionProfileError("Choose Solana or Robinhood.")
            current = document["selections"][chain]
            revision = current["revision"] if current is not None else 0
            _integer(body["expected_revision"], "Expected selection revision")
            if body["expected_revision"] != revision:
                raise AdmissionProfileConflict("This chain's saved selection has changed. Review it and try again.")
            if current is not None and current["digest"] == record["digest"]:
                return self._payload(document)
            document["selections"][chain] = {"digest": record["digest"], "revision": revision + 1}
            kind = "admission_selection"
        else:
            record = self._save_version(document, body, operation, now)
            kind = "admission_profile"
        identity = _reference(record)
        description = f"{identity['name']} v{identity['version']}"
        # Publish audit, versions and selections together so a failed write leaves no partial update.
        document["audit"].append({"at_utc": now, "actor": "dashboard", "kind": kind,
                                  "fields": [f"{chain}: {description}" if operation == "select" else description],
                                  "digest": identity["digest"]})
        _atomic_write(self.path, json.dumps(document, ensure_ascii=False, allow_nan=False, indent=2) + "\n")
        payload = self._payload(document)
        if operation != "select":
            payload["saved"] = record
        return payload

    @staticmethod
    def _save_version(document: dict[str, Any], body: dict[str, Any], operation: str, now: str) -> dict[str, Any]:
        versions = document["versions"]
        source = _find(document, body["base_digest"])["profile"] if operation != "new" else None
        if operation == "edit":
            name = source["name"]
            version = source["version"] + 1
            if any(row["profile"]["name"] == name and row["profile"]["version"] >= version for row in versions.values()):
                raise AdmissionProfileConflict("A newer version already exists. Copy your changes or cancel and open the latest version.")
        else:
            name = _name(body["name"])
            version = 1
            if any(row["profile"]["name"].casefold() == name.casefold() for row in versions.values()):
                raise AdmissionProfileConflict("That profile name already exists. Enter a different name.")
        chains = source["chains"] if source else {chain: {"filters": [], "stale_max_age_seconds": 0} for chain in CHAINS}
        sample = source["sample"] if source else body.get("sample", {"rate": 0, "near_limit_band_pct": 0, "seed": ""})
        record = _record({
            "schema_version": PROFILE_SCHEMA, "name": name, "version": version, "created_by": "manual",
            "parent_digest": body.get("base_digest"), "chains": body.get("chains", chains), "sample": sample,
        }, now)
        versions[record["digest"]] = record
        return record
