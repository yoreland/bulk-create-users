"""
Shared helpers for the Kiro control-plane APIs used by the scripts in this repo.

Two regions matter for every call (see https://kiro.dev/docs/enterprise/supported-regions/):

* profile region -- where the Kiro profile lives (us-east-1 or eu-central-1).
  Assignment, seat, credit and usage-limit calls go to this region.
* IdC region     -- where the IAM Identity Center instance lives.
  Identity Store, SSO admin and user-subscriptions (Zorn) calls go to this region,
  with ``subscriptionRegion`` set to the profile region.

Endpoints observed in the Kiro console (December 2026):

* ``https://management.{profile_region}.kiro.dev/``
    - ``KiroControlPlaneService.*``            SigV4 service ``codewhisperer``  (profiles)
    - ``KiroControlPlaneQDeveloperService.*``  SigV4 service ``q``  (assignments, seats,
      credit purchases, usage limits, auto top-up)
* ``https://codewhisperer.us-east-1.amazonaws.com/`` (legacy, us-east-1 only)
    - ``AmazonQDeveloperService.*``            SigV4 service ``q``
  ``codewhisperer.eu-central-1.amazonaws.com`` does not resolve, so Frankfurt
  profiles must use the management endpoint.
* ``https://service.user-subscriptions.{idc_region}.amazonaws.com/``
    - ``AWSZornControlPlaneService.*``         SigV4 service ``user-subscriptions``

These are internal APIs discovered from console traffic. They can change without notice.
"""

from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.request
import uuid

import botocore.auth
import botocore.awsrequest

QDEV_TARGET = "KiroControlPlaneQDeveloperService"
PROFILE_TARGET = "KiroControlPlaneService"
LEGACY_TARGET = "AmazonQDeveloperService"
ZORN_TARGET = "AWSZornControlPlaneService"

# subscriptionType used for every credit-pool assignment (users, groups, the pool itself)
CREDIT_POOL = "CREDIT_POOL"
# Zorn plan codes for seat listings
SEAT_PLAN_PREPAID = "KIRO_POOLING_SEAT_PREPAID"
SEAT_PLAN_POSTPAID = "KIRO_POOLING_SEAT"

# Public list prices (https://kiro.dev/docs/enterprise/credit-pooling/)
SEAT_PRICE_USD = 20.0
CREDITS_PER_SEAT = 500
ADDON_CREDIT_PRICE_USD = 0.04


class KiroApiError(RuntimeError):
    def __init__(self, status: int, error_type: str, message: str, target: str):
        self.status = status
        self.error_type = error_type
        self.message = message
        self.target = target
        super().__init__(f"{target} failed: HTTP {status} {error_type}: {message}")


def management_endpoint(profile_region: str) -> str:
    return f"https://management.{profile_region}.kiro.dev/"


def assignment_endpoint(profile_region: str) -> tuple[str, str]:
    """(url, target prefix) for Create/Update/DeleteAssignment in a profile region.

    us-east-1 keeps the legacy endpoint these scripts were validated against;
    other regions (eu-central-1) only have the management endpoint.
    """
    if profile_region == "us-east-1":
        return f"https://codewhisperer.{profile_region}.amazonaws.com/", LEGACY_TARGET
    return management_endpoint(profile_region), QDEV_TARGET


def zorn_endpoint(idc_region: str) -> str:
    return f"https://service.user-subscriptions.{idc_region}.amazonaws.com/"


def call(
    credentials,
    url: str,
    target: str,
    signing_service: str,
    region: str,
    payload: dict | None = None,
    max_retries: int = 5,
) -> dict:
    """POST an awsJson1_0 request signed with SigV4. Retries on HTTP 429 with backoff."""
    body = json.dumps(payload or {})
    headers = {"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": target}
    for attempt in range(max_retries + 1):
        request = botocore.awsrequest.AWSRequest(method="POST", url=url, data=body, headers=headers)
        botocore.auth.SigV4Auth(credentials, signing_service, region).add_auth(request)
        req = urllib.request.Request(url, data=body.encode(), headers=dict(request.headers), method="POST")
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read().decode()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode()
            if exc.code == 429 and attempt < max_retries:
                delay = min(5 * 2 ** attempt, 120)
                logging.warning("Throttled on %s (attempt %d/%d), retrying in %ds", target, attempt + 1, max_retries, delay)
                time.sleep(delay)
                continue
            try:
                err = json.loads(raw)
            except ValueError:
                err = {"message": raw}
            error_type = str(err.get("__type", "")).split("#")[-1]
            raise KiroApiError(exc.code, error_type, err.get("message") or err.get("Message") or raw, target) from None
    raise KiroApiError(429, "ThrottlingException", "max retries exceeded", target)


class KiroClient:
    """Thin client for one Kiro profile region plus its IdC region."""

    def __init__(self, credentials, profile_region: str, idc_region: str | None = None):
        self.credentials = credentials
        self.profile_region = profile_region
        self.idc_region = idc_region or profile_region

    # -- management.{region}.kiro.dev -------------------------------------
    def qdev(self, operation: str, payload: dict | None = None) -> dict:
        return call(self.credentials, management_endpoint(self.profile_region),
                    f"{QDEV_TARGET}.{operation}", "q", self.profile_region, payload)

    def profile_api(self, operation: str, payload: dict | None = None) -> dict:
        return call(self.credentials, management_endpoint(self.profile_region),
                    f"{PROFILE_TARGET}.{operation}", "codewhisperer", self.profile_region, payload)

    # -- user-subscriptions (Zorn) ------------------------------------------
    def zorn(self, operation: str, payload: dict | None = None) -> dict:
        return call(self.credentials, zorn_endpoint(self.idc_region),
                    f"{ZORN_TARGET}.{operation}", "user-subscriptions", self.idc_region, payload)

    # -- convenience ----------------------------------------------------------
    def get_profile(self) -> dict | None:
        """Return the KIRO profile in this region (without the large availableModels list)."""
        data = self.profile_api("ListProfiles", {"optInFeaturesType": "KIRO"})
        for p in data.get("profiles", []):
            if p.get("profileType", "KIRO") == "KIRO":
                return {k: v for k, v in p.items() if k != "availableModels"}
        return None

    def payment_model(self) -> dict:
        return self.qdev("GetPaymentModelEligibility")

    def pool_application_arn(self, profile: dict | None = None) -> str | None:
        profile = profile or self.get_profile() or {}
        pools = profile.get("creditPools") or []
        return pools[0]["arn"] if pools else None

    def enable_pool(self) -> bool:
        """Create the credit pool. Returns False if it already existed. Free of charge."""
        try:
            self.qdev("CreateAssignment", {"assignmentType": "CREATE_POOL", "subscriptionType": CREDIT_POOL})
            return True
        except KiroApiError as exc:
            if exc.error_type == "ConflictException":
                return False
            raise

    def add_to_pool(self, principal_id: str, principal_type: str = "USER") -> None:
        """Add a user or group to the pool. Does not buy seats."""
        self.qdev("CreateAssignment", {"principalId": principal_id, "principalType": principal_type,
                                       "subscriptionType": CREDIT_POOL})

    def remove_from_pool(self, principal_id: str, principal_type: str = "USER",
                         deletion_mode: str | None = None) -> None:
        payload = {"principalId": principal_id, "principalType": principal_type, "subscriptionType": CREDIT_POOL}
        if deletion_mode:
            payload["deletionMode"] = deletion_mode
        self.qdev("DeleteAssignment", payload)

    def list_pool_assignments(self) -> list[dict]:
        out, token = [], None
        while True:
            payload = {"assignmentCategory": CREDIT_POOL}
            if token:
                payload["nextToken"] = token
            data = self.qdev("ListAssignments", payload)
            out.extend(data.get("assignments", []))
            token = data.get("nextToken")
            if not token:
                return out

    def purchase_credits(self, quantity: int, client_token: str | None = None) -> dict:
        """Buy add-on credits for the pool. CHARGES the AWS account (list price $0.04/credit)."""
        return self.qdev("PurchaseCredits", {"quantity": int(quantity),
                                             "clientToken": client_token or str(uuid.uuid4())})

    def list_credit_purchases(self) -> list[dict]:
        out, token = [], None
        while True:
            payload = {"nextToken": token} if token else {}
            data = self.qdev("ListCreditPurchases", payload)
            out.extend(data.get("creditPurchases", []))
            token = data.get("nextToken")
            if not token:
                return out

    def list_entitlements(self, account_id: str) -> list[dict]:
        data = self.zorn("ListEntitlements", {
            "appCode": "Kiro", "include": ["USAGE"], "ownerAccountId": account_id,
            "principal": {"pool": account_id}, "subscriptionRegion": self.profile_region,
        })
        return data.get("items", [])

    def list_seat_assignments(self, account_id: str, instance_arn: str, pool_app_arn: str,
                              prepaid: bool = True) -> dict:
        items, token, last = [], None, {}
        while True:
            payload = {
                "accountId": account_id, "serviceCode": "Kiro",
                "planCode": SEAT_PLAN_PREPAID if prepaid else SEAT_PLAN_POSTPAID,
                "subscriptionRegion": self.profile_region, "instanceArn": instance_arn,
                "applicationArn": pool_app_arn, "maxResults": 100,
            }
            if token:
                payload["nextToken"] = token
            last = self.zorn("ListSeatAssignments", payload)
            items.extend(last.get("items", []))
            token = last.get("nextToken")
            if not token:
                break
        last = dict(last)
        last["items"] = items
        last.pop("nextToken", None)
        return last


def summarize_entitlements(items: list[dict], now: float | None = None) -> dict:
    """Aggregate pool entitlements the same way the console Credits tab does."""
    now = now or time.time()
    total = included = included_used = used = 0.0
    seats = 0
    seen = set()
    for e in items:
        if e.get("entitlementId") in seen:
            continue
        seen.add(e.get("entitlementId"))
        if e.get("expiresAt") and e["expiresAt"] < now:
            continue
        if e.get("effectiveAt") and e["effectiveAt"] > now:
            continue
        details = e.get("details", {})
        if "poolSubscription" in details:
            ps = details["poolSubscription"]
            q = ps.get("usage", {}).get("quantity", 0) or 0
            u = ps.get("usage", {}).get("currentUsage", 0) or 0
            total += q
            included += q
            included_used += u
            used += u
            seats += ps.get("seatCount", 0) or 0
        if "addon" in details:
            total += details["addon"].get("usage", {}).get("quantity", 0) or 0
            used += details["addon"].get("usage", {}).get("currentUsage", 0) or 0
    return {
        "total_credits": total,
        "monthly_credits": included,
        "monthly_credits_used": included_used,
        "additional_credits": total - included,
        "used_credits": used,
        "remaining_credits": total - used,
        "seat_count": seats,
    }
