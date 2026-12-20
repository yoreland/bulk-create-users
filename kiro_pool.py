#!/usr/bin/env python3
"""
Manage a Kiro credit pool ("Credit sharing" in the Kiro console) by API.

New Kiro profiles (and existing profiles without subscriptions) use credit pooling:
seats ($20/month, 500 shared credits each) plus one-time add-on credits
($0.04/credit, valid 12 months). See https://kiro.dev/docs/enterprise/credit-pooling/

Subcommands:
  status          Profile, payment model, credits, seats, members, limits, purchases
  enable          Create the credit pool on the profile (free)
  add             Add users/groups to the pool (no seat purchase)
  remove          Remove users/groups from the pool
  assign-seats    Assign already-purchased seats to pool users
  delete-seats    Release N unassigned seats
  buy-credits     Buy add-on credits (CHARGES the account)
  purchases       List add-on credit purchases
  set-limit       Set or remove a pool, user, or group usage limit
  auto-topup      Get, set, or delete the automatic top-up rule

Two regions matter:
  --region      Kiro profile region (us-east-1 or eu-central-1)
  --idc-region  IAM Identity Center region (defaults to --region)

Examples:
  python kiro_pool.py status --region eu-central-1 --idc-region us-east-1
  python kiro_pool.py add --csv users.csv --region eu-central-1 --idc-region us-east-1
  python kiro_pool.py buy-credits --quantity 1000 --region eu-central-1 --idc-region us-east-1 --yes
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3

from kiro_api import (
    ADDON_CREDIT_PRICE_USD,
    CREDITS_PER_SEAT,
    SEAT_PRICE_USD,
    KiroApiError,
    KiroClient,
    summarize_entitlements,
)


# ---------------------------------------------------------------------------
# Identity Center helpers
# ---------------------------------------------------------------------------

def get_instance(session: boto3.Session, region: str) -> dict:
    resp = session.client("sso-admin", region_name=region).list_instances()
    instances = resp.get("Instances", [])
    if not instances:
        raise SystemExit(f"No IAM Identity Center instance found in {region}. Use --idc-region.")
    return instances[0]


def resolve_principals(session: boto3.Session, idc_region: str, identity_store_id: str,
                       usernames: list[str], groups: list[str]) -> list[tuple[str, str, str]]:
    """Return (label, principalId, principalType) for usernames and group display names."""
    ids = session.client("identitystore", region_name=idc_region)
    out = []
    for name in usernames:
        try:
            uid = ids.get_user_id(
                IdentityStoreId=identity_store_id,
                AlternateIdentifier={"UniqueAttribute": {"AttributePath": "userName", "AttributeValue": name}},
            )["UserId"]
            out.append((name, uid, "USER"))
        except ids.exceptions.ResourceNotFoundException:
            logging.warning("User '%s' not found in Identity Center, skipping", name)
    for name in groups:
        try:
            gid = ids.get_group_id(
                IdentityStoreId=identity_store_id,
                AlternateIdentifier={"UniqueAttribute": {"AttributePath": "displayName", "AttributeValue": name}},
            )["GroupId"]
            out.append((name, gid, "GROUP"))
        except ids.exceptions.ResourceNotFoundException:
            logging.warning("Group '%s' not found in Identity Center, skipping", name)
    return out


def usernames_from_csv(path: Path) -> list[str]:
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        cols = {c.lower().strip(): c for c in (reader.fieldnames or [])}
        col = next((cols[c] for c in ("username", "user_name", "email", "email_address") if c in cols), None)
        if not col:
            raise SystemExit(f"{path}: needs a UserName or Email column")
        return [r[col].strip() for r in reader if r.get(col, "").strip()]


def collect_targets(args, session, idc_region, instance) -> list[tuple[str, str, str]]:
    usernames = list(args.username or [])
    if getattr(args, "csv", None):
        usernames += usernames_from_csv(args.csv)
    groups = list(getattr(args, "group", None) or [])
    if not usernames and not groups:
        raise SystemExit("Specify --username, --group, or --csv")
    return resolve_principals(session, idc_region, instance["IdentityStoreId"], usernames, groups)


def fmt_ts(v) -> str:
    if v in (None, ""):
        return "-"
    if isinstance(v, (int, float)):
        if v > 1e12:  # milliseconds
            v = v / 1000
        return datetime.fromtimestamp(v, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    return str(v)


# ---------------------------------------------------------------------------
# Subcommands
# ---------------------------------------------------------------------------

def cmd_status(args, session, kiro: KiroClient, account_id: str) -> None:
    profile = kiro.get_profile()
    if not profile:
        raise SystemExit(f"No Kiro profile in {kiro.profile_region}. Create one in the Kiro console first.")
    pm = kiro.payment_model()
    pool_arn = kiro.pool_application_arn(profile)
    print(f"Profile          : {profile.get('profileName')}  ({profile.get('arn')})")
    print(f"Status           : {profile.get('status')}")
    print(f"Payment model    : {pm.get('paymentModel')}  individualSubscriptionAllowed={pm.get('isIndividualSubscriptionAllowed')}")
    print(f"Credit pool      : {pool_arn or 'NOT ENABLED (run: kiro_pool.py enable)'}")
    if not pool_arn:
        return
    instance = get_instance(session, kiro.idc_region)
    s = summarize_entitlements(kiro.list_entitlements(account_id))
    print(f"Credits          : total={s['total_credits']:.0f}  used={s['used_credits']:.0f}  remaining={s['remaining_credits']:.0f}")
    print(f"                   monthly={s['monthly_credits']:.0f} (used {s['monthly_credits_used']:.0f})  additional={s['additional_credits']:.0f}")
    prepaid = pm.get("paymentModel") != "POSTPAID"
    seats = kiro.list_seat_assignments(account_id, instance["InstanceArn"], pool_arn, prepaid=prepaid)
    print(f"Seats            : total={seats.get('totalSeats', 0)}  available={seats.get('availableSeats', 0)}  "
          f"active={seats.get('activeSeats', 0)}  awaiting-seat={seats.get('inactiveUsers', 0)}")
    members = kiro.list_pool_assignments()
    print(f"Pool members     : {len(members)}")
    seat_by_user = {i.get("userId"): i.get("status") for i in seats.get("items", [])}
    for m in members:
        extra = f"  seat={seat_by_user.get(m['principalId'], '-')}" if m["principalType"] == "USER" else ""
        print(f"  - {m['principalType']:<5} {m['principalId']}{extra}")
    limits = kiro.qdev("ListUsageLimits").get("usageLimits", [])
    print("Usage limits     :")
    for lim in limits:
        print(f"  - {lim['scope']:<5} {lim['scopeId']}: {lim.get('usageLimit', 'none')}")
    purchases = kiro.list_credit_purchases()
    print(f"Credit purchases : {len(purchases)}")
    for p in purchases:
        print(f"  - {p['entitlementId']}  qty={p['quantity']}  status={p['status']}  expires={fmt_ts(p.get('expiresAt'))}")
    try:
        rule = kiro.qdev("GetAutoTopUpRule")
        print(f"Auto top-up      : {json.dumps(rule)}")
    except KiroApiError as exc:
        if exc.error_type == "ResourceNotFoundException":
            print("Auto top-up      : not configured")
        else:
            print(f"Auto top-up      : unavailable ({exc.error_type}: {exc.message})")


def cmd_enable(args, session, kiro, account_id) -> None:
    if args.dry_run:
        print("[DRY RUN] Would call CreateAssignment(assignmentType=CREATE_POOL, subscriptionType=CREDIT_POOL)")
        return
    created = kiro.enable_pool()
    print("Credit pool created." if created else "Credit pool already enabled.")
    print(f"Pool application: {kiro.pool_application_arn()}")


def cmd_add(args, session, kiro, account_id) -> None:
    instance = get_instance(session, kiro.idc_region)
    targets = collect_targets(args, session, kiro.idc_region, instance)
    existing = {(m["principalId"], m["principalType"]) for m in kiro.list_pool_assignments()}
    failed = 0
    for label, pid, ptype in targets:
        if (pid, ptype) in existing:
            print(f"  = {ptype} {label}: already in pool")
            continue
        if args.dry_run:
            print(f"  [DRY RUN] would add {ptype} {label} ({pid})")
            continue
        try:
            kiro.add_to_pool(pid, ptype)
            print(f"  + {ptype} {label}: added")
        except KiroApiError as exc:
            failed += 1
            print(f"  ! {ptype} {label}: {exc.error_type}: {exc.message}")
    print("Note: in a prepaid pool, users without a free seat show 'Awaiting seat'. "
          "Buy seats in the console, then run assign-seats.")
    sys.exit(1 if failed else 0)


def cmd_remove(args, session, kiro, account_id) -> None:
    instance = get_instance(session, kiro.idc_region)
    targets = collect_targets(args, session, kiro.idc_region, instance)
    failed = 0
    for label, pid, ptype in targets:
        if args.dry_run:
            print(f"  [DRY RUN] would remove {ptype} {label} ({pid}) mode={args.mode or 'default'}")
            continue
        try:
            kiro.remove_from_pool(pid, ptype, args.mode)
            print(f"  - {ptype} {label}: removed")
        except KiroApiError as exc:
            failed += 1
            print(f"  ! {ptype} {label}: {exc.error_type}: {exc.message}")
    sys.exit(1 if failed else 0)


def cmd_assign_seats(args, session, kiro, account_id) -> None:
    instance = get_instance(session, kiro.idc_region)
    targets = [t for t in collect_targets(args, session, kiro.idc_region, instance) if t[2] == "USER"]
    if not targets:
        raise SystemExit("assign-seats only accepts users")
    if args.dry_run:
        print(f"[DRY RUN] would AssignSeats for {len(targets)} user(s)")
        return
    resp = kiro.qdev("AssignSeats", {"userIds": [t[1] for t in targets]})
    names = {t[1]: t[0] for t in targets}
    for ok in resp.get("successfulAssignments", []):
        print(f"  + {names.get(ok['userId'], ok['userId'])}: seated (cycle resets {fmt_ts(ok.get('cycleResetDate'))})")
    for bad in resp.get("failedAssignments", []):
        print(f"  ! {names.get(bad['userId'], bad['userId'])}: {bad.get('reason')}")
    sys.exit(1 if resp.get("failedAssignments") else 0)


def cmd_delete_seats(args, session, kiro, account_id) -> None:
    if args.dry_run or not args.yes:
        print(f"Would release {args.count} unassigned seat(s). Re-run with --yes to apply.")
        return
    resp = kiro.qdev("DeleteSeats", {"seatCount": args.count})
    print(json.dumps(resp, indent=2))


def cmd_buy_credits(args, session, kiro, account_id) -> None:
    qty = args.quantity
    if qty < 1:
        raise SystemExit("--quantity must be >= 1")
    cost = qty * ADDON_CREDIT_PRICE_USD
    pool_arn = kiro.pool_application_arn()
    if not pool_arn:
        raise SystemExit("Credit pool is not enabled on this profile. Run: kiro_pool.py enable")
    pm = kiro.payment_model()
    print(f"Profile region : {kiro.profile_region}")
    print(f"Pool           : {pool_arn}")
    print(f"Payment model  : {pm.get('paymentModel')}")
    print(f"Purchase       : {qty} credits  ~= ${cost:,.2f} at list price ${ADDON_CREDIT_PRICE_USD}/credit, valid 12 months")
    if args.dry_run or not args.yes:
        print("Not purchased. Re-run with --yes to charge the AWS account.")
        return
    resp = kiro.purchase_credits(qty, args.client_token)
    print("Purchase submitted:")
    print(json.dumps(resp, indent=2, default=str))
    print("Credits show as Processing until the purchase completes. Check with: kiro_pool.py purchases")


def cmd_purchases(args, session, kiro, account_id) -> None:
    purchases = kiro.list_credit_purchases()
    if args.json:
        print(json.dumps(purchases, indent=2, default=str))
        return
    if not purchases:
        print("No additional credit purchases.")
    for p in purchases:
        print(f"{p['entitlementId']}  qty={p['quantity']}  status={p['status']}  source={p.get('source', '-')}  "
              f"created={fmt_ts(p.get('createdAt'))}  expires={fmt_ts(p.get('expiresAt'))}")


def cmd_set_limit(args, session, kiro, account_id) -> None:
    scope = args.scope.upper()
    if scope == "POOL":
        scope_id, label = account_id, f"pool {account_id}"
    else:
        if not args.target:
            raise SystemExit("--target (username or group display name) is required for user/group scope")
        instance = get_instance(session, kiro.idc_region)
        found = resolve_principals(session, kiro.idc_region, instance["IdentityStoreId"],
                                   [args.target] if scope == "USER" else [],
                                   [args.target] if scope == "GROUP" else [])
        if not found:
            raise SystemExit(1)
        label, scope_id, _ = found[0]
    payload = {"scope": scope, "scopeId": scope_id, "resourceType": "CREDIT"}
    if not args.remove:
        if args.credits is None:
            raise SystemExit("--credits is required unless --remove is given")
        payload["usageLimit"] = float(args.credits)
    if args.dry_run:
        print(f"[DRY RUN] SetUsageLimit {json.dumps(payload)}")
        return
    resp = kiro.qdev("SetUsageLimit", payload)
    print(f"{scope} {label}: limit = {resp.get('usageLimit', 'removed')}")


def cmd_auto_topup(args, session, kiro, account_id) -> None:
    if args.action == "get":
        print(json.dumps(kiro.qdev("GetAutoTopUpRule"), indent=2))
    elif args.action == "delete":
        print(json.dumps(kiro.qdev("DeleteAutoTopUpRule"), indent=2))
    else:
        if args.threshold is None or args.amount is None:
            raise SystemExit("set needs --threshold (percent) and --amount (credits)")
        payload = {"enabled": not args.disable, "triggerThresholdPercent": args.threshold,
                   "topUpAmount": args.amount}
        if args.max_per_cycle is not None:
            payload["maxFiresPerCycle"] = args.max_per_cycle
        cost = args.amount * ADDON_CREDIT_PRICE_USD
        print(f"Rule: buy {args.amount} credits (~${cost:,.2f}) when the pool drops below {args.threshold}% "
              f"(max {args.max_per_cycle or 'unlimited'} per cycle)")
        if not args.yes:
            print("Not applied. Re-run with --yes; each top-up charges the AWS account.")
            return
        print(json.dumps(kiro.qdev("SetAutoTopUpRule", payload), indent=2))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--region", "-r", default="us-east-1", help="Kiro profile region (us-east-1 or eu-central-1)")
    common.add_argument("--idc-region", help="IAM Identity Center region (default: same as --region)")
    common.add_argument("--profile", "-p", help="AWS CLI named profile")
    common.add_argument("--dry-run", "-n", action="store_true", help="Preview without making changes")
    common.add_argument("--verbose", "-v", action="store_true")

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", parents=[common], help="Show pool state").set_defaults(func=cmd_status)
    sub.add_parser("enable", parents=[common], help="Create the credit pool (free)").set_defaults(func=cmd_enable)

    def add_targets(p, groups=True):
        p.add_argument("--username", "-u", action="append", help="Identity Center user name (repeatable)")
        if groups:
            p.add_argument("--group", "-g", action="append", help="Identity Center group display name (repeatable)")
        p.add_argument("--csv", type=Path, help="CSV with a UserName or Email column")

    p = sub.add_parser("add", parents=[common], help="Add users/groups to the pool")
    add_targets(p)
    p.set_defaults(func=cmd_add)

    p = sub.add_parser("remove", parents=[common], help="Remove users/groups from the pool")
    add_targets(p)
    p.add_argument("--mode", choices=["IMMEDIATE", "END_OF_PERIOD"], help="deletionMode (default: service default)")
    p.set_defaults(func=cmd_remove)

    p = sub.add_parser("assign-seats", parents=[common], help="Assign purchased seats to pool users")
    add_targets(p, groups=False)
    p.set_defaults(func=cmd_assign_seats)

    p = sub.add_parser("delete-seats", parents=[common], help="Release unassigned seats")
    p.add_argument("--count", type=int, required=True)
    p.add_argument("--yes", action="store_true")
    p.set_defaults(func=cmd_delete_seats)

    p = sub.add_parser("buy-credits", parents=[common], help="Buy add-on credits (charges the account)")
    p.add_argument("--quantity", "-q", type=int, required=True, help="Number of credits")
    p.add_argument("--client-token", help="Idempotency token (reuse it to retry safely)")
    p.add_argument("--yes", action="store_true", help="Confirm the purchase")
    p.set_defaults(func=cmd_buy_credits)

    p = sub.add_parser("purchases", parents=[common], help="List add-on credit purchases")
    p.add_argument("--json", action="store_true")
    p.set_defaults(func=cmd_purchases)

    p = sub.add_parser("set-limit", parents=[common], help="Set or remove a usage limit")
    p.add_argument("--scope", choices=["pool", "user", "group"], required=True)
    p.add_argument("--target", help="User name or group display name (user/group scope)")
    p.add_argument("--credits", type=float, help="Limit in credits")
    p.add_argument("--remove", action="store_true", help="Remove the limit")
    p.set_defaults(func=cmd_set_limit)

    p = sub.add_parser("auto-topup", parents=[common], help="Automatic top-up rule")
    p.add_argument("action", choices=["get", "set", "delete"])
    p.add_argument("--threshold", type=int, help="Trigger when remaining credits fall below this percent")
    p.add_argument("--amount", type=int, help="Credits to buy per top-up")
    p.add_argument("--max-per-cycle", type=int, help="Max top-ups per billing cycle")
    p.add_argument("--disable", action="store_true", help="Save the rule disabled")
    p.add_argument("--yes", action="store_true")
    p.set_defaults(func=cmd_auto_topup)

    args = parser.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")

    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    credentials = session.get_credentials().get_frozen_credentials()
    account_id = session.client("sts", region_name=args.region).get_caller_identity()["Account"]
    kiro = KiroClient(credentials, args.region, args.idc_region or args.region)
    try:
        args.func(args, session, kiro, account_id)
    except KiroApiError as exc:
        logging.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
