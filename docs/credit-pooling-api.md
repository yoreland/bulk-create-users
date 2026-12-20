# Kiro credit pooling API notes

Captured on 2026-12-20 from the Kiro console (account 077090643075) while creating a new
profile in Europe (Frankfurt, `eu-central-1`) backed by an IAM Identity Center instance in
`us-east-1`. Request shapes come from the console's network traffic and from the AWS SDK
service model bundled in the console JavaScript. These are internal APIs and can change.

Product docs: https://kiro.dev/docs/enterprise/credit-pooling/

## Regions and endpoints

A Kiro profile is one AWS account plus one Region. The Identity Center instance can be in a
different Region. Every script in this repo now takes both:

| Flag | Meaning | Used for |
|------|---------|----------|
| `--region` | Kiro profile region (`us-east-1` or `eu-central-1`) | assignments, seats, credits, limits |
| `--idc-region` | Identity Center region (defaults to `--region`) | Identity Store, SSO admin, user-subscriptions |

| Endpoint | X-Amz-Target prefix | SigV4 service | Notes |
|----------|---------------------|---------------|-------|
| `https://management.{profile_region}.kiro.dev/` | `KiroControlPlaneService` | `codewhisperer` | Create/List/Update/Delete profile |
| `https://management.{profile_region}.kiro.dev/` | `KiroControlPlaneQDeveloperService` | `q` | Assignments, seats, credits, limits, auto top-up |
| `https://codewhisperer.us-east-1.amazonaws.com/` | `AmazonQDeveloperService` | `q` | Legacy, us-east-1 only. `codewhisperer.eu-central-1.amazonaws.com` does not resolve. |
| `https://service.user-subscriptions.{idc_region}.amazonaws.com/` | `AWSZornControlPlaneService` | `user-subscriptions` | Pass `subscriptionRegion` = profile region |

All calls are `POST /` with `Content-Type: application/x-amz-json-1.0`.

## Lifecycle of a new pooled profile

1. **Create profile** (console "Sign up for Kiro"; free):
   `KiroControlPlaneService.CreateProfile`
   ```json
   {"profileName":"KiroProfile-eu-central-1",
    "referenceTrackerConfiguration":{"recommendationsWithReferences":"ALLOW"},
    "activeFunctionalities":["ANALYSIS","CONVERSATIONS","TASK_ASSIST","TRANSFORMATIONS","COMPLETIONS"],
    "resourcePolicy":{"effect":"ALLOW"},
    "optInFeatures":{"dashboardAnalytics":{"toggle":"ON"}},
    "identitySource":{"ssoIdentitySource":{"instanceArn":"arn:aws:sso:::instance/ssoins-…","ssoRegion":"us-east-1"}},
    "clientToken":"<uuid>"}
   ```
   → `{"profileArn":"arn:aws:codewhisperer:eu-central-1:<acct>:profile/<id>"}`

2. **Check billing model**: `KiroControlPlaneQDeveloperService.GetPaymentModelEligibility {}`
   → `{"paymentModel":"PREPAID","isIndividualSubscriptionAllowed":false,"isMemberAccount":false,"isSorSupported":true}`.
   The new Frankfurt profile returned `isIndividualSubscriptionAllowed=false`; the older
   us-east-1 profile in the same account returned `true`. With `false`, Pro/Pro+/Power
   `UpdateAssignment` calls are not an option and `kiro_subscribe.py` now stops early.

3. **Enable the pool** (free): `KiroControlPlaneQDeveloperService.CreateAssignment`
   `{"assignmentType":"CREATE_POOL","subscriptionType":"CREDIT_POOL"}` → `{}`
   (`ConflictException` if it already exists). Afterwards `ListProfiles` returns
   `creditPools:[{"arn":"arn:aws:sso::<acct>:application/ssoins-…/apl-…"}]`; that
   application ARN is the pool. Until the pool exists, pool calls return
   `ResourceNotFoundException: Credit sharing is not set up on this Kiro profile yet.`

4. **Buy seats** ($20/seat/month, 500 monthly credits each, prorated). The console does
   **not** call a Kiro API for this. It loads the `@amzn/aws-ppoa-plan-management-widget`
   checkout widget with:
   ```js
   {appCode:"KiroEnterprisePooling", checkout:{type:"pooledItemPurchase",
     items:[{type:"plan", planCode:"KiroPoolingSeatPrepaid", quantity:N}],
     pool:{instanceArn, applicationArn:<pool arn>, subscriptionRegion}}}
   ```
   The widget talks to the user-subscriptions endpoint. Its request shapes were not
   captured, so seat purchase stays a console step for now. Releasing seats does have an
   API: `DeleteSeats {"seatCount":N}` (N ≥ 1) → `{seatsRemoved, remainingSeats, assignedSeats}`.

5. **Add users / groups** (free; no seat purchase):
   `CreateAssignment {"principalId":"<idc user or group id>","principalType":"USER|GROUP","subscriptionType":"CREDIT_POOL"}`.
   Verified: the user appears in `ListAssignments {"assignmentCategory":"CREDIT_POOL"}` and in
   Zorn `ListSeatAssignments` as `INACTIVE` (console: "Awaiting seat") until a seat is free.
   Remove with `DeleteAssignment {principalId, principalType, subscriptionType:"CREDIT_POOL", deletionMode?}`,
   where `deletionMode` is `IMMEDIATE` or `END_OF_PERIOD`.

6. **Assign seats**: `AssignSeats {"userIds":[…]}` (1+ ids) →
   `{successfulAssignments:[{userId, assignedAt, cycleResetDate}], failedAssignments:[{userId, reason}]}`.

7. **Add credits by API** (the "dynamic add credit" path):
   `KiroControlPlaneQDeveloperService.PurchaseCredits`
   ```json
   {"quantity": 1000, "clientToken": "<uuid, idempotency>"}
   ```
   → `{"entitlementId":"…","quantity":1000,"status":"…","expiresAt":<epoch>}`.
   `quantity` must be ≥ 1 (validated). The pool must exist first. List price is $0.04 per
   credit, valid 12 months, charged to the AWS account. The console's own "Buy more credits"
   button goes through the checkout widget with
   `items:[{type:"addOn", addOnCode:"CreditAddonPrepaid" | "CreditAddon", quantity:N}]`; the
   bundled console code defines a `PurchaseCredits` mutation key but does not call it.
   **A real purchase was not executed during this capture** (it charges the account), so the
   response `status` values and processing time are unverified.

   Check purchases: `ListCreditPurchases {status?, maxResults?, nextToken?}` →
   `{creditPurchases:[{entitlementId, quantity, status, source, createdAt, expiresAt}]}`.

8. **Automatic top-up**: `GetAutoTopUpRule {}`, `DeleteAutoTopUpRule {}`,
   `SetAutoTopUpRule {"enabled":true,"triggerThresholdPercent":20,"topUpAmount":1000,"maxFiresPerCycle":2}`.
   In this account all three return `AccessDeniedException: Your account is not authorized
   to make this call.` The console hides the feature behind a flag, so it appears to be
   allow-listed.

9. **Usage limits**: `SetUsageLimit {"scope":"POOL|USER|GROUP","scopeId":"<acct id | user id | group id>","resourceType":"CREDIT","usageLimit":300}`.
   Omit `usageLimit` to remove the limit (verified). `ListUsageLimits {}` returns all limits.
   A new pool starts with a `POOL` limit of 10,000 credits. The API accepted a user limit
   (99,999) larger than the pool's credits (0), although the docs say the console blocks this.

## Reading pool state

| Data | Call |
|------|------|
| Profile + pool ARN | `KiroControlPlaneService.ListProfiles {"optInFeaturesType":"KIRO"}` |
| Credits (monthly + additional, used) | Zorn `ListEntitlements {"appCode":"Kiro","include":["USAGE"],"ownerAccountId":<acct>,"principal":{"pool":<acct>},"subscriptionRegion":<profile region>}` – items with `details.poolSubscription` (seats, `quotaPerSeat` 500) and `details.addon` (purchased credits) |
| Seats | Zorn `ListSeatAssignments {"accountId","serviceCode":"Kiro","planCode":"KIRO_POOLING_SEAT_PREPAID","subscriptionRegion","instanceArn","applicationArn":<pool arn>,"maxResults":100}` → `{totalSeats, availableSeats, activeSeats, inactiveUsers, pendingSeatCount, items:[{userId,status}]}` |
| Members | `ListAssignments {"assignmentCategory":"CREDIT_POOL"}` (enum: `CREDIT_POOL`, `SUBSCRIPTION`) |
| Per-user subscriptions | Zorn `ListUserSubscriptions` – pooled users show `type.amazonQ = KIRO_POOLING_SEAT_PREPAID` |

## IAM actions

The Kiro admin policy lists these credit-pool actions: `q:GetPaymentModelEligibility`,
`q:CreateAssignment`, `q:DeleteAssignment`, `q:UpdateAssignment`, `q:AssignSeats`,
`q:DeleteSeats`, `q:PurchaseCredits`, `q:ListCreditPurchases`, `q:SetUsageLimit`,
`user-subscriptions:ListSeatAssignments`, `user-subscriptions:ListEntitlements`,
`user-subscriptions:ListUsageLimits`, `user-subscriptions:CreateClaimAddOn`,
`user-subscriptions:ListClaimAddOns`, `codewhisperer:CreateProfile`, `codewhisperer:ListProfiles`.

## Open items

- Seat purchase by API (checkout widget → user-subscriptions) is not mapped yet.
- `PurchaseCredits` was validated up to request validation only; run
  `python kiro_pool.py buy-credits -q <n> --yes` once to confirm a real purchase end to end.
- Auto top-up returns `AccessDeniedException` for this account.
