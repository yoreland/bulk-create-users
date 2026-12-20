# Changelog

## [Credit pooling] - 2026-12-20

Re-validated against a new Kiro profile in eu-central-1 (Frankfurt) backed by an Identity Center instance in us-east-1. New profiles default to credit pooling.

### Added
- `kiro_pool.py`: enable the pool, add/remove users and groups, assign/release seats, buy add-on credits by API (`PurchaseCredits`), list purchases, set/remove pool/user/group usage limits, auto top-up rule, and a `status` overview.
- `kiro_api.py`: shared SigV4 client for `management.{region}.kiro.dev` (`KiroControlPlaneService`, `KiroControlPlaneQDeveloperService`) and user-subscriptions (`AWSZornControlPlaneService`).
- `docs/credit-pooling-api.md`: captured request/response shapes and what is verified.

### Changed
- `kiro_subscribe.py`, `kiro_unsubscribe.py`, `idc_manager.py export-subscriptions`: new `--idc-region` flag. `--region` is now the Kiro profile region; Identity Store and user-subscriptions calls use the IdC region with `subscriptionRegion` set to the profile region.
- Assignment calls outside us-east-1 use `https://management.{region}.kiro.dev/` with target `KiroControlPlaneQDeveloperService` (`codewhisperer.eu-central-1.amazonaws.com` does not resolve). us-east-1 keeps the legacy endpoint.
- `kiro_subscribe.py` / `kiro_unsubscribe.py` stop with a pointer to `kiro_pool.py` when the profile does not allow individual subscriptions.
- `get_kiro_app_arn` picks `KiroProfile-<profile region>` when one IdC instance backs several profiles.
- Pooled seats (`KIRO_POOLING_SEAT_PREPAID`) export as `Kiro Credit Sharing`.

### Fixed
- `kiro_migrate.py` failed at import (`create_assignment` no longer existed after the switch to `UpdateAssignment`).

### Not verified
- Real `PurchaseCredits` purchase (only request validation was exercised), seat purchase by API (console uses a checkout widget), auto top-up (AccessDenied in the test account).


## [Enhanced] - 2026-04-14

### Added
- **`kiro_unsubscribe.py`** - New tool to remove Kiro subscriptions from users
  - Supports single user (`--username`) or batch (`--csv`)
  - Dry-run mode (`--dry-run`) for safe preview
  - Automatic filtering of users without subscriptions
  - Note: Deletion enters "pending removal" state, effective at end of billing month

### Changed
- **`kiro_subscribe.py`** - Upgraded to support subscription lifecycle management
  - Switched from `CreateAssignment` to `UpdateAssignment` API
  - Now supports create, upgrade, and downgrade in a single operation
  - No more `ConflictException` when modifying existing subscriptions
  - Correctly uses SigV4 service name `q` (not `codewhisperer`)

### Fixed
- Fixed SigV4 signing: Service name must be `q` for write operations, not `codewhisperer`
- Improved error handling for subscription operations
- Better user feedback when subscriptions already exist

### Technical Details

**API Changes:**
```diff
- X-Amz-Target: AmazonQDeveloperService.CreateAssignment
+ X-Amz-Target: AmazonQDeveloperService.UpdateAssignment
```

**Behavior:**
- `UpdateAssignment` handles both new subscriptions and modifications
- For new users: Creates subscription
- For existing users: Upgrades or downgrades to new tier
- Single API call, no need to delete and recreate

**New API:**
```
X-Amz-Target: AmazonQDeveloperService.DeleteAssignment
Endpoint: https://codewhisperer.{region}.amazonaws.com/
SigV4 Service: q
```

### Testing
All changes have been validated in production environment:
- ✅ Add subscription (new users)
- ✅ Upgrade subscription (Pro → Pro+)
- ✅ Downgrade subscription (Pro+ → Pro)
- ✅ Remove subscription (deletion with pending removal state)
- ✅ Query subscription status

### Documentation
- Updated README.md with new "Subscription Management" section
- Added usage examples for upgrade/downgrade/remove operations
- Clarified API changes and behavior
- Removed obsolete `ConflictException` troubleshooting entry

---

## Original Release

See original repository: https://github.com/kiro-community/bulk-create-users
