# Spoofskipper fork

Upstream base: see `UPSTREAM_VERSION`. Published module version: `FORK_VERSION`.

The embedder enables transactional outbound updates with
`box.Options.EnableOutboundUpdates` before starting the box. It validates the
complete old and new configs, including all references outside the outbound
graph. Supported replacements are subscription VLESS, VMess, Trojan,
Shadowsocks and Hysteria2 leaves reached through managed stock selectors.

`PrepareOutboundUpdate` constructs and starts detached leaves.
`StagedOutbounds` returns the objects for tracker bindings. `Publish` checks
the request, box lifetime and graph generation, then installs one immutable
index and selector snapshot. A concurrent selection change invalidates the
prepared update. Call `Abort` on any abandoned preparation. After publication,
the embedder controls the drain period through `RetiredLeaves.Close`. This
closes the old leaf's registered services. Established plain TCP streams may
outlive their leaf scope. Box shutdown also releases undrained and staged leaves.

## Upstream updates

Repository: https://github.com/stek29/spoofskipper-sing-box. The Go module
declaration remains `github.com/sagernet/sing-box`; consumers replace it with
`github.com/stek29/spoofskipper-sing-box vX.Y.Z-ss.N`.

`spoofskipper-v1.14` is the maintenance and default branch. The name is
historical; stable minor updates are also proposed for review. The weekly
`Update stable upstream` workflow runs Saturday at 07:23 UTC and reads the latest
non-prerelease GitHub release from SagerNet/sing-box, fetches its exact tag, and
merges actual source into `upstream/vX.Y.Z`. It retains the fork patch commits as ancestors. Merge
conflicts fail the workflow visibly and leave the maintenance branch unchanged.
It updates `UPSTREAM_VERSION` and proposes `FORK_VERSION=vX.Y.Z-ss.1` only
after the source merge. A version-string change alone fails ancestry checks.
The fork owns `.github/workflows`: the merge retains that directory from the
fork rather than importing upstream CI or publishing workflows. This also keeps
pushes within `GITHUB_TOKEN` permissions, which cannot modify workflow files.
Review relevant upstream build/CI changes manually when needed.

Before opening a PR it runs updater regression tests, validates upstream
ancestry, runs the existing tagged patch race tests, vets the touched packages,
and builds the CLI in a read-only job without stored checkout credentials.
A separate write-enabled job imports the tested Git bundle, verifies its commit
identity, and publishes it without executing any candidate code. It then
explicitly dispatches `Spoofskipper outbound
updates` on the proposed branch so checks attach to the PR commit despite
GitHub suppressing push/PR workflow events generated with `GITHUB_TOKEN`.
No PAT or GitHub App secret is needed. Actions must be enabled and the repository
must allow Actions to create PRs; the updater requests only contents, PR and
Actions write permissions. A failed dispatch is a failed updater run.

Review upstream lifecycle, selector and URLTest changes, and run spoofskipper
engine integration tests against the proposed commit before merging. There is
no auto-merge. Use a merge commit (not squash/rebase) to preserve upstream
ancestry. After the reviewed PR merges, base-branch CI repeats all checks and
publishes the tested commit as an immutable module tag. Existing tags are never
moved. For a fork-only patch release, increment the `-ss.N` suffix in the PR.
No binary/container/GitHub release is created by this workflow.

If an update PR is pending, the scheduler preserves its source and ensures its
current head has running or successful dispatched checks, retrying missing or
failed dispatches. A pushed branch without a PR is validated again and its PR
creation retried. Rebase or merge the current maintenance branch into a pending
PR when needed. To abandon a closed update PR, delete its `upstream/vX.Y.Z`
branch after review before retrying. Conflicts can be reproduced locally with
`bash .github/scripts/prepare-upstream.sh vX.Y.Z` from a clean checkout.

Renovate maintains workflow action dependencies only, with automerge disabled.
Its GitHub App must be installed for this repository for those PRs; stable
upstream source updates do not depend on Renovate installation. Consumer
Renovate should use `github-tags` for `stek29/spoofskipper-sing-box`, allowing
only `vX.Y.Z-ss.N` tags and prereleases, since `-ss.N` is a SemVer prerelease.

Activation: merge the maintenance setup PR into the default branch, then run
`gh workflow run upstream.yml --repo stek29/spoofskipper-sing-box` and verify
the resulting update PR and explicitly dispatched checks. Scheduled workflows
only run from the default branch; GitHub can suspend them after 60 days without
repository activity. Keep Actions failure notifications enabled.

## Inline rule-set replacement

`LocalRuleSet.PrepareInlineRules` validates and owns a replacement for an inline
rule-set before returning a one-shot `func() error` publication closure. Closing
or replacing the set invalidates outstanding preparations. Callers must serialize
lifecycle and coordinated updates; publication across several tags is not atomic.
Replacements preserve all rule-set metadata flags so startup observers and DNS
validation remain valid. Predicate capability changes require rebuilding the core.

The fork checks include `route/rule` race tests for publication, ownership,
metadata compatibility, callback behavior and lifecycle invalidation.

## Rule-set readiness

Rule sets can opt into `require_nonempty`. Empty content is rejected before
publication, so failed local or remote refreshes retain the loaded generation.
Remote HTTP 304 responses require a validated representation and the matching
conditional request; they cannot complete an initial load without content.

## Router build profile

The optional `without_api_service` build tag omits only the native
`services[].type: "api"` daemon management service. Full builds retain it.
Clash API, DNS, proxy protocols and transports are unchanged. This allows an
embedder to avoid the unused daemon/gRPC server dependency on constrained hosts.
