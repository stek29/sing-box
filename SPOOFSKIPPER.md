# Spoofskipper fork

Upstream base: SagerNet/sing-box v1.14.4.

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

The fork Renovate rule matches stable upstream tags against the base line
above. When the rule is enabled, its proposed documentation update opens
the rebase review. Rebase the
fork patches in a review branch, update the base and review upstream lifecycle,
selector and URLTest changes. Run the tagged fork race workflow and the
spoofskipper engine integration suite against that checkout. After review and
successful checks, tag the exact tested commit manually as `vX.Y.Z-ss.N`.
