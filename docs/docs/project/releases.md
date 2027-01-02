---
title: Releases
description: Tag a Go module version and publish curated release notes.
---

Create a normal release from `main`:

```bash
./scripts/release.sh 1.2.3
```

The script is the release path for this repository. It validates the tree,
creates and builds a Docusaurus snapshot for the release, commits and pushes
that snapshot to `main`, then creates and pushes the annotated tag. The docs
push triggers GitHub Pages, while the tag triggers the workflow that validates
the code and publishes the GitHub release. The tag is the release: applications
fetch it with `go get`. The script also asks the Go
module proxy and pkg.go.dev to fetch the new version.

Attach curated release notes to the GitHub release:

```bash
./scripts/release.sh 1.2.3 --notes release-notes.md
```

The release script stores notes verbatim in the annotated git tag, including markdown headings.

If proxy.golang.org or pkg.go.dev is unavailable, rerun the release script only if
the tag was not pushed. After a successful tag push, the Go index sync is
best-effort and can be skipped with `SKIP_GO_INDEX_SYNC=1`.

The GitHub release workflow uses release notes in this order:

1. Manual `release_notes` input from `workflow_dispatch`.
2. Annotated tag message from `scripts/release.sh --notes`.
3. Generated commit log since the previous tag.

## Release checklist

Before tagging:

1. Run the Go test suite.
2. Confirm release notes describe user-facing behavior, and migrations.
3. Run `scripts/release.sh`; it creates and validates the versioned docs before tagging.
4. Confirm the Pages and Release workflows both completed successfully.
5. Confirm pkg.go.dev has rendered the new version.
6. Confirm the GitHub release and versioned documentation are available.

Do not create release tags manually unless you are repairing a failed release and understand which script checks you are bypassing.

## Breaking Releases

While Orisun is below `1.0`, use a minor-version bump for storage or API changes
that require operator action. Describe the supported upgrade source explicitly;
this release upgrades storage from `0.13.0` and rejects older formats.

Breaking release notes should include:

- what changed for existing deployments,
- whether startup migrations run automatically,
- backup and rollback expectations,
- the required stop-all-old-nodes, then start-one-upgraded-node sequence for clustered deployments,
- whether external consumers need to remap stored positions.
