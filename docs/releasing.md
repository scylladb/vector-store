# Releasing binaries from vector-store repositiory

## Releasing vector-store

> **The release workflow is disabled** until VECTOR-1294 is done. Publishing a
> GitHub release starts nothing: no Docker images, release assets, cloud images
> or announcement. Do not publish one before the workflow is enabled again.

Building an architecture other than the host's requires qemu plus docker
support for emulated builds. See
https://docs.docker.com/build/building/multi-platform/. You can use
`scripts/prepare-docker-qemu` script to register qemu handlers in docker
engine. Building only the host's native architecture doesn't need qemu.

Release version is based on git annotated tags. You can create a new tag using:

```bash
git tag -a X.Y.Z <commit> -m "Release version X.Y.Z"
git push <remote> refs/tags/X.Y.Z
```

`<remote>` is the remote of `scylladb/vector-store`. In a clone of a fork that
is not `origin`; `git remote -v` shows which one it is. Pushing the one tag,
rather than `--tags`, keeps local tags that differ from upstream's out of the
repository.

GitHub doesn't support creating annotated tags, so you must do them from local
environment. You can add additional metadata to the tag, for example
`X.Y.Z-dev` for development releases.

Then publish the GitHub release, which starts the release workflow:

```bash
gh release create X.Y.Z -R scylladb/vector-store --verify-tag \
    --title vector-store-X.Y.Z --latest --notes-file notes.md
```

For a patch on an older series, pass `--latest=false` instead of `--latest`,
so the GitHub release of the newest series stays marked as the latest one.

The `vector-store-release` Claude Code skill (`.claude/skills/`) walks through
a whole release: writing the notes and the Slack announcement, tagging,
publishing, and checking what the workflow produced.

In GitHub Actions there is a release workflow that builds the release artifacts
and uploads them to GitHub and DockerHub. It is triggered when a GitHub Release
is published, or manually via Run workflow with `VECTOR_VERSION`, and runs on
both amd64 and arm64 runners. Before building artifacts it runs the full
validator test suite.

The run fails before it builds anything unless the version is an annotated tag
whose commit is on `master` or on a release branch. A release branch is named
`branch-X.Y` and is needed only for a patch that cannot be cut from `master`.
It counts only if repository rulesets require a pull request with at least one
approval for it and restrict its creation, as they do for `master`.

The `upload-release-assets` job attaches to the GitHub release the same set of
files `scripts/upload-release` uploads by hand:

- `vector-store-{version}-{amd64,arm64}.tar.gz`
- `vector-store-{version}.cdx.json`
- `vector-store-docker-{version}-{amd64,arm64}.cdx.json`
- `SHA256SUMS`, the checksums of the files above

It runs before `build-cloud-images` on purpose: the packer provisioner installs
the service by downloading the tarball from the release page (see
`packer/files/vector_store_install_image`), so as long as the release carries no
assets the cloud image build cannot succeed.

Only a run started by publishing a release uploads anything. A
`workflow_dispatch` run takes an arbitrary `VECTOR_VERSION` and must not replace
the assets of an already-published release, so it attaches nothing and builds
its images from whatever the release page already carries; if the tarball is
missing there, the image build fails at the download, naming the URL.
Re-running a failed release run keeps its `release` event, so that recovery
path uploads normally.

`push-docker` also tags the image as `scylladb/vector-store:latest`, but only
when `VECTOR_VERSION` is the newest GA release, i.e. the highest `X.Y.Z`
annotated tag in the repository. A patch of an older series or a pre-release
therefore never moves `latest`. To move it anywhere else, retag by hand:

```bash
docker buildx imagetools create --tag scylladb/vector-store:latest scylladb/vector-store:X.Y.Z
```

### Approval

The jobs that publish the release or log in to a cloud wait until a reviewer of
their GitHub environment approves them, under **Review deployments** on the run
page. A release needs two approvals, a minute or so apart:

1. `push-docker` and `upload-release-assets`, after the tests and the build
   (environment `release`)
2. `build-cloud-images`, when these two are done (environment `release-cloud`)

Before the first approval, check that:

- the run was started from `master` or from the version tag. A run uses the
  workflow file of the ref it was started from, so another one could come with
  a changed workflow.
- the tag points to the commit you expect, and this commit is on `master` or on
  a release branch.

Rejecting a job fails the run without giving it any secret.

`announce` runs about 25 minutes later, when the cloud images are ready. Its
environment, `release-followup`, needs no approval.

Required settings:

- `release` and `release-cloud`: at least two reviewers, with **Prevent
  self-review** turned on. Without it, a reviewer who started the release could
  approve it alone.
- All three environments: deployments only from `master` and from version tags,
  and no bypass for administrators.
- A ruleset that limits who can create version tags. Nothing else protects the
  secret of `release-followup`.
- Docker Hub: an OIDC connection of the `scylladb` organization that accepts only
  the subject `repo:scylladb/vector-store:environment:release` and allows only to
  push images to `scylladb/vector-store`. The variable
  `DOCKERHUB_OIDC_CONNECTIONID` of the environment `release` holds its ID, which
  is not a secret. `push-docker` logs in with it, so there is no Docker Hub token
  to store.
- AWS and GCP: the role and the workload identity provider accept only the
  subject `repo:scylladb/vector-store:environment:release-cloud`. The secrets of
  the environment `release-cloud` hold their names. Do not let them accept
  `release` too: `push-docker` could then log in to both clouds.

GitHub creates a missing environment without any protection when a job uses it,
so set up a deleted one again before the next release.

### Slack announcement

The last job, `announce`, posts the release to `#release-announce` with
`@here`. On its own it only says that the version is released and links the
release notes. For a release users should hear more about, write the
announcement into the release notes as a hidden block, which GitHub does not
render on the release page:

```markdown
<!-- slack-announcement
:rocket: *ScyllaDB Vector Store 1.13.0* is out! One fix worth upgrading for, and one trade-off to check first:
:white_check_mark: Searches no longer stall during deletes. With usearch 2.22 each delete on a 136M-row index walked a long run of slots, and at 2 deletes/s p99 search latency reached 880 ms; with usearch 2.26 it stays under 5 ms at up to 50 deletes/s (#634)
:warning: Search throughput is lower in some configurations: −4% on x86 F32, −6% on arm64 F16, −13% on x86 F16, and 1M-vector index builds take 5–20% longer. arm64 F32 is at parity and F16 recall is up 1.3 points. For a half-precision index, prefer BF16 (#634, #645)
Recommended if your workload deletes rows; benchmark first if you serve F16 indexes on x86.
-->
```

The block must open with a line holding exactly `<!-- slack-announcement` and
close with a line holding exactly `-->`; a block that is never closed fails the
job rather than posting the wrong text. Its contents are posted as they are,
so write them in Slack's formatting rather than GitHub's: `*bold*`,
`<https://…|link text>`, `:emoji:`. Slack reads `<…>` as a link or a mention,
so write a literal `<`, `>` or `&` (as in `p99 < 5 ms`) as `&lt;`, `&gt;` or
`&amp;`. The job puts `@here` in front, turns PR
numbers such as `(#634, #645)` into links, and adds a line linking the release
notes.

Aim the announcement at someone deciding whether to upgrade: one line on what
kind of release it is, a `:warning:` line for each change in behaviour, defaults
or performance they should check first, the fixes that matter grouped into a
line or two, and a recommendation on who should upgrade. Leave the rest to the
release notes, including security-related dependency updates such as RUSTSEC
advisories: they are listed in the notes, not announced. The exception is a
fix of very high severity in what the release ships beyond its Rust
dependencies, such as the remotely triggerable kernel flaw fixed in the 1.16.0
cloud images: it gets a `:white_check_mark:` line of its own.

The job reads the notes when it runs, not from the release event, so to correct
a block before the announcement goes out, edit the release notes. If the job
has failed, re-run it after editing. The job summary shows the message it
posted. Slack answers a refused message with HTTP 200, so the job checks the
`ok` field of the reply and fails, naming Slack's error, when it is false.

### Verifying a release

`SHA256SUMS` covers the archives and the SBOMs, but not
`vector-store-cloud-images-{version}.json`, which is attached later. In the
directory with the downloaded assets run:

```bash
sha256sum --check --ignore-missing SHA256SUMS
```

This finds a damaged download. It does not prove who built the file, since
whoever can replace an asset can replace `SHA256SUMS` too. For that, the
workflow also creates a signed
[build provenance attestation](https://docs.github.com/en/actions/concepts/security/artifact-attestations)
for the archives and SBOMs, and for the `{version}` and `{version}-{arch}`
Docker images. GitHub keeps the attestations, and `gh` checks them:

```bash
gh attestation verify vector-store-X.Y.Z-amd64.tar.gz -R scylladb/vector-store \
    --signer-workflow scylladb/vector-store/.github/workflows/release.yaml \
    --source-ref refs/tags/X.Y.Z
gh attestation verify oci://docker.io/scylladb/vector-store:X.Y.Z -R scylladb/vector-store \
    --signer-workflow scylladb/vector-store/.github/workflows/release.yaml \
    --source-ref refs/tags/X.Y.Z
```

`--source-ref` is the ref the workflow ran on, so leave it out for images
pushed by a `workflow_dispatch` run. The attestation of such an image also names
the commit of that ref, and not the one of the version that was built. Releases
built with the scripts below have `SHA256SUMS` but no attestations, and those
before this was introduced have neither.

## Manual release

In case you want to build the release manually, you can use the scripts in
`scripts/` directory. The scripts are designed to be run from the root of the
repository.

Script `scripts/run-with-release-toolchain` can create a correct version for
the `Cargo.toml` file based on annotated tags using `git describe --dirty`.

To build the release you need to git clone repository and switch to the desired
version tag. Then from the root of the repository run:

```bash
./scripts/build-release
```

This will create a tar.gz release in the `target/{amd64,arm64}/release`
directories and per-architecture docker images. The script optionally accepts a subset of
architectures to build as arguments (e.g. `./scripts/build-release arm64`).
Building an architecture matching the host doesn't need qemu — this is how
the release workflow builds each architecture natively on its own per-arch
runner. Building a non-native architecture still requires qemu.

No multi-platform docker image is built locally: the default docker driver
cannot store one in the classic image store. Instead the multi-arch tag is
assembled registry-side from the pushed per-arch images when uploading:

```bash
./scripts/upload-dockers
```

This pushes the per-arch images, combines them into the multi-arch tag with
`docker buildx imagetools create`, and moves `latest` to it under the same
rule as the workflow. The multi-arch tag lists exactly the two architectures:

```
Manifests:
  linux/amd64
  linux/arm64
```

Two details are deliberate here. The per-arch images are combined *by the
digest of their `linux/<arch>` manifest*, not by their tags, because buildx
attaches a provenance attestation to each build: that makes even a
single-platform image an index bundling the image with an extra
`unknown/unknown` manifest, and combining the tags directly would copy those
into the multi-arch tag as well. The attestations remain available on the
per-arch tags (`docker buildx imagetools inspect --format '{{json
.Provenance}}' scylladb/vector-store:{version}-amd64`), they are just not
carried into the combined tag.

The combining also uses `imagetools` rather than `docker manifest create`,
because the latter refuses a source image that is itself an index and fails
with `<image> is a manifest list`.

The build script also generates SBOM files in CycloneDX JSON format:
- `vector-store-{version}.cdx.json` — Cargo dependencies SBOM generated by
  `cargo-cyclonedx`
- `vector-store-docker-{version}-{arch}.cdx.json` — per-architecture Docker
  image SBOM generated by `syft`, covering OS-level packages from the base
  image (one per architecture: amd64, arm64)

After building the release you ought to update the release notes in GitHub and
upload the tar.gz files and both SBOM files to the release. You can use the
upload script to do this:

```bash
./scripts/upload-release
```

This will upload all tar.gz archives and SBOM files, and a `SHA256SUMS` file
with their checksums, to the GitHub release matching the current version tag.
It requires the `gh` CLI to be installed and authenticated.

## Registering the release in siren

The release workflow does not register the release in siren. Somebody with siren
rights adds each GA release there by hand, with the image IDs from the packer
manifest:

- the `us-east-1` AMI of the last amd64 and of the last arm64 `amazon-ebs`
  build. The `artifact_id` of a build is a comma-separated `region:ami` list.
- the `artifact_id` of the last `googlecompute` build.

A re-run of `build-cloud-images` appends its builds to the manifest, so only the
last one of each kind counts.

The manifest is attached to the release as `vector-store-cloud-images-X.Y.Z.json`.
A run started via `workflow_dispatch` attaches nothing to the release: download
the `vector-store-cloud-images-X.Y.Z` artifact from the run page instead.

A patch on an older series must not become the default version in siren.

### Prerequisites

- Docker; qemu support is needed only when building a non-native
  architecture (see `scripts/prepare-docker-qemu`)
- Docker `buildx` plugin, used by `scripts/upload-dockers` to assemble the
  multi-arch tag. It is packaged separately from the docker engine, as
  `docker-buildx-plugin` in Docker's own repositories and `docker-buildx` in
  Debian/Ubuntu
- `jq` installed (used by `scripts/upload-dockers`)
- `cargo-cyclonedx` installed (`cargo install cargo-cyclonedx`)
- `syft` installed (see https://github.com/anchore/syft)
- `gh` CLI installed and authenticated (see https://cli.github.com/)

## Releasing docker toolchain image

Building release of vector-store requires a docker image with the toolchain.
The image is built from `scripts/Dockerfile.toolchain` and pushed to GitHub
registry as
`ghcr.io/scylladb/vector-store-toolchain:$toolchain_version-$rust_version-$TARGETARCH`.

The `$toolchain_version` is defined in `scripts/build-docker-toolchain` and
`$rust_version` is defined in `rust-toolchain.toml`.
`scripts/run-with-release-toolchain` holds the digest of the published image
for each architecture and pulls the image by it. When it has no digest for the
current versions, it compares them with master. If they differ, as in a PR that
changes them, it builds the image locally. If they are the same, it fails, so
after such a PR is merged the builds of master and of PRs fail until all the
steps below are done.

To change the Rust version:

1. Set `channel` in `rust-toolchain.toml`, and the tag and digest of the base
   image in `scripts/Dockerfile.toolchain`. The build fails when the two name
   different versions. Get the digest of the multi-arch image with
   `docker buildx imagetools inspect --format '{{.Manifest.Digest}}' rust:<version>-bookworm`.
2. After the PR is merged, run the `release-toolchain.yaml` workflow on
   `master`. It builds and pushes the image of both architectures.
3. Open a second PR that updates both lines of the digest list in
   `scripts/run-with-release-toolchain`: the version at the start of the line
   and the digest. The summary of that run shows both.

When we change `Dockerfile.toolchain` or `build-docker-toolchain` script in a
way that affects the image, we must bump the `$toolchain_version` in
`build-docker-toolchain` and do steps 2 and 3.

## Updating the pinned tools and images

The release build uses fixed versions of the third-party software it
downloads, checked against a checksum or digest kept in this repository, so a
changed download fails the build. The crates are covered by `Cargo.lock`, and
`cargo-cyclonedx` by its exact version and `--locked`.

Not pinned:

- packages of the operating system, in the toolchain image and in the cloud
  images
- the Ubuntu image that the cloud images start from: the build takes the newest
  one that Canonical published and then upgrades all its packages, so a fixed
  image would not make the result reproducible

| What | Where | Source of the checksum or digest |
|---|---|---|
| syft | `release.yaml`, `SYFT_*` | `syft_<version>_checksums.txt` of the [syft release](https://github.com/anchore/syft/releases) |
| Packer | `release.yaml`, `PACKER_VERSION`, `PACKER_SHA256` | `https://releases.hashicorp.com/packer/<version>/packer_<version>_SHA256SUMS` |
| Packer plugins | `release.yaml`, `PACKER_AMAZON_*`, `PACKER_GOOGLECOMPUTE_*` | `packer-plugin-<name>_v<version>_SHA256SUMS` of the [amazon](https://github.com/hashicorp/packer-plugin-amazon/releases) or [googlecompute](https://github.com/hashicorp/packer-plugin-googlecompute/releases) release, line `x5.0_linux_amd64.zip` |
| Base of the Docker image | `scripts/build-dockers` | `docker buildx imagetools inspect redhat/ubi9-minimal:latest`; the tag to write next to it is in the image's `version` and `release` labels |
| Vector, vmagent | `packer/files/vector_store_install_image`, `VECTOR_*`, `VMAGENT_VERSION`, `VMUTILS_SHA256` | keep in sync with Siren, see the comment there |
| Python packages of the cloud images | `packer/files/vector_store_install_image`, `PIP_REQUIREMENTS` | "Download files" of the package on [PyPI](https://pypi.org): the wheels for x86_64 and aarch64, or the only one |
| node_exporter | `packer/files/node_exporter_install`, `VERSION`, `SHA256` | `sha256sums.txt` of the [node_exporter release](https://github.com/prometheus/node_exporter/releases) |
| process-exporter | `packer/files/install_process_exporter.sh`, `PROCESS_EXPORTER_*` | `checksums.txt` of the [process-exporter release](https://github.com/ncabatoff/process-exporter/releases) |
| Toolchain image and its base | `scripts/run-with-release-toolchain`, `scripts/Dockerfile.toolchain` | see above |

Pinned images do not pick up security fixes on their own. Before each release,
compare the digest of `redhat/ubi9-minimal:latest` with the one in
`scripts/build-dockers`, and if they differ, update it in a PR merged before
the cut. The tools can wait until there is a reason to update them.
