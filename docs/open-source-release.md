# Open-source release checklist

This is a release preparation checklist, not an announcement or approval
to change repository visibility. The gateway currently depends on the
public Service Forge Go module, pinned in `go.mod`. It does not require
opening another repository just to resolve that module, provided the
pinned version remains available. A cached build is not proof of public
dependency availability.

## Before changing visibility

- [ ] **Confirm rights and licensing.** Have the maintainers or rights
  holders approve the public scope and choose an open-source license for
  the gateway. Check the license terms of the exact pinned Service Forge
  version and code moved from it. Determine whether it needs a licensed
  release and a dependency bump. Add the approved license and required
  notices; do not confuse public visibility with a license.
- [ ] **Review what would become public.** Audit reachable commits,
  branch and tag names, authors' public metadata, release archives,
  issues and PRs, Actions logs and artifacts. Include private service
  names, credentials and customer data in the review. Rotate any
  exposed credential before publication; removing it from the latest
  tree does not remove it from Git history. An initial pattern scan is
  not a complete audit.
- [ ] **Check the exact release commit without credentials.** Run
  `bash scripts/check-public-build.sh <candidate-ref>`. It checks a Git
  snapshot with an empty Go module and build cache, no workspace and no
  inherited credentials. Run `go test -race ./gateway/...` and the
  Linux mixed-proxy checks in [Testing](testing.md) as well.
- [ ] **Prepare the first release.** Verify the quickstart on a clean
  machine, add a maintainer-approved way to report security issues
  privately, review third-party notices, and describe API maturity and
  tested platforms. Confirm the first tag and release notes.
- [ ] **Get final approval.** Choose whether to publish the existing
  history or use a newly approved public repository. Changing visibility
  on the existing repository can expose historical material and enables
  public forks. Keep visibility unchanged until everyone responsible for
  the release has approved.

References: [Licensing a repository](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/licensing-a-repository)
and [setting repository visibility](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/managing-repository-settings/setting-repository-visibility).
