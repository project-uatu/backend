# AI-assisted contribution procedure

## Purpose and scope

Use this procedure for changes prepared with AI tooling in this repository. It
covers review, validation, commit messages, human sign-off and signature, and
how to amend or supersede commits. It does not replace maintainer review or the
repository's other instructions.

## Roles and responsibilities

- **AI assistant:** inspect repository instructions, make focused changes, run
  available checks, stage only intended files, use conventional commit messages,
  and add an `Assisted-by: <agent>/<model>` trailer.
- **Human author:** review the diff and test results, provide the DCO sign-off
  and cryptographic signature using your own identity and key, and decide whether
  to push.

The AI must not add `Signed-off-by` or `Co-authored-by` trailers itself, and must
not claim to have provided a human sign-off or signature.

## Standard workflow

1. Read the repository instructions and inspect the working tree:

   ```sh
   git status --short --branch
   ```

   Preserve unrelated or user-authored changes.

2. Make a focused change. Update `README.md` or other documentation when
   behavior, configuration, endpoints, or commands change. Do not edit the
   generated `CHANGELOG.md`.

3. Run the relevant validation. For Go changes, the repository checks are:

   ```sh
   gofmt -l .
   go vet ./...
   golangci-lint run
   go test ./...
   go test -race ./...
   ```

   Store integration tests require an isolated database through
   `UATU_TEST_DATABASE_URL`; never use a development or production database. If
   a check cannot run, report that accurately instead of claiming it passed.

4. Stage only the intended files and review the staged diff:

   ```sh
   git add <intended-files>
   git diff --cached --check
   git diff --cached --stat
   ```

5. Create a commit with a lowercase conventional-commit subject and an
   AI-assistance trailer. For example:

   ```sh
   git commit -m "docs: document ai assisted commit workflow" \
     -m "Describe the AI-assisted review and commit procedure." \
     -m "Assisted-by: opencode/mistral-5-nano"
   ```

   Replace the example trailer with the actual agent and model. Do not include
   issue numbers in commit subjects or pull request titles.

6. The human author then signs off and signs a local, unpushed commit:

   ```sh
   git commit --amend --no-edit -s -S
   ```

   `-s` adds the human author's DCO sign-off; `-S` signs with the configured
   key. The AI must not perform this step as the human or add those trailers
   itself. Verify the result:

   ```sh
   git verify-commit HEAD
   git log -1 --format=full
   ```

   If signature verification is unavailable or fails, resolve the signing or
   verification configuration before pushing. A valid signature does not replace
   review or testing.

7. Push only after human review and approval, for example:

   ```sh
   git push origin main
   ```

   Use the current branch name instead of `main` when appropriate.

## Editing an already committed change

### Local, unpushed commit

To change files while retaining the commit message:

```sh
git add <intended-files>
git commit --amend --no-edit -s -S
```

To change the message as well, amend with a new conventional message and
preserve the intended `Assisted-by` trailer deliberately. Amending rewrites the
commit and changes its hash; do not amend published history without coordination.

### Already pushed commit

There is no Git command named "supersede." Choose the operation that matches the
intent:

- **Undo an entire commit:** create a revert commit:

  ```sh
  git revert <commit>
  ```

  Review and sign the resulting commit as required. A revert does not erase the
  original commit from history.

- **Replace or correct behavior:** make a new commit on top with a clear
  conventional message. This preserves history and is usually the simplest
  approach for published work.

- **Rewrite published history:** interactive rebase or amend followed by a
  force-push is possible only with maintainer coordination and an approved
  history-rewrite strategy, typically using `--force-with-lease`. Do not treat
  force-pushing as a routine editing step.

## Multiple local commits

For an unpushed range, interactive rebase can edit and sign each commit:

```sh
git rebase -i origin/main
```

Mark each commit `edit`; for each one run:

```sh
git commit --amend --no-edit -s -S
git rebase --continue
```

Verify each resulting commit with `git verify-commit <hash>`. A rebase changes
commit hashes; do not use it on published history without coordination.

## Commit messages and trailers

Use a lowercase conventional-commit subject, such as:

```text
docs: document ai assisted commit workflow
```

Include a concise body when useful and an AI-disclosure trailer:

```text
Assisted-by: <agent>/<model>
```

Example for this session:

```text
Assisted-by: opencode/mistral-5-nano
```

The AI must not add `Signed-off-by` or `Co-authored-by` trailers itself. The
human author's `-s` option may add their own sign-off when they amend or sign the
commit.

## Final checks

Before pushing:

```sh
git status --short --branch
git diff --check
git log -1 --format=full
git verify-commit HEAD
```

Review the actual diff and test results. Report unavailable checks accurately,
and push only after human approval.
