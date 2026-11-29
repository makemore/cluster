# cluster

The lightest way to pool machines for agentic work. A plain git repo is the job queue, and a small
worker runs on every machine you add, on Windows, macOS or Linux. Workers run any agent CLI (Claude Code,
Codex, Aider, Gemini, your own scripts) and push the results back.

You don't run a server, a database or a broker. Git gives you the rest:

- **Atomic claims.** A push only succeeds if nobody pushed first, so two workers can never both claim a task.
- **Durable state and a full audit log.** Every claim, result and cancel is a commit.
- **Auth and a UI.** Whatever already hosts the repo (GitHub, Gitea, a bare repo over SSH).

This repo is the tool. Your cluster is any other repo: keep it private for your own machines, or make
it public so a team, or anyone, can add their compute to a project.

## Install

```sh
go install github.com/makemore/cluster@latest
```

## How it works

A task is a markdown file, and its directory is its state:

```
queue/0042-fix-login.md        waiting
running/0042-fix-login.md      claimed  (+ 0042-fix-login.lease: worker, until)
done/0042-fix-login.md         finished (+ .log: tail of the agent's output)
failed/  cancelled/
```

```markdown
---
harness: claude                         # a name each worker maps to a command
repo: git@github.com:me/app.git         # optional: repo the agent works in
base: main                              # optional: branch to start from
requires: [gpu]                         # optional: worker labels needed
needs: [0041-add-schema]                # optional: tasks that must be done first
timeout: 1h
---
Fix the login redirect loop. Add a test.
```

Each worker polls the repo. For each task it can run (it has the harness and the labels, and the
dependencies are done), it claims the task by moving the file to `running/` and pushing. If the push is
rejected, another worker won, so it resyncs and tries something else. Then it clones `repo`, runs the
agent inside the clone, pushes the agent's work to branch `cluster/<id>`, and moves the task to `done/`
or `failed/`.

If a worker dies, its lease runs out (the task timeout plus 5 minutes) and another worker takes the task
over. A worker that restarts puts its own tasks back in the queue.

## Use it

In a clone of your coordination repo (any repo, even an empty one):

```sh
cluster add "Fix the login redirect loop" -repo git@github.com:me/app.git
cluster add -harness codex -requires gpu -needs 0001-fix-the-login-redirect-loop "Benchmark it"
cat long-prompt.md | cluster add -
cluster ls
cluster cancel 0002-benchmark-it
```

To retry a task, `git mv failed/<id>.md queue/` then commit and push.

## Add a machine

1. Clone the coordination repo into a directory used **only** by the worker. The worker resets this
   clone to origin on every pass, and it refuses to start if the clone holds work of yours.
2. Write the config to `~/.config/cluster/worker.json` (on macOS
   `~/Library/Application Support/cluster/worker.json`, on Windows `%AppData%\cluster\worker.json`), or pass `-config`:

```json
{
  "name": "studio-mac",
  "labels": ["gpu"],
  "slots": 2,
  "harness": {
    "claude": ["claude", "-p", "{prompt}", "--dangerously-skip-permissions"],
    "codex":  ["codex", "exec", "--full-auto", "{prompt}"],
    "aider":  ["aider", "--yes", "--message-file", "{prompt_file}"]
  },
  "trusted_signers": "/home/me/.config/cluster/allowed_signers"
}
```

3. Run `cluster work` from inside that clone. To keep it running, use systemd, launchd or Task Scheduler.

Placeholders are `{prompt}`, `{prompt_file}` (use it for long prompts; Windows caps the length of a
command line), `{task_id}` and `{workspace}`. The agent also gets the environment variables
`CLUSTER_TASK_ID`, `CLUSTER_PROMPT_FILE` and `CLUSTER_WORKER`. Exit code 0 means done. The worker's OS
and architecture (`linux`, `darwin`, `windows`, `amd64`, `arm64`) are added to its labels automatically.

Credentials stay on each machine: the harness's own login, and git access to the repos tasks name.
Nothing secret goes in the coordination repo.

## Open clusters: trust

**Whoever can put a task in front of your worker can run code on your machine.** Agents run with their
permission checks off. Claiming a task means pushing, so in an open project every contributor of compute
has push access, and push access alone must not be enough to make your machine run a task.

Set `trusted_signers` and the worker only runs tasks whose exact content was committed into `queue/`
with an SSH signature from a key you listed. Workers can still move tasks between directories, but
anyone who edits a task after it was signed breaks the match, so the worker refuses it.

```sh
# maintainers sign their commits:
git config gpg.format ssh
git config user.signingkey ~/.ssh/id_ed25519.pub
git config commit.gpgsign true

# each worker owner keeps a local allowed_signers file (it must not live inside the coordination repo):
maintainer@example.com namespaces="git" ssh-ed25519 AAAA...
```

Commits made in a web UI are signed with the host's own key, not yours, so they won't pass this check.
Without `trusted_signers`, the worker runs everything and warns about it at startup.

Also note that in a public coordination repo, **the logs are public**. The last 200 lines of every
agent's output get committed.

## Limits

- Polling every 20s works for tens of workers. It won't scale to hundreds, and GitHub rate limits will
  hit before that. A bare repo you host yourself over SSH has no rate limits.
- History grows with every claim and result. Archive `done/` now and then, or start a new repo.
- Lease times are wall-clock. Machines whose clocks are off by more than a few minutes can take over
  each other's tasks early.
- On Windows, a cancelled agent's subprocesses are killed by walking the process tree. Processes whose
  parent already exited can survive.

## Develop

```sh
go test -race ./...
```

The tests run real git against temporary bare repos. The test binary itself stands in for the agent.
