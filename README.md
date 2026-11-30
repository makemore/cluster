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

Download a binary for your platform from [Releases](https://github.com/makemore/cluster/releases)
(check it against `SHA256SUMS`), or:

```sh
go install github.com/makemore/cluster@latest
```

## How it works

A task is a markdown file, and its directory is its state:

```
queue/0042-fix-login.md        waiting
running/0042-fix-login.md      claimed  (+ 0042-fix-login.lease: worker, until, attempt)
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

Each worker watches the repo. For each task it can run (it has the harness and the labels, and the
dependencies are done), it claims the task by moving the file to `running/` and pushing. If the push is
rejected, another worker won, so it resyncs and tries something else. Then it clones `repo`, runs the
agent inside the clone, pushes the agent's work to branch `cluster/<id>`, and moves the task to `done/`
or `failed/`.

**When things go wrong:**

- **A worker dies.** Its lease runs out (the task timeout plus 5 minutes) and another worker takes the task.
- **A worker crashes and restarts.** It expires its own leases right away, so the tasks restart without
  waiting out the timeout.
- **A task keeps killing its workers.** After 3 attempts it is moved to `failed/`.
- **A worker stops gracefully (Ctrl-C or SIGTERM).** Its tasks go back in the queue, and this doesn't
  count as an attempt.

## Use it

In a clone of your coordination repo (any repo, even an empty one):

```sh
cluster add "Fix the login redirect loop" -repo git@github.com:me/app.git
cluster add -harness codex -requires gpu -needs 0001-fix-the-login-redirect-loop "Benchmark it"
cat long-prompt.md | cluster add -
cluster ls                  # tasks by state
cluster workers             # machines, when each last checked in, what each is running
cluster cancel 0002-benchmark-it
cluster archive             # drop tasks finished over a week ago from the tree (-older 24h to change)
```

To retry a task, `git mv failed/<id>.md queue/` then commit and push.

**Chaining work.** A task with `needs` gets the output logs of the tasks it needs in the directory
`$CLUSTER_NEEDS_DIR`. To build on another task's code, start from its result branch:
`-needs 0041-add-schema -base cluster/0041-add-schema`.

## Add a machine

1. Clone the coordination repo into a directory used **only** by cluster:
   `git clone --filter=blob:none <repo> ~/cluster-worker`. The worker resets this clone to origin on every
   pass, and it refuses to start if the clone holds work of yours. `--filter=blob:none` keeps the first
   clone small however long the history gets.
2. Write the config to `~/.config/cluster/worker.json` (on macOS
   `~/Library/Application Support/cluster/worker.json`, on Windows `%AppData%\cluster\worker.json`), or pass `-config`:

```json
{
  "name": "studio-mac",
  "dir": "/Users/me/cluster-worker",
  "labels": ["gpu"],
  "slots": 2,
  "harness": {
    "claude": ["claude", "-p", "{prompt}", "--dangerously-skip-permissions"],
    "codex":  ["codex", "exec", "--full-auto", "{prompt}"],
    "aider":  ["aider", "--yes", "--message-file", "{prompt_file}"]
  },
  "trusted_signers": "/Users/me/.config/cluster/allowed_signers"
}
```

3. Run `cluster install`. From then on the worker starts at login and runs in the background, with a
   status icon in the menu bar (macOS) or system tray (Windows, Linux). See below.

Prefer to run it yourself? `cluster work` runs only the worker, in the foreground, in the current directory.

Placeholders are `{prompt}`, `{prompt_file}` (use it for long prompts; Windows caps the length of a
command line), `{task_id}` and `{workspace}`. The agent also gets the environment variables
`CLUSTER_TASK_ID`, `CLUSTER_PROMPT_FILE`, `CLUSTER_NEEDS_DIR` and `CLUSTER_WORKER`. Exit code 0 means
done. The worker's OS and architecture (`linux`, `darwin`, `windows`, `amd64`, `arm64`) are added to its
labels automatically.

Credentials stay on each machine: the harness's own login, and git access to the repos tasks name.
Nothing secret goes in the coordination repo. Every minute, workers push a small status to
`refs/workers/<name>`. That ref sits outside your branches, so it adds no history.

## The app: health at a glance

`cluster install` sets up `cluster app` to start at login and stay in the background on each OS:

| | Starts at login with | Shows a status icon in | Logs |
|---|---|---|---|
| macOS | a launchd agent (restarted if it crashes) | the menu bar, with no Dock icon | `~/Library/Logs/cluster.log` |
| Linux | a systemd user service (restarted if it crashes) | the system tray, on desktops with one | `journalctl --user -u cluster` |
| Windows | the Run key, with no console window | the system tray | `%LocalAppData%\cluster\cluster.log` |

The icon is green when all is well, amber when something needs a look (a worker has gone quiet, a task
failed in the last day, or work is queued with no live workers), and red when the cluster can't be
reached. Its menu shows a one-line summary, opens the dashboard and quits. Quitting hands this machine's
running tasks back to the queue.

The dashboard is a local page, at <http://localhost:7420> by default. It shows running and queued tasks,
recent results, every worker and when it last checked in, and a feed of everything that happened. Click
any task to read its prompt and log. It only listens on localhost. To reach it from elsewhere on your
tailnet, set `"ui": "100.x.y.z:7420"`.

**Just watching.** A config with no `harness` makes the app a viewer. It shows the same dashboard and
icon, but never runs tasks or counts as a worker. It still needs its own `dir`.

Notes:
- `cluster uninstall` removes the autostart.
- On Windows, re-run `cluster install` after upgrading, because it installs a copy of the binary.
- On a Linux server, run `loginctl enable-linger` so the service runs without anyone logged in. Headless
  machines simply have no icon.
- The release binaries aren't code-signed yet, so macOS and Windows will warn the first time they run.

## Faster than polling

By default a worker checks every 3 seconds with a single `git ls-remote` (one small round trip). It
does a full sync only when something was pushed, and once a minute regardless so expired leases get
noticed.

To make it near-instant, add a doorbell. Whenever anyone pushes, they ring it, and workers check
straight away:

```sh
git config cluster.notify https://ntfy.sh/<long-random-topic>   # in every clone: yours and each worker's
```

A ring carries no information. It only means "check now", and git stays the only source of truth. So a
missed ring costs one poll interval, and a fake one costs one `ls-remote`. Workers only make outbound
HTTPS connections, so this works from behind any NAT or firewall. The protocol is ntfy's, so you can
use [ntfy.sh](https://ntfy.sh), a self-hosted ntfy, or the built-in relay:

```sh
cluster relay -addr :8080       # then: git config cluster.notify http://relay-host:8080/<topic>
```

Run the relay on any box. On a [Tailscale](https://tailscale.com) tailnet it stays private with no
further setup. The setting lives in each clone's local git config rather than in the repo, so nobody
with push access can point your workers at a URL of their choosing.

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

- Every worker sends one `ls-remote` every 3 seconds. That's fine for tens of workers. For many more on
  GitHub, raise `poll` and use the doorbell, or host the repo yourself over SSH.
- History grows with every claim and result. `cluster archive` keeps the working tree small, and a
  `--filter=blob:none` clone keeps new workers fast to set up.
- Lease times are wall-clock. Machines whose clocks are off by more than a few minutes can take over
  each other's tasks early.
- On Windows, a cancelled agent's subprocesses are killed by walking the process tree. Processes whose
  parent already exited can survive.

## Develop

```sh
go test -race ./...
```

The tests run real git against temporary bare repos. The test binary itself stands in for the agent.
Pushing a `v*` tag builds and publishes the release binaries. The macOS build uses cgo for the menu-bar
icon, so `go install` on a Mac needs the Xcode command line tools.
