# Windows shutdown drain (BRAIN-350)

A runner inside WSL on a Windows workstation (skybox) loses its in-flight jobs whenever Windows is shut down or
restarted: WSL is killed without a systemd stop, so nothing on the runner side runs. The queue then waits 30 minutes after
the last heartbeat before it settles each job lost.

Two halves:

- `lane-shutdown-drain.ps1` runs hidden in the user's session. When Windows asks to end the session (`WM_QUERYENDSESSION`), it
  holds the shutdown with a visible reason, bounded by `-TimeoutSeconds`, and tells the WSL half to drain.
- `lane-shutdown-drain.sh` runs in WSL as root. It is started at sign-in and held open, because Windows starts no new process
  once a shutdown has begun (`wsl.exe` then dies with `0xC0000142`). It finds the live `lane agent` process and runs
  `lane drain --shutdown` with that process's account, version and environment, so it follows the runner to whatever account bosun
  gives it (`_lanerunner`, not the signed-in user). Then it waits up to 15 s for the agent to report the stopped jobs to the queue.
  Any local account can start a process that looks like an agent, so the script never runs what it found as root: only as the
  unprivileged account already running it, and never for a process with mixed uids such as `sudo`.

The drain takes no new remote work and ends each in-flight job with a `runner-shutdown` record. The agent gives such a job's log and artifacts
8 s to upload, then reports it without them. A pull submitter gets exit `75` as
soon as the queue has it; a push submitter re-dispatches the job to another runner. The drain marker is tied to the WSL boot, so
the runner takes work again after the next start with no `lane undrain`.

Windows Home has no Group Policy logoff scripts, which is why this is a window rather than a script policy. A forced
restart (Windows Update with no signed-in user, a crash, a power cut) or `wsl --shutdown` does not run it; those losses still settle
by the queue's timeout. The script never starts a stopped WSL; it checks every minute whether the distro is running and attaches again.

Not counted as unreported: a job still downloading, or a claim whose answer was in flight. Neither has started, so it goes back to the
queue when its lease expires (120 s).

If another app cancels the shutdown after the drain, the script attaches again and lifts its own drain; the stopped jobs stay stopped.
Signing out drains too, since WSL may end with the session. If WSL survives, the next sign-in lifts the drain.

Windows lets the user choose "Shut down anyway" after about 5 seconds, which cuts the drain short.

## Install (on the Windows host, as the signed-in user)

1. Copy `lane-shutdown-drain.ps1` to `%LOCALAPPDATA%\lane-broker\`.
2. Install `lane-shutdown-drain.sh` in WSL, owned by root, with Unix line endings:
   `sudo install -D -m 0755 -o root -g root lane-shutdown-drain.sh /usr/local/lib/lane-broker/lane-shutdown-drain.sh`.
3. Check the WSL distro name (`wsl -l -v`); pass `-Distro <name>` if it is not `Ubuntu`. Then run the script with `-Check`. It drains
   nothing and must print `would drain agent <pid> (uid <uid>, state <dir>)` with the runner account's uid:

   ```powershell
   powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$env:LOCALAPPDATA\lane-broker\lane-shutdown-drain.ps1" -Check
   ```

4. Register a logon task (when it already exists, stop and start it instead, so that it runs the new script):

   ```powershell
   $a = New-ScheduledTaskAction -Execute powershell.exe -Argument "-NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$env:LOCALAPPDATA\lane-broker\lane-shutdown-drain.ps1`""
   $t = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
   Register-ScheduledTask -TaskName 'lane-shutdown-drain' -Action $a -Trigger $t -Settings (New-ScheduledTaskSettingsSet -ExecutionTimeLimit 0)
   Start-ScheduledTask -TaskName 'lane-shutdown-drain'
   ```

   `%LOCALAPPDATA%\lane-shutdown-drain.log` gets a `wsl: ready` line within about a minute.
5. Verify: restart Windows once while a job runs, then read the log. It holds `wsl: agent <pid> (uid <uid>): drained, 0 still
   unreported to the queue` and `exit 0`. Exit `1` means a drain failed or a job went unreported; `3` means no agent was running.

Remove with `Unregister-ScheduledTask -TaskName lane-shutdown-drain`.
